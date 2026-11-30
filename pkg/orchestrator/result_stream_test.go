package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

type streamExec struct {
	executeFunc
	open func(ctx context.Context) (io.ReadCloser, error)
}

func (streamExec) StreamsResults(target string) bool { return target == "worker" }
func (x streamExec) ExecuteStream(ctx context.Context, _ Subject, _ Definition, _ json.RawMessage, _ string) (io.ReadCloser, error) {
	return x.open(ctx)
}

// pipeStream is a body that, like an HTTP body, fails once its context ends.
func pipeStream(ctx context.Context) (io.ReadCloser, *io.PipeWriter) {
	r, w := io.Pipe()
	context.AfterFunc(ctx, func() { _ = r.CloseWithError(context.Cause(ctx)) })
	return r, w
}

type streamFixture struct {
	core    *Core
	writers chan *io.PipeWriter
	events  *eventLog
}

func newStreamFixture(t *testing.T, change func(*Options)) *streamFixture {
	t.Helper()
	f := &streamFixture{writers: make(chan *io.PipeWriter, 4), events: &eventLog{}}
	f.core = fixture(t, nil, func(o *Options) {
		options := smallLargeOptions()
		o.LargeResults = &options
		o.Observer = f.events
		o.Executor = streamExec{open: func(ctx context.Context) (io.ReadCloser, error) {
			body, w := pipeStream(ctx)
			f.writers <- w
			return body, nil
		}}
		if change != nil {
			change(o)
		}
	})
	return f
}

type executed struct {
	raw json.RawMessage
	err error
}

func (f *streamFixture) start(ctx context.Context) (chan executed, *io.PipeWriter) {
	done := make(chan executed, 1)
	go func() {
		raw, e := f.core.Execute(ctx, subject, call)
		done <- executed{raw, e}
	}()
	return done, <-f.writers
}

// secretDocument is a JSON document with secrets placed across the 32 KiB
// redaction windows.
func secretDocument(size int) []byte {
	var b strings.Builder
	b.WriteString(`{"text":"`)
	for b.Len() < size {
		if b.Len()%(largeResultMaskChunkBytes) > largeResultMaskChunkBytes-40 {
			b.WriteString(" password=hunter2-very-secret contact person@example.com ")
		}
		b.WriteString("status ok ")
	}
	b.WriteString(`"}`)
	return []byte(b.String())
}

func waitComplete(t *testing.T, c *Core, ref string) ResultPage {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		page, e := c.ReadResult(subject, ResultRead{ResultRef: ref})
		if e != nil || !page.Pending {
			if e != nil {
				t.Fatal(e)
			}
			return page
		}
		if time.Now().After(deadline) {
			t.Fatal("stream did not end")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func readStored(t *testing.T, c *Core, ref string) string {
	t.Helper()
	var out strings.Builder
	for offset := 0; ; {
		page, e := c.ReadResult(subject, ResultRead{ResultRef: ref, Offset: offset})
		if e != nil {
			t.Fatal(e)
		}
		out.WriteString(page.Content)
		if page.Complete {
			return out.String()
		}
		offset = page.NextOffset
	}
}

func TestStreamedResultReturnsItsFirstPageBeforeTheRestArrives(t *testing.T) {
	f := newStreamFixture(t, nil)
	document := secretDocument(200 << 10)
	done, w := f.start(t.Context())
	_, _ = w.Write(document[:60<<10])
	first := <-done
	if first.err != nil {
		t.Fatal(first.err)
	}
	var envelope struct {
		LargeResult struct {
			Ref     string `json:"result_ref"`
			Total   int    `json:"total_bytes"`
			Preview string `json:"preview"`
			Pending bool   `json:"pending"`
		} `json:"large_result"`
	}
	if json.Unmarshal(first.raw, &envelope) != nil || !envelope.LargeResult.Pending || envelope.LargeResult.Total < 512 || strings.Contains(envelope.LargeResult.Preview, "hunter2") {
		t.Fatal("first page", string(first.raw))
	}
	ref := envelope.LargeResult.Ref
	page, e := f.core.ReadResult(subject, ResultRead{ResultRef: ref, Offset: 10, Limit: 100})
	if e != nil || !page.Pending || page.Complete || page.Offset != 10 || len(page.Content) != 100 {
		t.Fatal("partial page", page, e)
	}
	found, e := f.core.ReadResult(subject, ResultRead{ResultRef: ref, Query: "status"})
	if e != nil || !found.Pending || found.Complete || len(found.Matches) == 0 {
		t.Fatal("partial search", e)
	}
	_, _ = w.Write(document[60<<10:])
	_ = w.Close()
	waitComplete(t, f.core, ref)
	stored := readStored(t, f.core, ref)
	if stored != maskLargeResult(document, nil, 0) || strings.Contains(stored, "hunter2") || strings.Contains(stored, "person@example.com") {
		t.Fatal("streamed text differs from whole-result redaction")
	}
	f.events.mu.Lock()
	defer f.events.mu.Unlock()
	var streamEvent *Event
	for i := range f.events.events {
		if f.events.events[i].Component == resultStreamComponent {
			streamEvent = &f.events.events[i]
		}
	}
	if streamEvent == nil || streamEvent.Outcome != "ok" || streamEvent.ResultBytes != len(document) {
		t.Fatal("stream completion not audited", streamEvent)
	}
}

func TestStreamedResultsThatEndEarlyUseTheUsualAnswers(t *testing.T) {
	f := newStreamFixture(t, nil)
	done, w := f.start(t.Context())
	_, _ = w.Write([]byte(`{"ok":true}`))
	_ = w.Close()
	if r := <-done; r.err != nil || string(r.raw) != `{"ok":true}` {
		t.Fatal("small streamed result not inline", string(r.raw), r.err)
	}
	// Longer than the inline budget but shorter than one redaction window:
	// the stream ends before a preview, so the envelope is the complete one.
	document := []byte(textResult(8 << 10))
	done, w = f.start(t.Context())
	_, _ = w.Write(document)
	_ = w.Close()
	r := <-done
	envelope := parseEnvelope(t, r.raw)
	if r.err != nil || strings.Contains(string(r.raw), `"pending"`) || envelope.LargeResult.TotalBytes != len(document) {
		t.Fatal("ended stream", string(r.raw))
	}
	done, w = f.start(t.Context())
	_, _ = w.Write([]byte(`{"text":"` + strings.Repeat("x", 4<<10)))
	_ = w.Close()
	if r := <-done; Code(r.err) != "execution_failed" || AuditReason(r.err) != ReasonInvalidResult {
		t.Fatal("invalid document before first page", r.err)
	}
}

func TestStreamedResultFailuresAfterTheFirstPage(t *testing.T) {
	for name, tc := range map[string]struct {
		finish func(w *io.PipeWriter)
		reason string
	}{
		"invalid JSON":   {func(w *io.PipeWriter) { _, _ = w.Write([]byte(`"}trailing`)); _ = w.Close() }, ReasonInvalidResult},
		"too large":      {func(w *io.PipeWriter) { _, _ = w.Write(make([]byte, 300<<10)) }, ReasonResponseTooLarge},
		"connection":     {func(w *io.PipeWriter) { _ = w.CloseWithError(errors.New("reset")) }, codeUnavailable},
		"too large tail": {func(w *io.PipeWriter) { _, _ = w.Write(make([]byte, 200<<10-1)); _ = w.Close() }, ReasonResponseTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			f := newStreamFixture(t, nil)
			done, w := f.start(t.Context())
			go func() { _, _ = w.Write(secretDocument(60 << 10)[:60<<10]) }()
			r := <-done
			if r.err != nil {
				t.Fatal(r.err)
			}
			ref := parseEnvelope(t, r.raw).LargeResult.ResultRef
			go tc.finish(w)
			deadline := time.Now().Add(3 * time.Second)
			for {
				_, e := f.core.ReadResult(subject, ResultRead{ResultRef: ref})
				if e != nil {
					if Code(e) != "execution_failed" || e.Error() != resultStreamFailed {
						t.Fatal(e)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("failure not reported")
				}
				time.Sleep(5 * time.Millisecond)
			}
			waitEvent(t, f.events, tc.reason)
		})
	}
}

func waitEvent(t *testing.T, events *eventLog, reason string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		events.mu.Lock()
		for _, e := range events.events {
			if e.Component == resultStreamComponent && e.ErrorReason == reason && e.Outcome == "execution_failed" {
				events.mu.Unlock()
				return
			}
		}
		events.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no stream event with reason", reason)
}

func TestStreamedResultEvictionAndDeadline(t *testing.T) {
	f := newStreamFixture(t, nil)
	done, w := f.start(t.Context())
	go func() { _, _ = w.Write(secretDocument(60 << 10)[:60<<10]) }()
	ref := parseEnvelope(t, (<-done).raw).LargeResult.ResultRef
	f.core.large.mu.Lock()
	f.core.large.drop(0)
	f.core.large.mu.Unlock()
	if _, e := f.core.ReadResult(subject, ResultRead{ResultRef: ref}); Code(e) != "not_found" {
		t.Fatal("evicted stream still readable", e)
	}
	waitEvent(t, f.events, codeTimeout) // the stream's context was cancelled

	// The call's deadline ends a stream that never completes.
	f = newStreamFixture(t, func(o *Options) { o.Timeout = 300 * time.Millisecond })
	done, w = f.start(t.Context())
	go func() { _, _ = w.Write(secretDocument(60 << 10)[:60<<10]) }()
	if r := <-done; r.err != nil {
		t.Fatal(r.err)
	}
	waitEvent(t, f.events, codeTimeout)
}

func TestStreamedResultEvictedWhilePublishing(t *testing.T) {
	f := newStreamFixture(t, nil)
	done, w := f.start(t.Context())
	go func() { _, _ = w.Write(secretDocument(60 << 10)[:60<<10]) }()
	r := <-done
	ref := parseEnvelope(t, r.raw).LargeResult.ResultRef
	f.core.large.mu.Lock()
	entry := f.core.large.entries[ref]
	entry.cancel = func() {} // keep reading so publish sees the drop
	f.core.large.drop(0)
	f.core.large.mu.Unlock()
	go func() { _, _ = w.Write(make([]byte, 64<<10)); _ = w.Close() }()
	waitEvent(t, f.events, codeLimitExceeded)
	if f.core.large.streamEnvelopeAfterDrop(ref, entry) == nil {
		t.Fatal("dropped entry produced an envelope")
	}
}

func (l *largeResults) streamEnvelopeAfterDrop(ref string, entry *largeEntry) error {
	_, _, e := l.streamEnvelope(ref, entry)
	return e
}

func TestStreamedResultCallerLeavesBeforeTheFirstPage(t *testing.T) {
	f := newStreamFixture(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	done, w := f.start(ctx)
	_, _ = w.Write(make([]byte, 2<<10))
	cancel()
	if r := <-done; Code(r.err) != codeTimeout {
		t.Fatal("caller left", r.err)
	}
}

func TestStreamedResultWithoutStreamCapacityReadsWhole(t *testing.T) {
	f := newStreamFixture(t, nil)
	for range maxResultStreams {
		f.core.large.streams <- struct{}{}
	}
	document := secretDocument(60 << 10)
	done, w := f.start(t.Context())
	_, _ = w.Write(document)
	_ = w.Close()
	r := <-done
	if r.err != nil || strings.Contains(string(r.raw), `"pending"`) || readStored(t, f.core, parseEnvelope(t, r.raw).LargeResult.ResultRef) != maskLargeResult(document, nil, 0) {
		t.Fatal("fallback read", r.err)
	}
	done, w = f.start(t.Context())
	_, _ = w.Write(make([]byte, 2<<10))
	_ = w.CloseWithError(errors.New("reset"))
	if r := <-done; AuditReason(r.err) != codeUnavailable {
		t.Fatal("broken fallback read", r.err)
	}
	done, w = f.start(t.Context())
	_, _ = w.Write(make([]byte, 2<<10))
	_ = w.Close()
	if r := <-done; AuditReason(r.err) != ReasonInvalidResult {
		t.Fatal("invalid fallback result", r.err)
	}
}

func TestStreamedResultDownstreamAndRevocation(t *testing.T) {
	failing := func(e error) func(*Options) {
		return func(o *Options) {
			o.Executor = streamExec{open: func(context.Context) (io.ReadCloser, error) { return nil, e }}
		}
	}
	f := newStreamFixture(t, failing(DownstreamError(ReasonDownstreamRejected, "rejected")))
	if _, e := f.core.Execute(t.Context(), subject, call); Code(e) != "execution_failed" {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	f = newStreamFixture(t, func(o *Options) {
		o.Executor = streamExec{open: func(context.Context) (io.ReadCloser, error) { cancel(); return nil, errors.New("gone") }}
	})
	if _, e := f.core.Execute(ctx, subject, call); Code(e) != codeTimeout {
		t.Fatal(e)
	}
	var c *Core
	f = newStreamFixture(t, func(o *Options) {
		o.RevocationCheck = time.Second
		o.Executor = streamExec{open: func(context.Context) (io.ReadCloser, error) {
			for _, running := range c.running.snapshot() {
				running.cancel(errRevoked)
			}
			return io.NopCloser(strings.NewReader("{}")), nil
		}}
	})
	c = f.core
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != codeForbidden {
		t.Fatal("revoked stream", e)
	}
	if streamFailure(context.Background()) != codeUnavailable {
		t.Fatal("connection failure")
	}
	revoked, stop := context.WithCancelCause(context.Background())
	stop(errRevoked)
	if streamFailure(revoked) != codeForbidden {
		t.Fatal("revocation")
	}
}

func TestStreamedResultWithoutADeadline(t *testing.T) {
	f := newStreamFixture(t, nil)
	body, w := pipeStream(t.Context())
	go func() { _, _ = w.Write([]byte(`{"ok":1}`)); _ = w.Close() }()
	out, e := f.core.executeStreaming(context.Background(), subject, definition, nil, "", nil, streamExec{open: func(context.Context) (io.ReadCloser, error) { return body, nil }})
	if e != nil || string(out) != `{"ok":1}` {
		t.Fatal(string(out), e)
	}
	if _, ok := fixture(t, nil, nil).resultStreamer("worker"); ok {
		t.Fatal("streaming without large results")
	}
	closeBody(nil)
	quiet := newStreamFixture(t, func(o *Options) { o.Observer = nil })
	done, w := quiet.start(t.Context())
	go func() { _, _ = w.Write(secretDocument(60 << 10)); _ = w.Close() }()
	if r := <-done; r.err != nil {
		t.Fatal(r.err)
	}
	for deadline := time.Now().Add(3 * time.Second); len(quiet.core.large.streams) > 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("stream did not end")
		}
	}
}

func TestStreamMaskerMatchesWholeResultRedaction(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for _, document := range [][]byte{secretDocument(150 << 10), secretDocument(10), []byte("-----BEGIN RSA PRIVATE KEY-----" + strings.Repeat("A", 40<<10) + "-----END RSA PRIVATE KEY----- é"), {}} {
		var out strings.Builder
		m := newStreamMasker([]string{"status"}, 0, func(text string) bool { out.WriteString(text); return true })
		for rest := document; ; {
			n := min(len(rest), random.IntN(20<<10)+1)
			final := n == len(rest)
			m.feed(rest[:n], final)
			rest = rest[n:]
			if final {
				break
			}
		}
		if out.String() != maskLargeResult(document, []string{"status"}, 0) {
			t.Fatal("stream redaction differs", len(document))
		}
	}
	stopped := &streamMasker{emit: func(string) bool { return false }}
	if stopped.feed(make([]byte, 64<<10), true) {
		t.Fatal("dropped entry kept publishing")
	}
}

func TestStreamHelpers(t *testing.T) {
	for document, want := range map[string]bool{`{"a":[1,2,{"b":null}]}`: true, `"text"`: true, `12`: true, `{"a":1}{}`: false, `{"a":`: false, ``: false, `[1,]`: false} {
		if validJSONStream(strings.NewReader(document)) != want {
			t.Fatal(document)
		}
	}
	for p, want := range map[string]int{"abc": 3, "ab\xc3": 2, "a\xe2\x82": 1, "a\xe2\x82\xac": 4, "": 0, "\x80\x80\x80\x80\x80": 5} {
		if completeRunes([]byte(p)) != want {
			t.Fatal(p)
		}
	}
	for reason, code := range map[string]string{ReasonInvalidResult: "execution_failed", ReasonResponseTooLarge: "execution_failed", codeForbidden: codeForbidden, codeTimeout: codeTimeout, codeLimitExceeded: codeLimitExceeded, codeUnavailable: codeUnavailable} {
		if Code(streamError(reason)) != code {
			t.Fatal(reason)
		}
	}
}
