package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"
	"unicode/utf8"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
)

// ResultStreamer is an Executor that can hand over a target's result body as
// it arrives. With large results enabled, a result longer than the inline
// budget is then redacted window by window and its first page returned while
// the rest is still arriving. Only redacted text is ever published.
type ResultStreamer interface {
	StreamsResults(target string) bool
	ExecuteStream(ctx context.Context, s Subject, d Definition, args json.RawMessage, credential string) (io.ReadCloser, error)
}

const (
	// maxResultStreams bounds background streams per replica; beyond it a
	// streamed result is read whole before the call returns, as before.
	maxResultStreams      = 32
	resultStreamComponent = "large-result-stream"
	resultStreamReadBytes = 32 << 10
	resultStreamFailed    = "the rest of this result failed after its first page; run the tool again"
)

func (c *Core) resultStreamer(target string) (ResultStreamer, bool) {
	streamer, ok := c.options.Executor.(ResultStreamer)
	return streamer, ok && c.large != nil && streamer.StreamsResults(target)
}

// executeStreaming runs a call whose result may be streamed. The stream lives
// at most until the call's deadline, under the same revocation check, and the
// target's concurrency slot is held until its body is closed.
func (c *Core) executeStreaming(ctx context.Context, s Subject, d Definition, args json.RawMessage, credential string, literals []string, streamer ResultStreamer) (json.RawMessage, error) {
	started := time.Now()
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = started.Add(time.Duration(MaxTimeoutSeconds) * time.Second)
	}
	streamCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	// Until the first page is returned, the caller's cancellation still ends
	// the stream; afterwards only the deadline, revocation or eviction does.
	detach := context.AfterFunc(ctx, cancel)
	watched, unwatch := c.watchRevocation(streamCtx, s, d)
	finish := func() { detach(); unwatch(); cancel() }
	body, e := streamer.ExecuteStream(watched, s, d, args, credential)
	traceOf(ctx).execution = elapsedSince(started)
	if errors.Is(context.Cause(watched), errRevoked) {
		closeBody(body)
		finish()
		return nil, staged(ctx, StageAuthorization, fail(codeForbidden, errRevoked.Error()))
	}
	c.recordPulse(ctx, d.Target, started, e)
	if e != nil {
		finish()
		if ctx.Err() != nil {
			return nil, staged(ctx, StageDownstream, fail(codeTimeout, "tool execution timed out"))
		}
		return nil, staged(ctx, StageDownstream, downstreamFailure(e))
	}
	head, complete, e := readHead(body, c.large.options.InlineBytes+1)
	if e != nil || complete || !c.large.startStream() {
		if e == nil && !complete {
			// No stream capacity: read the rest now, within the same bound.
			var rest []byte
			rest, e = readHeadAll(body, c.large.options.MaxBytes+1-len(head))
			head = append(head, rest...)
		}
		_ = body.Close()
		finish()
		if e != nil {
			return nil, staged(ctx, StageDownstream, downstreamFailure(DownstreamError("unavailable", "downstream connection failed")))
		}
		output, e := c.protectOrKeep(ctx, s, d, head, literals)
		if e != nil {
			return nil, staged(ctx, StageProtection, e)
		}
		return output, nil
	}
	ref, entry := c.large.open(s, DelegationSubjects(ctx), cancel, resultScope(d))
	go c.follow(ctx, watched, s, d, ref, entry, head, body, literals, started, func() { unwatch(); cancel(); c.large.endStream() })
	select {
	case <-entry.ready:
	case <-ctx.Done():
		// The caller left before the first page; the stream ends with it.
		<-entry.ready
	}
	if !detach() || ctx.Err() != nil {
		return nil, staged(ctx, StageDownstream, fail(codeTimeout, "tool execution timed out"))
	}
	envelope, published, e := c.large.streamEnvelope(ref, entry)
	if e != nil {
		return nil, staged(ctx, StageProtection, e)
	}
	trace := traceOf(ctx)
	trace.large, trace.resultBytes = true, published
	return envelope, nil
}

func closeBody(body io.ReadCloser) {
	if body != nil {
		_ = body.Close()
	}
}

// readHead reads up to limit bytes; complete reports that the body ended.
func readHead(body io.Reader, limit int) ([]byte, bool, error) {
	head, e := readHeadAll(body, limit)
	return head, e == nil && len(head) < limit, e
}

func readHeadAll(body io.Reader, limit int) ([]byte, error) {
	return io.ReadAll(io.LimitReader(body, int64(max(limit, 0))))
}

// follow reads, validates and redacts the rest of a streamed result into its
// entry. The entry ends complete, or failed with no content left readable.
func (c *Core) follow(ctx, stream context.Context, s Subject, d Definition, ref string, entry *largeEntry, head []byte, body io.ReadCloser, literals []string, started time.Time, done func()) {
	defer done()
	defer func() { _ = body.Close() }()
	pipe, feed := io.Pipe()
	valid := make(chan bool, 1)
	go func() { valid <- validJSONStream(pipe) }()
	masker := newStreamMasker(literals, c.reveal(d), func(text string) bool { return c.large.publish(ref, entry, text) })
	total, reason := 0, ""
	chunk, final := head, false
	buffer := make([]byte, resultStreamReadBytes)
	for {
		total += len(chunk)
		if final {
			c.large.ending(entry)
		}
		if total > c.large.options.MaxBytes {
			reason = ReasonResponseTooLarge
			break
		}
		_, _ = feed.Write(chunk)
		if !c.maskWindow(masker, chunk, final) {
			reason = codeLimitExceeded
			break
		}
		if final {
			break
		}
		n, e := body.Read(buffer)
		chunk, final = buffer[:n], errors.Is(e, io.EOF)
		if e != nil && !final {
			reason = streamFailure(stream)
			break
		}
	}
	if reason != "" {
		_ = feed.CloseWithError(errStreamAbandoned)
	} else if _ = feed.Close(); !<-valid {
		reason = ReasonInvalidResult
	}
	c.large.finish(ref, entry, reason)
	c.observeStream(ctx, s, d, started, total, reason)
}

// streamFailure names why reading a stream failed: revocation, the call's
// deadline, or the downstream connection.
func streamFailure(stream context.Context) string {
	switch {
	case errors.Is(context.Cause(stream), errRevoked):
		return codeForbidden
	case stream.Err() != nil:
		return codeTimeout
	default:
		return codeUnavailable
	}
}

var errStreamAbandoned = errors.New("result stream ended")

// maskWindow redacts under the shared redaction limit, one window at a time.
func (c *Core) maskWindow(m *streamMasker, chunk []byte, final bool) bool {
	c.large.masking <- struct{}{}
	defer func() { <-c.large.masking }()
	return m.feed(chunk, final)
}

func (c *Core) observeStream(ctx context.Context, s Subject, d Definition, started time.Time, size int, reason string) {
	if c.options.Observer == nil {
		return
	}
	outcome := "ok"
	if reason != "" {
		outcome = "execution_failed"
	}
	c.options.Observer.Observe(Event{Component: resultStreamComponent, Timestamp: time.Now().UTC(), InvocationID: InvocationID(ctx), TenantID: AuditID(s.TenantID), ActorID: AuditID(s.ActorID), AgentID: AuditID(s.AgentID), SessionID: AuditID(s.SessionID), ToolID: AuditID(d.ID), Version: AuditID(d.Version), Target: AuditID(d.Target), Outcome: outcome, ErrorReason: reason, ResultBytes: size, DurationMS: time.Since(started).Milliseconds()})
}

// validJSONStream reports whether r holds exactly one JSON value, without
// keeping the whole document. It drains r so the writer never blocks.
func validJSONStream(r io.Reader) bool {
	defer func() { _, _ = io.Copy(io.Discard, r) }()
	decoder := json.NewDecoder(r)
	for depth := -1; depth != 0; {
		token, e := decoder.Token()
		if e != nil {
			return false
		}
		depth = max(depth, 0)
		if delim, ok := token.(json.Delim); ok {
			if delim == '{' || delim == '[' {
				depth++
			} else {
				depth--
			}
		}
	}
	_, e := decoder.Token()
	return errors.Is(e, io.EOF)
}

// streamMasker applies maskLargeResult's windows to a stream: a window is
// redacted once its bytes and its overlap have arrived (or the stream ended),
// so the published text is exactly what maskLargeResult returns for the whole
// result. Raw bytes are kept only from the first unpublished one.
type streamMasker struct {
	structural protection.StructuralMasker
	literals   []string
	reveal     protection.Reveal
	emit       func(string) bool
	raw        []byte
	base       int // absolute offset of raw[0]
	start      int // absolute start of the next window
	cursor     int // absolute end of the published text
}

func newStreamMasker(literals []string, reveal protection.Reveal, emit func(string) bool) *streamMasker {
	return &streamMasker{structural: protection.StructuralMasker{Reveal: reveal}, literals: literals, reveal: reveal, emit: emit}
}

func (m *streamMasker) feed(data []byte, final bool) bool {
	m.raw = append(m.raw, m.structural.Feed(data, final)...)
	total := m.base + len(m.raw)
	text := func(from, to int) string { return string(m.raw[from-m.base : to-m.base]) }
	for m.start < total && (final || m.start+largeResultMaskChunkBytes+largeResultMaskOverlap <= total) {
		start := m.start
		end := min(start+largeResultMaskChunkBytes, total)
		next := end
		var out []byte
		for _, span := range protection.SpansReveal(text(start, min(end+largeResultMaskOverlap, total)), m.literals, m.reveal) {
			if start+span.Start >= end {
				break
			}
			out = append(out, text(m.cursor, start+span.Start)...)
			out = append(out, span.Replacement...)
			m.cursor = start + span.End
			next = max(next, m.cursor)
		}
		m.start = next
		out = append(out, text(m.cursor, m.start)...)
		m.cursor = m.start
		if !m.emit(string(out)) {
			return false
		}
	}
	m.raw = append(m.raw[:0], m.raw[m.cursor-m.base:]...)
	m.base = m.cursor
	return true
}

func (l *largeResults) startStream() bool {
	select {
	case l.streams <- struct{}{}:
		return true
	default:
		return false
	}
}

func (l *largeResults) endStream() { <-l.streams }

// open stores an empty streamed entry that reserves the largest result size
// against the quotas until it ends.
func (l *largeResults) open(s Subject, ancestors []Subject, cancel func(), scope largeResultScope) (string, *largeEntry) {
	ref := l.newRef()
	entry := &largeEntry{scope: scope, subject: s, readers: append([]Subject{s}, ancestors...), size: l.options.MaxBytes, streaming: true, ready: make(chan struct{}), cancel: cancel}
	l.insert(ref, entry)
	return ref, entry
}

// ending marks a stream whose body ended: its first answer then waits for
// the outcome instead of a preview.
func (l *largeResults) ending(entry *largeEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	entry.ending = true
}

// publish appends redacted text; false means the entry was dropped.
func (l *largeResults) publish(ref string, entry *largeEntry, text string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.entries[ref] != entry {
		return false
	}
	entry.partial = append(entry.partial, text...)
	if !entry.ending && len(entry.partial) >= l.options.InlineBytes/2 {
		entry.markReady()
	}
	return true
}

// finish ends a stream: complete keeps the text, failure keeps nothing.
func (l *largeResults) finish(ref string, entry *largeEntry, reason string) {
	defer entry.markReady()
	l.mu.Lock()
	defer l.mu.Unlock()
	entry.streaming = false
	if l.entries[ref] != entry {
		return
	}
	if reason != "" {
		entry.failure = reason
		l.resize(entry, 0)
	} else {
		entry.body = string(entry.partial)
		l.resize(entry, len(entry.body))
		l.stored.Add(1)
	}
	entry.partial = nil
}

// streamEnvelope is the first answer of a streamed result: the usual envelope
// when it already ended, otherwise a preview marked as still arriving.
func (l *largeResults) streamEnvelope(ref string, entry *largeEntry) (json.RawMessage, int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.entries[ref] != entry {
		return nil, 0, fail(codeLimitExceeded, "large result storage is full")
	}
	if entry.failure != "" {
		return nil, 0, streamError(entry.failure)
	}
	if !entry.streaming {
		return l.envelope(ref, entry.body), len(entry.body), nil
	}
	published := entry.partial[:completeRunes(entry.partial)]
	preview := string(published[:runeStart(published, min(len(published), l.options.InlineBytes/2))])
	encoded, _ := json.Marshal(map[string]any{"large_result": map[string]any{
		"result_ref": ref, "total_bytes": len(published), "preview": preview, "next_offset": len(preview), "pending": true,
		"expires_in_seconds": int(l.options.TTL / time.Second), "page_bytes": l.options.PageBytes,
		"how_to_continue": "The rest of this result is still arriving. Call tool_orchestrator_read_result with this result_ref and next_offset to read more; total_bytes grows until a page reports complete.",
	}})
	return encoded, len(published), nil
}

// readPartial reads a streamed entry that has not ended, or reports its
// failure. Callers hold mu.
func (l *largeResults) readPartial(entry *largeEntry, in ResultRead) (ResultPage, error) {
	if entry.failure != "" {
		return ResultPage{}, &Error{Code: "execution_failed", Message: resultStreamFailed}
	}
	l.reads.Add(1)
	published := entry.partial[:completeRunes(entry.partial)]
	var page ResultPage
	if in.Query != "" {
		page = l.search(string(published), in)
	} else {
		limit := l.options.PageBytes
		if in.Limit > 0 && in.Limit < limit {
			limit = in.Limit
		}
		start := runeStart(published, min(in.Offset, len(published)))
		end := runeStart(published, min(start+limit, len(published)))
		page = ResultPage{ResultRef: in.ResultRef, TotalBytes: len(published), Offset: start, NextOffset: end, Content: string(published[start:end])}
	}
	page.Complete, page.Pending = false, true
	return page, nil
}

// completeRunes is the length of p without a trailing incomplete UTF-8 rune.
func completeRunes(p []byte) int {
	for k := 1; k <= utf8.UTFMax && k <= len(p); k++ {
		if utf8.RuneStart(p[len(p)-k]) {
			if !utf8.FullRune(p[len(p)-k:]) {
				return len(p) - k
			}
			break
		}
	}
	return len(p)
}

// streamError is the caller's error for a stream that failed before its first
// page was returned.
func streamError(reason string) error {
	switch reason {
	case ReasonInvalidResult, ReasonResponseTooLarge:
		return DownstreamError(reason, invalidResultMessage)
	case codeForbidden:
		return fail(codeForbidden, errRevoked.Error())
	case codeTimeout:
		return fail(codeTimeout, "tool execution timed out")
	case codeLimitExceeded:
		return fail(codeLimitExceeded, "large result storage is full")
	default:
		return fail(codeUnavailable, "tool dependency unavailable")
	}
}
