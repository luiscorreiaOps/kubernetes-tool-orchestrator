package orchestrator

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
)

type largeEnvelope struct {
	LargeResult struct {
		ResultRef  string `json:"result_ref"`
		TotalBytes int    `json:"total_bytes"`
		Preview    string `json:"preview"`
		NextOffset int    `json:"next_offset"`
		Expires    int    `json:"expires_in_seconds"`
		PageBytes  int    `json:"page_bytes"`
		HowTo      string `json:"how_to_continue"`
	} `json:"large_result"`
}

func smallLargeOptions() LargeResultOptions {
	return LargeResultOptions{InlineBytes: 1024, MaxBytes: 256 << 10, PageBytes: 1024, TTL: time.Minute, TotalBytes: 1 << 20, ActorBytes: 512 << 10, Entries: 16}
}

// largeCore returns a core whose executor answers with *output.
func largeCore(t *testing.T, output *atomic.Value, change func(*Options)) *Core {
	t.Helper()
	return fixture(t, nil, func(o *Options) {
		options := smallLargeOptions()
		o.LargeResults = &options
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			return output.Load().(json.RawMessage), nil
		})
		if change != nil {
			change(o)
		}
	})
}

func output(value string) *atomic.Value {
	v := &atomic.Value{}
	v.Store(json.RawMessage(value))
	return v
}

func textResult(size int) string {
	return `{"text":"` + strings.Repeat("status ok ", size/10) + `"}`
}

func parseEnvelope(t *testing.T, raw json.RawMessage) largeEnvelope {
	t.Helper()
	var envelope largeEnvelope
	if !isLargeEnvelope(raw) || json.Unmarshal(raw, &envelope) != nil || envelope.LargeResult.ResultRef == "" {
		t.Fatal("not a large result envelope", string(raw))
	}
	return envelope
}

func keepResult(t *testing.T, c *Core, s Subject) largeEnvelope {
	t.Helper()
	raw, e := c.Execute(t.Context(), s, call)
	if e != nil {
		t.Fatal(e)
	}
	return parseEnvelope(t, raw)
}

func TestLargeResultInlineKeepAndReject(t *testing.T) {
	out := output(`{"ok":true}`)
	c := largeCore(t, out, nil)
	if raw, e := c.Execute(t.Context(), subject, call); e != nil || string(raw) != `{"ok":true}` {
		t.Fatal("small result not inline", string(raw), e)
	}
	big := textResult(20 << 10)
	out.Store(json.RawMessage(big))
	envelope := keepResult(t, c, subject).LargeResult
	if envelope.TotalBytes != len(big) || envelope.NextOffset != len(envelope.Preview) || len(envelope.Preview) > 512 || !strings.HasPrefix(big, envelope.Preview) {
		t.Fatal("envelope", envelope.TotalBytes, envelope.NextOffset, len(envelope.Preview))
	}
	if envelope.Expires != 60 || envelope.PageBytes != 1024 || !strings.Contains(envelope.HowTo, "tool_orchestrator_read_result") || LargeResultOwner(envelope.ResultRef) != "" {
		t.Fatal("envelope metadata", envelope)
	}
	// Small in bytes but beyond the inline structural bounds (512 list items).
	list := "[" + strings.TrimSuffix(strings.Repeat("1,", 600), ",") + "]"
	out.Store(json.RawMessage(list))
	kept := keepResult(t, c, subject).LargeResult
	first, e := c.ReadResult(subject, ResultRead{ResultRef: kept.ResultRef})
	rest, _ := c.ReadResult(subject, ResultRead{ResultRef: kept.ResultRef, Offset: first.NextOffset})
	if e != nil || first.Content+rest.Content != list || first.Complete || !rest.Complete || kept.TotalBytes != len(list) {
		t.Fatal("structural overflow not kept", first, rest, e)
	}
	for _, rejected := range []string{"{" + strings.Repeat(" ", 2048), "{", textResult(300 << 10)} {
		out.Store(json.RawMessage(rejected))
		if _, e = c.Execute(t.Context(), subject, call); Code(e) != "execution_failed" {
			t.Fatal("accepted invalid or oversized result", len(rejected), e)
		}
	}
}

func TestLargeResultPagingKeepsRunes(t *testing.T) {
	l, e := newLargeResults(smallLargeOptions())
	if e != nil {
		t.Fatal(e)
	}
	body := `["` + strings.Repeat("ação €𝄞 ", 400) + `"]`
	ref, stored := l.keep(subject, nil, []byte(body), nil, 0, resultScope(definition))
	if stored != body {
		t.Fatal("unexpected masking")
	}
	if rebuilt := readAllPages(t, l, ref, len(body)); rebuilt != body {
		t.Fatal("pages do not rebuild the result")
	}
	capped, _ := l.read(subject, ResultRead{ResultRef: ref, Limit: 1 << 20}, nil)
	if len(capped.Content) > 1024 || capped.Complete {
		t.Fatal("limit not capped to page_bytes", len(capped.Content))
	}
	// An offset inside a multi-byte rune moves back to the rune start.
	mid := strings.Index(body, "€") + 1
	if page, _ := l.read(subject, ResultRead{ResultRef: ref, Offset: mid, Limit: 10}, nil); page.Offset != mid-1 || !strings.HasPrefix(page.Content, "€") {
		t.Fatal("offset split a rune", page)
	}
	if page, _ := l.read(subject, ResultRead{ResultRef: ref, Offset: len(body) + 10}, nil); page.Content != "" || !page.Complete || page.Offset != len(body) {
		t.Fatal("offset beyond the end", page)
	}
}

func TestLargeResultSearch(t *testing.T) {
	l, _ := newLargeResults(smallLargeOptions())
	var body strings.Builder
	body.WriteString(`["`)
	for i := range 30 {
		body.WriteString(strings.Repeat("filler ", 50+i))
		body.WriteString("Needle ")
	}
	body.WriteString(`"]`)
	ref, text := l.keep(subject, nil, []byte(body.String()), nil, 0, resultScope(definition))
	page, e := l.read(subject, ResultRead{ResultRef: ref, Query: "NEEDLE"}, nil)
	if e != nil || len(page.Matches) != MaxLargeResultMatches || page.Complete {
		t.Fatal("default match cap", len(page.Matches), page.Complete, e)
	}
	for _, match := range page.Matches {
		if text[match.Offset:match.Offset+6] != "Needle" || !strings.Contains(match.Context, "Needle") || len(match.Context) > 2*largeResultMatchContext+6 {
			t.Fatal("match", match)
		}
	}
	last := page.Matches[len(page.Matches)-1]
	if page.NextOffset != last.Offset+6 {
		t.Fatal("next offset", page.NextOffset, last.Offset)
	}
	rest, _ := l.read(subject, ResultRead{ResultRef: ref, Query: "needle", Offset: page.NextOffset}, nil)
	if len(rest.Matches) != 10 || !rest.Complete || rest.NextOffset != len(text) {
		t.Fatal("continued search", len(rest.Matches), rest.Complete)
	}
	few, _ := l.read(subject, ResultRead{ResultRef: ref, Query: "needle", MaxMatches: 3}, nil)
	if len(few.Matches) != 3 || few.Complete || few.Matches[0].Offset != page.Matches[0].Offset {
		t.Fatal("max_matches", few)
	}
	none, _ := l.read(subject, ResultRead{ResultRef: ref, Query: "absent", Offset: len(text) + 5}, nil)
	if len(none.Matches) != 0 || !none.Complete {
		t.Fatal("no match", none)
	}
}

// Lower-casing may change the byte length of a rune; offsets must still refer
// to the stored text and context slices must stay inside it.
func TestLargeResultSearchOffsetsWithCaseChangingRunes(t *testing.T) {
	l, _ := newLargeResults(smallLargeOptions())
	// "Ⱥ" grows and the Kelvin sign shrinks when lower-cased.
	for _, filler := range []string{"Ⱥ", "\u212a"} {
		for _, body := range []string{`["` + strings.Repeat(filler, 300) + ` Needle ` + strings.Repeat(filler, 300) + `"]`, `["` + strings.Repeat(filler, 600) + ` Needle"]`} {
			ref, text := l.keep(subject, nil, []byte(body), nil, 0, resultScope(definition))
			page, e := l.read(subject, ResultRead{ResultRef: ref, Query: "needle"}, nil)
			if e != nil || len(page.Matches) != 1 || !page.Complete {
				t.Fatal(filler, page, e)
			}
			match := page.Matches[0]
			if text[match.Offset:match.Offset+6] != "Needle" || !utf8.ValidString(match.Context) || !strings.Contains(match.Context, "Needle") {
				t.Fatal(filler, "offset does not point at the match", match.Offset)
			}
			if page, _ = l.read(subject, ResultRead{ResultRef: ref, Query: strings.ToLower(filler), MaxMatches: 1}, nil); len(page.Matches) != 1 || !strings.HasPrefix(text[page.Matches[0].Offset:], filler) || page.NextOffset != page.Matches[0].Offset+len(filler) {
				t.Fatal(filler, "case-insensitive non-ASCII match", page.Matches)
			}
		}
	}
}

func TestReadResultValidation(t *testing.T) {
	disabled := fixture(t, nil, nil)
	if _, e := disabled.ReadResult(subject, ResultRead{ResultRef: "kr1_x_y"}); Code(e) != "not_found" || disabled.LargeResultsEnabled() || disabled.LargeResultSelf() != "" || disabled.LargeResultPeer(t.Context(), "10.0.0.1:8080") {
		t.Fatal("disabled core", e)
	}
	c := largeCore(t, output(`{}`), nil)
	for _, in := range []ResultRead{{}, {ResultRef: strings.Repeat("r", 257)}, {ResultRef: "r", Offset: -1}, {ResultRef: "r", Limit: -1}, {ResultRef: "r", MaxMatches: -1}, {ResultRef: "r", Query: strings.Repeat("q", MaxLargeResultQueryBytes+1)}, {ResultRef: "r", Query: "\xff"}} {
		if _, e := c.ReadResult(subject, in); Code(e) != "invalid_arguments" {
			t.Fatal("accepted invalid read", in, e)
		}
	}
}

func TestLargeResultIsolationAndExpiry(t *testing.T) {
	c := largeCore(t, output(textResult(8<<10)), nil)
	ref := keepResult(t, c, subject).LargeResult.ResultRef
	if _, e := c.ReadResult(subject, ResultRead{ResultRef: ref}); e != nil {
		t.Fatal(e)
	}
	_, unknown := c.ReadResult(subject, ResultRead{ResultRef: "kr1__unknown"})
	others := []Subject{{"tenant-b", subject.ActorID, subject.AgentID, subject.SessionID}, {subject.TenantID, "user-b", subject.AgentID, subject.SessionID}, {subject.TenantID, subject.ActorID, "product-b", subject.SessionID}, {subject.TenantID, subject.ActorID, subject.AgentID, "chat-b"}}
	for _, other := range others {
		if _, e := c.ReadResult(other, ResultRead{ResultRef: ref}); Code(e) != "not_found" || e.Error() != unknown.Error() {
			t.Fatal("cross-context read", other, e)
		}
	}
	start := time.Now()
	c.large.now = func() time.Time { return start.Add(2 * time.Minute) }
	if _, e := c.ReadResult(subject, ResultRead{ResultRef: ref}); Code(e) != "not_found" || e.Error() != unknown.Error() {
		t.Fatal("expired result readable", e)
	}
	var metrics bytes.Buffer
	c.Metrics(&metrics)
	for _, line := range []string{`tool_orchestrator_large_results_total{event="stored"} 1`, `tool_orchestrator_large_results_total{event="evicted"} 1`, `tool_orchestrator_large_results_total{event="read"} 1`, `tool_orchestrator_large_results_total{event="not_found"} 6`, "tool_orchestrator_large_results_stored 0", "tool_orchestrator_large_results_stored_bytes 0", fmt.Sprintf("tool_orchestrator_large_results_capacity_bytes %d", c.large.options.TotalBytes), fmt.Sprintf("tool_orchestrator_large_results_capacity %d", c.large.options.Entries)} {
		if !strings.Contains(metrics.String(), line+"\n") {
			t.Fatal("missing metric", line, metrics.String())
		}
	}
	var none bytes.Buffer
	fixture(t, nil, nil).Metrics(&none)
	if strings.Contains(none.String(), "large_results") {
		t.Fatal("metrics without large results")
	}
}

func TestDelegationAncestorReadsChildResult(t *testing.T) {
	c := taskCore(t, func(o *Options) {
		options := smallLargeOptions()
		o.LargeResults = &options
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			return json.RawMessage(textResult(4 << 10)), nil
		})
	})
	root := beginTask(t, c, taskPolicy())
	child := delegateTask(t, root, "child")
	raw, e := taskCall(t, child).Wait(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	ref := parseEnvelope(t, raw).LargeResult.ResultRef
	childSubject := subject
	childSubject.AgentID = "child"
	sibling := subject
	sibling.AgentID = "grandchild"
	for _, reader := range []Subject{subject, childSubject} {
		if _, e = c.ReadResult(reader, ResultRead{ResultRef: ref}); e != nil {
			t.Fatal("delegation chain cannot read", reader, e)
		}
	}
	if _, e = c.ReadResult(sibling, ResultRead{ResultRef: ref}); Code(e) != "not_found" {
		t.Fatal("agent outside the chain read a child result", e)
	}
}

func evictionStore(t *testing.T, change func(*LargeResultOptions)) *largeResults {
	t.Helper()
	options := LargeResultOptions{InlineBytes: 1024, MaxBytes: 2048, PageBytes: 1024, TTL: time.Minute, ActorBytes: 4096, TotalBytes: 1 << 20, Entries: 64}
	change(&options)
	l, e := newLargeResults(options)
	if e != nil {
		t.Fatal(e)
	}
	return l
}

func actor(id string) Subject { return Subject{"tenant-a", id, "product-a", "chat-a"} }

func present(l *largeResults, refs ...string) string {
	var out []string
	for _, ref := range refs {
		if _, ok := l.entries[ref]; ok {
			out = append(out, "1")
		} else {
			out = append(out, "0")
		}
	}
	return strings.Join(out, "")
}

func TestLargeResultEviction(t *testing.T) {
	blob := []byte(`"` + strings.Repeat("x", 1998) + `"`)
	perActor := evictionStore(t, func(*LargeResultOptions) {})
	b1, _ := perActor.keep(actor("b"), nil, blob, nil, 0, resultScope(definition))
	a1, _ := perActor.keep(actor("a"), nil, blob, nil, 0, resultScope(definition))
	a2, _ := perActor.keep(actor("a"), nil, blob, nil, 0, resultScope(definition))
	a3, _ := perActor.keep(actor("a"), nil, blob, nil, 0, resultScope(definition))
	if present(perActor, b1, a1, a2, a3) != "1011" || perActor.actors[actorKey{"tenant-a", "a"}] != 4000 || perActor.evicted.Load() != 1 {
		t.Fatal("per-actor eviction", present(perActor, b1, a1, a2, a3))
	}
	total := evictionStore(t, func(o *LargeResultOptions) { o.TotalBytes = 5000 })
	r1, _ := total.keep(actor("a"), nil, blob, nil, 0, resultScope(definition))
	r2, _ := total.keep(actor("b"), nil, blob, nil, 0, resultScope(definition))
	r3, _ := total.keep(actor("c"), nil, blob, nil, 0, resultScope(definition))
	if present(total, r1, r2, r3) != "011" || total.bytes != 4000 {
		t.Fatal("total byte eviction", present(total, r1, r2, r3))
	}
	if _, ok := total.actors[actorKey{"tenant-a", "a"}]; ok {
		t.Fatal("empty actor accounting kept")
	}
	count := evictionStore(t, func(o *LargeResultOptions) { o.Entries = 2 })
	r1, _ = count.keep(actor("a"), nil, blob, nil, 0, resultScope(definition))
	r2, _ = count.keep(actor("b"), nil, blob, nil, 0, resultScope(definition))
	r3, _ = count.keep(actor("c"), nil, blob, nil, 0, resultScope(definition))
	if present(count, r1, r2, r3) != "011" || len(count.order) != 2 {
		t.Fatal("entry eviction", present(count, r1, r2, r3))
	}
}

func TestLargeResultOptions(t *testing.T) {
	c := largeCore(t, output(`{}`), func(o *Options) { o.LargeResults = &LargeResultOptions{} })
	got := c.large.options
	if got.InlineBytes != 16<<10 || got.MaxBytes != 4<<20 || got.PageBytes != 16<<10 || got.TTL != 10*time.Minute || got.TotalBytes != 256<<20 || got.ActorBytes != 32<<20 || got.Entries != 1024 {
		t.Fatal("defaults", got)
	}
	peers := peerSet{}
	invalid := []func(*LargeResultOptions){
		func(o *LargeResultOptions) { o.InlineBytes = 512 },
		func(o *LargeResultOptions) { o.InlineBytes = MaxResultBytes + 1 },
		func(o *LargeResultOptions) { o.MaxBytes = o.InlineBytes },
		func(o *LargeResultOptions) { o.MaxBytes = MaxLargeResultBytes + 1 },
		func(o *LargeResultOptions) { o.PageBytes = 512 },
		func(o *LargeResultOptions) { o.PageBytes = MaxLargeResultPageBytes + 1 },
		func(o *LargeResultOptions) { o.ActorBytes = o.MaxBytes - 1 },
		func(o *LargeResultOptions) { o.TotalBytes = o.ActorBytes - 1 },
		func(o *LargeResultOptions) { o.TotalBytes = MaxLargeResultTotalBytes + 1 },
		func(o *LargeResultOptions) { o.Entries = -1 },
		func(o *LargeResultOptions) { o.Entries = MaxLargeResultEntries + 1 },
		func(o *LargeResultOptions) { o.TTL = 29 * time.Second },
		func(o *LargeResultOptions) { o.TTL = MaxLargeResultTTL + time.Second },
		func(o *LargeResultOptions) { o.Self = "10.0.0.1:8080" },
		func(o *LargeResultOptions) { o.Peers = &peers },
		func(o *LargeResultOptions) { o.Self, o.Peers = "replica.local:8080", &peers },
		func(o *LargeResultOptions) { o.Self, o.Peers = "10.0.0.1", &peers },
		func(o *LargeResultOptions) { o.Self, o.Peers = "10.0.0.1:", &peers },
	}
	for i, change := range invalid {
		options := smallLargeOptions()
		change(&options)
		if _, e := New(Options{Registry: &fakeRegistry{}, Executor: c.options.Executor, LargeResults: &options}); Code(e) != "limit_exceeded" {
			t.Fatal("accepted invalid large result options", i, e)
		}
	}
	options := smallLargeOptions()
	options.Self, options.Peers = "10.0.0.1:8080", &peers
	if _, e := newLargeResults(options); e != nil {
		t.Fatal(e)
	}
}

func TestLargeResultOwner(t *testing.T) {
	encoded := base64.RawURLEncoding.EncodeToString([]byte("10.0.0.1:8080"))
	cases := map[string]string{"kr1_" + encoded + ".id": "10.0.0.1:8080", "kr1_.id": "", "kr2_" + encoded + ".id": "", "kr1_" + encoded: "", "kr1_!!!.id": "", "kr1_a.b.c": "", "kr1_" + encoded + "_id": ""}
	for ref, owner := range cases {
		if got := LargeResultOwner(ref); got != owner {
			t.Fatal(ref, got)
		}
	}
	l, _ := newLargeResults(LargeResultOptions{Self: "10.0.0.1:8080", Peers: &peerSet{}})
	// Regression: base64url output contains "_", so every reference must still
	// decode to its owner whatever random bytes it carries.
	for range 200 {
		if ref, _ := l.keep(subject, nil, []byte(`{}`), nil, 0, resultScope(definition)); LargeResultOwner(ref) != "10.0.0.1:8080" {
			t.Fatal("owner not encoded", ref)
		}
	}
}

func TestLargeEnvelopePreviewKeepsRunes(t *testing.T) {
	l, _ := newLargeResults(smallLargeOptions())
	body := `"` + strings.Repeat("é", 600) + `"`
	envelope := parseEnvelope(t, l.envelope("kr1__x", body)).LargeResult
	if !utf8.ValidString(envelope.Preview) || len(envelope.Preview) > 512 || envelope.NextOffset != len(envelope.Preview) || envelope.TotalBytes != len(body) {
		t.Fatal("preview", envelope)
	}
	if isLargeEnvelope(json.RawMessage(`{"large":1}`)) {
		t.Fatal("ordinary result treated as envelope")
	}
}

func TestMaskLargeResultRedactsSecrets(t *testing.T) {
	raw := `{"rows":[{"email":"person@example.test","note":"call +1 (415) 555-2671","password":"hunter2"},"token=abc123 and literal-credential-value"]}` + strings.Repeat(" ", 1024)
	masked := maskLargeResult([]byte(raw), []string{"literal-credential-value"}, 0)
	for _, leaked := range []string{"person@example.test", "555-2671", "hunter2", "abc123", "literal-credential-value"} {
		if strings.Contains(masked, leaked) {
			t.Fatal("leaked", leaked, masked)
		}
	}
	if !strings.Contains(masked, `"note":"call `) || !strings.Contains(masked, `"password":"[REDACTED]"`) || !json.Valid([]byte(masked)) {
		t.Fatal("over-redacted", masked)
	}
	if maskLargeResult(nil, nil, 0) != "" {
		t.Fatal("empty result")
	}
}

// Regression: a secret that crosses a mask window boundary is redacted whole.
func TestMaskLargeResultSecretAcrossWindowBoundary(t *testing.T) {
	for _, secret := range []string{"person@example.test", "literal-credential-value", "AKIAABCDEFGHIJKLMNOP"} {
		for shift := 1; shift < len(secret); shift++ {
			prefix := strings.Repeat(" ", largeResultMaskChunkBytes-shift)
			raw := prefix + secret + strings.Repeat(" ", 2*largeResultMaskChunkBytes)
			masked := maskLargeResult([]byte(raw), []string{"literal-credential-value"}, 0)
			want := prefix + protection.Redacted + strings.Repeat(" ", 2*largeResultMaskChunkBytes)
			if masked != want {
				t.Fatal("secret across the window boundary", secret, shift, strings.Count(masked, protection.Redacted))
			}
		}
	}
	// A secret inside the overlap is left for the next window and redacted once.
	raw := strings.Repeat(" ", largeResultMaskChunkBytes+100) + "person@example.test" + strings.Repeat(" ", 100)
	if masked := maskLargeResult([]byte(raw), nil, 0); strings.Count(masked, protection.Redacted) != 1 || strings.Contains(masked, "person") {
		t.Fatal("secret in overlap")
	}
}

func TestMaskLargeResultGiantJSONString(t *testing.T) {
	text := strings.Repeat("status ok, ", 12<<10)
	raw := `{"content":[{"type":"text","text":"` + text[:len(text)/2] + `contact person@example.test ` + text[len(text)/2:] + `"}]}`
	masked := maskLargeResult([]byte(raw), nil, 0)
	if strings.Contains(masked, "person@example.test") || strings.Count(masked, protection.Redacted) != 1 {
		t.Fatal("e-mail in a giant string not redacted")
	}
	if len(masked) < len(raw)-len("person@example.test") || !json.Valid([]byte(masked)) || strings.Count(masked, "status ok") != strings.Count(raw, "status ok") {
		t.Fatal("whole string redacted instead of the secret")
	}
}

func TestLargeEnvelopesAreNotCached(t *testing.T) {
	c, count := cachedCore(t, func(o *Options) {
		cache := CacheOptions{Entries: 8, Bytes: 1 << 20, TTL: time.Second}
		o.ResultCache = &cache
		options := smallLargeOptions()
		o.LargeResults = &options
		executor := o.Executor
		o.Executor = executeFunc(func(ctx context.Context, s Subject, d Definition, a json.RawMessage, k string) (json.RawMessage, error) {
			_, _ = executor.Execute(ctx, s, d, a, k)
			return json.RawMessage(textResult(4 << 10)), nil
		})
	})
	first := keepResult(t, c, subject).LargeResult.ResultRef
	second := keepResult(t, c, subject).LargeResult.ResultRef
	if count.Load() != 2 || first == second {
		t.Fatal("large envelope served from the result cache", count.Load())
	}
}

// readAllPages reads a stored result in 333-byte pages and checks each page.
func readAllPages(t *testing.T, l *largeResults, ref string, total int) string {
	t.Helper()
	var rebuilt strings.Builder
	for offset := 0; ; {
		page, e := l.read(subject, ResultRead{ResultRef: ref, Offset: offset, Limit: 333}, nil)
		if e != nil || !utf8.ValidString(page.Content) || page.Offset != offset || len(page.Content) > 333 {
			t.Fatal("page", offset, page.Content, e)
		}
		rebuilt.WriteString(page.Content)
		if page.Complete {
			if page.NextOffset != total || page.TotalBytes != total {
				t.Fatal("completion", page)
			}
			return rebuilt.String()
		}
		offset = page.NextOffset
	}
}

func TestLargeResultRedactionConcurrencyHonoursDeadline(t *testing.T) {
	out := output(textResult(20 << 10))
	c := largeCore(t, out, nil)
	for range largeResultMaskConcurrency {
		c.large.masking <- struct{}{}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, e := c.protectOrKeep(ctx, subject, definition, json.RawMessage(textResult(20<<10)), nil); Code(e) != codeTimeout {
		t.Fatal("redaction ran beyond the per-replica bound", e)
	}
	<-c.large.masking
	if raw, e := c.protectOrKeep(t.Context(), subject, definition, json.RawMessage(textResult(20<<10)), nil); e != nil || !isLargeEnvelope(raw) {
		t.Fatal("redaction slot not usable after release", e)
	}
	if len(c.large.masking) != largeResultMaskConcurrency-1 {
		t.Fatal("redaction slot leaked", len(c.large.masking))
	}
}

func TestCompletedResultRequiresCurrentToolAccess(t *testing.T) {
	registry := &fakeRegistry{}
	core := largeCore(t, output(textResult(8<<10)), func(o *Options) { o.Registry = registry })
	defer core.Close()
	request := ResultRead{ResultRef: keepResult(t, core, subject).LargeResult.ResultRef}
	if _, err := core.ReadResultContext(t.Context(), subject, request); err != nil {
		t.Fatal(err)
	}
	registry.definition = func(string) (Definition, error) {
		changed := definition
		changed.Target = "changed-worker"
		return changed, nil
	}
	if _, err := core.ReadResultContext(t.Context(), subject, request); Code(err) != "not_found" {
		t.Fatal("result still available after the tool route changed", err)
	}
	registry.bindings = func() (AgentBindings, error) { return AgentBindings{}, nil }
	if _, err := core.ReadResultContext(t.Context(), subject, request); Code(err) != "not_found" {
		t.Fatal("result still available after grant revocation", err)
	}
}
