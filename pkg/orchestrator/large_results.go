package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
)

// Large results: a tool response above the inline budget is masked, kept for a
// short time, and returned to the model as a preview plus a result reference.
// The model reads further pages or searches the text with
// tool_orchestrator_read_result. Nothing unbounded reaches the model context.
const (
	MaxLargeResultBytes       = 16 << 20
	MaxLargeResultTotalBytes  = 1 << 30
	MaxLargeResultEntries     = 4096
	MaxLargeResultTTL         = 30 * time.Minute
	MaxLargeResultPageBytes   = 32 << 10
	MaxLargeResultQueryBytes  = 256
	MaxLargeResultMatches     = 20
	largeResultEnvelopeKey    = `{"large_result":`
	largeResultRefPrefix      = "kr1_"
	largeResultMaskChunkBytes = 32 << 10
	largeResultMaskOverlap    = 16 << 10
	largeResultMatchContext   = 200
	// Redaction of a large result is CPU work in the API process (about 30 MB/s
	// per core); a fixed number of concurrent redactions per replica keeps a
	// burst of large results from starving every other request.
	largeResultMaskConcurrency = 4
	largeResultNotFound        = "result reference not found or expired; run the tool again"
)

// LargeResultOptions enables paged large results. Zero values select defaults.
type LargeResultOptions struct {
	InlineBytes int           // largest result returned directly (default 16 KiB)
	MaxBytes    int           // largest stored result (default 4 MiB)
	PageBytes   int           // largest page returned by one read (default 16 KiB)
	TTL         time.Duration // lifetime of a stored result (default 10 minutes)
	TotalBytes  int           // stored bytes on this replica (default 256 MiB)
	ActorBytes  int           // stored bytes per tenant actor (default 32 MiB)
	Entries     int           // stored results on this replica (default 1024)
	// Self is this replica's routable address (ip:port) when results may be read
	// through another replica; Peers confirms an owner address is a live replica.
	Self  string
	Peers LargeResultPeers
}

// LargeResultPeers reports whether an address belongs to a current replica of
// this deployment. Reads are forwarded only to confirmed peers.
type LargeResultPeers interface {
	Contains(ctx context.Context, address string) bool
}

// ResultPage is one bounded slice of a stored result.
type ResultPage struct {
	ResultRef  string        `json:"result_ref"`
	TotalBytes int           `json:"total_bytes"`
	Offset     int           `json:"offset"`
	NextOffset int           `json:"next_offset"`
	Complete   bool          `json:"complete"`
	Content    string        `json:"content,omitempty"`
	Matches    []ResultMatch `json:"matches,omitempty"`
	// Pending marks a result still arriving: total_bytes is what has been
	// redacted so far and grows until complete is true.
	Pending bool `json:"pending,omitempty"`
}

// ResultMatch is a search hit with surrounding text.
type ResultMatch struct {
	Offset  int    `json:"offset"`
	Context string `json:"context"`
}

// ResultRead is a read request for a stored result.
type ResultRead struct {
	ResultRef  string `json:"result_ref"`
	Offset     int    `json:"offset,omitempty"`
	Limit      int    `json:"limit,omitempty"`
	Query      string `json:"query,omitempty"`
	MaxMatches int    `json:"max_matches,omitempty"`
}

// largeResultScope stores the original route without retaining arguments,
// schemas, credentials or unredacted content.
type largeResultScope struct {
	toolID, version, target, remoteName, effect, secretRef string
}

func resultScope(d Definition) largeResultScope {
	return largeResultScope{d.ID, d.Version, d.Target, d.RemoteName, d.Effect, d.SecretRef}
}

type largeEntry struct {
	scope   largeResultScope
	subject Subject
	readers []Subject // the subject and its delegation ancestors
	body    string
	size    int // bytes counted against the quotas
	expires time.Time
	// A streamed entry grows in partial until it ends complete (body) or
	// failed (nothing readable). ready closes once the preview is published or
	// the stream ended; cancel stops the stream when the entry is dropped.
	streaming bool
	ending    bool
	partial   []byte
	failure   string
	ready     chan struct{}
	readyOnce sync.Once
	cancel    func()
}

func (e *largeEntry) markReady() { e.readyOnce.Do(func() { close(e.ready) }) }

type largeResults struct {
	options LargeResultOptions
	mu      sync.Mutex
	entries map[string]*largeEntry
	order   []string
	bytes   int
	actors  map[actorKey]int
	stored  atomic.Uint64
	evicted atomic.Uint64
	reads   atomic.Uint64
	missing atomic.Uint64
	now     func() time.Time
	masking chan struct{}
	streams chan struct{}
}

func newLargeResults(o LargeResultOptions) (*largeResults, error) {
	o = largeResultDefaults(o)
	if !validLargeResultOptions(o) {
		return nil, fail(codeLimitExceeded, "large result options exceed supported envelope")
	}
	return &largeResults{options: o, entries: map[string]*largeEntry{}, actors: map[actorKey]int{}, now: time.Now, masking: make(chan struct{}, largeResultMaskConcurrency), streams: make(chan struct{}, maxResultStreams)}, nil
}

func largeResultDefaults(o LargeResultOptions) LargeResultOptions {
	defaults := LargeResultOptions{InlineBytes: 16 << 10, MaxBytes: 4 << 20, PageBytes: 16 << 10, TTL: 10 * time.Minute, TotalBytes: 256 << 20, ActorBytes: 32 << 20, Entries: 1024}
	o.InlineBytes = orDefault(o.InlineBytes, defaults.InlineBytes)
	o.MaxBytes = orDefault(o.MaxBytes, defaults.MaxBytes)
	o.PageBytes = orDefault(o.PageBytes, defaults.PageBytes)
	o.TotalBytes = orDefault(o.TotalBytes, defaults.TotalBytes)
	o.ActorBytes = orDefault(o.ActorBytes, defaults.ActorBytes)
	o.Entries = orDefault(o.Entries, defaults.Entries)
	if o.TTL == 0 {
		o.TTL = defaults.TTL
	}
	return o
}

func orDefault(value, fallback int) int {
	if value == 0 {
		return fallback
	}
	return value
}

func validLargeResultOptions(o LargeResultOptions) bool {
	sizes := o.InlineBytes >= 1024 && o.InlineBytes <= MaxResultBytes && o.MaxBytes > o.InlineBytes && o.MaxBytes <= MaxLargeResultBytes
	page := o.PageBytes >= 1024 && o.PageBytes <= MaxLargeResultPageBytes
	totals := o.ActorBytes >= o.MaxBytes && o.TotalBytes >= o.ActorBytes && o.TotalBytes <= MaxLargeResultTotalBytes
	counts := o.Entries >= 1 && o.Entries <= MaxLargeResultEntries && o.TTL >= 30*time.Second && o.TTL <= MaxLargeResultTTL
	peers := (o.Self == "") == (o.Peers == nil) && (o.Self == "" || validPeerAddress(o.Self))
	return sizes && page && totals && counts && peers
}

func validPeerAddress(address string) bool {
	host, port, e := net.SplitHostPort(address)
	return e == nil && net.ParseIP(host) != nil && port != ""
}

// keep masks and stores a result, evicting expired and then oldest entries.
// Delegation ancestors may read a sub-task's result; nobody else can.
func (l *largeResults) keep(s Subject, ancestors []Subject, raw []byte, literals []string, reveal protection.Reveal, scope largeResultScope) (string, string) {
	body := maskLargeResult(raw, literals, reveal)
	ref := l.newRef()
	l.insert(ref, &largeEntry{scope: scope, subject: s, readers: append([]Subject{s}, ancestors...), body: body, size: len(body)})
	l.stored.Add(1)
	return ref, body
}

func (l *largeResults) newRef() string {
	id := make([]byte, 16)
	_, _ = rand.Read(id)
	// "." separates the parts: it is outside the base64url alphabet, "_" is not.
	return largeResultRefPrefix + base64.RawURLEncoding.EncodeToString([]byte(l.options.Self)) + "." + base64.RawURLEncoding.EncodeToString(id)
}

func (l *largeResults) insert(ref string, entry *largeEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.expire()
	key := actorKey{entry.subject.TenantID, entry.subject.ActorID}
	l.makeRoom(key, entry.size)
	entry.expires = l.now().Add(l.options.TTL)
	l.entries[ref] = entry
	l.order = append(l.order, ref)
	l.bytes += entry.size
	l.actors[key] += entry.size
}

// resize changes the bytes an entry counts against the quotas. Callers hold mu.
func (l *largeResults) resize(entry *largeEntry, size int) {
	key := actorKey{entry.subject.TenantID, entry.subject.ActorID}
	l.bytes += size - entry.size
	if l.actors[key] += size - entry.size; l.actors[key] <= 0 {
		delete(l.actors, key)
	}
	entry.size = size
}

func (l *largeResults) makeRoom(key actorKey, size int) {
	for i := 0; i < len(l.order) && (l.actors[key]+size > l.options.ActorBytes); {
		if entry := l.entries[l.order[i]]; (actorKey{entry.subject.TenantID, entry.subject.ActorID}) == key {
			l.drop(i)
			continue
		}
		i++
	}
	for len(l.order) > 0 && (l.bytes+size > l.options.TotalBytes || len(l.order) >= l.options.Entries) {
		l.drop(0)
	}
}

func (l *largeResults) expire() {
	now := l.now()
	for i := 0; i < len(l.order); {
		if now.After(l.entries[l.order[i]].expires) {
			l.drop(i)
			continue
		}
		i++
	}
}

func (l *largeResults) drop(index int) {
	ref := l.order[index]
	entry := l.entries[ref]
	l.resize(entry, 0)
	if entry.streaming {
		entry.cancel()
	}
	delete(l.entries, ref)
	l.order = append(l.order[:index], l.order[index+1:]...)
	l.evicted.Add(1)
}

// read returns a page or search matches. A reference created for another
// tenant, actor, agent, or session is indistinguishable from an expired one.
func (l *largeResults) read(s Subject, in ResultRead, authorize func(*largeEntry) bool) (ResultPage, error) {
	l.mu.Lock()
	l.expire()
	entry, ok := l.entries[in.ResultRef]
	if !ok || !entry.readableBy(s) {
		l.mu.Unlock()
		l.missing.Add(1)
		return ResultPage{}, largeResultMissing()
	}
	if authorize != nil {
		l.mu.Unlock()
		allowed := authorize(entry)
		l.mu.Lock()
		l.expire()
		if !allowed || l.entries[in.ResultRef] != entry {
			l.mu.Unlock()
			l.missing.Add(1)
			return ResultPage{}, largeResultMissing()
		}
	}
	if entry.failure != "" || entry.streaming {
		defer l.mu.Unlock()
		return l.readPartial(entry, in)
	}
	l.mu.Unlock()
	l.reads.Add(1)
	if in.Query != "" {
		return l.search(entry.body, in), nil
	}
	return l.page(entry.body, in), nil
}

func (e *largeEntry) readableBy(s Subject) bool {
	for _, reader := range e.readers {
		if reader == s {
			return true
		}
	}
	return false
}

func (l *largeResults) page(body string, in ResultRead) ResultPage {
	limit := l.options.PageBytes
	if in.Limit > 0 && in.Limit < limit {
		limit = in.Limit
	}
	start := runeStart(body, min(in.Offset, len(body)))
	end := runeStart(body, min(start+limit, len(body)))
	return ResultPage{ResultRef: in.ResultRef, TotalBytes: len(body), Offset: start, NextOffset: end, Complete: end == len(body), Content: body[start:end]}
}

func (l *largeResults) search(body string, in ResultRead) ResultPage {
	maxMatches := MaxLargeResultMatches
	if in.MaxMatches > 0 && in.MaxMatches < maxMatches {
		maxMatches = in.MaxMatches
	}
	// Match case-insensitively on the stored text itself: lower-casing a copy can
	// change rune byte lengths and misalign offsets. The query is valid UTF-8.
	query := regexp.MustCompile("(?i)" + regexp.QuoteMeta(in.Query))
	out := ResultPage{ResultRef: in.ResultRef, TotalBytes: len(body), Offset: in.Offset, NextOffset: len(body), Complete: true, Matches: []ResultMatch{}}
	position := min(in.Offset, len(body))
	for len(out.Matches) < maxMatches {
		found := query.FindStringIndex(body[position:])
		if found == nil {
			return out
		}
		at, end := position+found[0], position+found[1]
		from := runeStart(body, max(0, at-largeResultMatchContext))
		to := runeStart(body, min(len(body), end+largeResultMatchContext))
		out.Matches = append(out.Matches, ResultMatch{Offset: at, Context: body[from:to]})
		position = end
	}
	out.NextOffset, out.Complete = position, false
	return out
}

func runeStart[T string | []byte](text T, index int) int {
	for index > 0 && index < len(text) && !utf8.RuneStart(text[index]) {
		index--
	}
	return index
}

// maskLargeResult uses the same stateful protection as streamed results:
// structural JSON fields are removed before the text-pattern windows run.
func maskLargeResult(raw []byte, literals []string, reveal protection.Reveal) string {
	var out strings.Builder
	masker := newStreamMasker(literals, reveal, func(text string) bool { out.WriteString(text); return true })
	masker.feed(raw, true)
	return out.String()
}

// largeEnvelope is what the model receives instead of an oversized result.
func (l *largeResults) envelope(ref, body string) json.RawMessage {
	preview := body[:runeStart(body, min(len(body), l.options.InlineBytes/2))]
	encoded, _ := json.Marshal(map[string]any{"large_result": map[string]any{
		"result_ref": ref, "total_bytes": len(body), "preview": preview, "next_offset": len(preview),
		"expires_in_seconds": int(l.options.TTL / time.Second), "page_bytes": l.options.PageBytes,
		"how_to_continue": "Call tool_orchestrator_read_result with this result_ref and next_offset to read more, or with query to search the full result.",
	}})
	return encoded
}

func isLargeEnvelope(output json.RawMessage) bool {
	return strings.HasPrefix(string(output), largeResultEnvelopeKey)
}

// LargeResultOwner returns the replica address encoded in a reference.
func LargeResultOwner(ref string) string {
	rest, ok := strings.CutPrefix(ref, largeResultRefPrefix)
	parts := strings.Split(rest, ".")
	if !ok || len(parts) != 2 {
		return ""
	}
	owner, e := base64.RawURLEncoding.DecodeString(parts[0])
	if e != nil {
		return ""
	}
	return string(owner)
}

// largeResultMissing is the single answer for unknown, expired, and foreign
// references, so they cannot be told apart.
func largeResultMissing() error { return fail("not_found", largeResultNotFound) }
