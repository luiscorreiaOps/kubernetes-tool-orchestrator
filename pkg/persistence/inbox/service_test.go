package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var owner = orchestrator.Subject{TenantID: "tenant", ActorID: "actor", AgentID: "agent", SessionID: "chat"}
var invocation = orchestrator.Call{ToolID: "echo", Version: "1", Arguments: json.RawMessage(`{"message":"hello"}`)}

type memoryJournal struct {
	mu                           sync.Mutex
	items                        map[string][]byte
	puts, failAt                 int
	loadErr, deleteErr, closeErr bool
	extra                        []Item
}

func (m *memoryJournal) Load(context.Context) ([]Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.loadErr {
		return nil, errors.New("fixture read failure")
	}
	items := append([]Item{}, m.extra...)
	for id, body := range m.items {
		items = append(items, Item{id, append([]byte(nil), body...)})
	}
	return items, nil
}
func (m *memoryJournal) Put(_ context.Context, id string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.puts++
	if m.puts == m.failAt {
		return errors.New("fixture commit failure")
	}
	m.items[id] = append([]byte(nil), body...)
	return nil
}
func (m *memoryJournal) Delete(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deleteErr {
		return errors.New("fixture delete failure")
	}
	delete(m.items, id)
	return nil
}
func (m *memoryJournal) Close() error {
	if m.closeErr {
		return errors.New("fixture close failure")
	}
	return nil
}

type testRegistry struct{ denied atomic.Bool }

func (r *testRegistry) Bindings(context.Context, orchestrator.Subject) (orchestrator.AgentBindings, error) {
	if r.denied.Load() {
		return orchestrator.AgentBindings{}, errors.New("revoked")
	}
	return orchestrator.AgentBindings{Revision: "1", Tools: []orchestrator.Binding{{ToolID: "echo", RemoteName: "echo"}}}, nil
}
func (*testRegistry) Metadata(context.Context, orchestrator.Subject, []string) ([]orchestrator.Entry, error) {
	return nil, nil
}
func (*testRegistry) Definition(context.Context, orchestrator.Subject, string) (orchestrator.Definition, error) {
	return orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo", Name: "echo", Description: "Fixture", Version: "1"}, Schema: json.RawMessage(`{"type":"object","properties":{"message":{"type":"string"}},"required":["message"],"additionalProperties":false}`), Target: "fixture", RemoteName: "echo", Effect: "read"}, nil
}

type testExecutor func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error)

func (f testExecutor) Execute(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, a json.RawMessage, k string) (json.RawMessage, error) {
	return f(ctx, s, d, a, k)
}
func coreFixture(t *testing.T, run testExecutor) (*orchestrator.Core, *testRegistry) {
	t.Helper()
	r := &testRegistry{}
	if run == nil {
		run = func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error) {
			return json.RawMessage(`{"ok":true}`), nil
		}
	}
	c, e := orchestrator.New(orchestrator.Options{Registry: r, Executor: run, Concurrency: 2, QueueSize: 2, Timeout: time.Second})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(c.Close)
	return c, r
}
func serviceFixture(t *testing.T, run testExecutor) (*Service, *memoryJournal, *testRegistry) {
	t.Helper()
	core, r := coreFixture(t, run)
	journal := &memoryJournal{items: map[string][]byte{}}
	s, e := New(core, journal, Config{Capacity: 256, RetentionSeconds: 60})
	if e != nil {
		t.Fatal(e)
	}
	return s, journal, r
}
func runtimeKey(suffix string) string {
	return strconv.FormatInt(time.Now().Unix(), 10) + "." + strings.Repeat(suffix, 22)
}
func request(t *testing.T, s *Service, subject orchestrator.Subject, method, path, key, body string) (int, Receipt) {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Idempotency-Key", key)
	w := httptest.NewRecorder()
	if !s.Handle(w, r, subject) {
		return 0, Receipt{}
	}
	var receipt Receipt
	if json.Unmarshal(w.Body.Bytes(), &receipt) != nil {
		t.Fatal("bad receipt JSON")
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("receipt cacheable")
	}
	return w.Code, receipt
}
func submit(t *testing.T, s *Service, key string) (int, Receipt) {
	t.Helper()
	body, _ := json.Marshal(invocation)
	return request(t, s, owner, "POST", "/v1/invocations", key, string(body))
}

func TestIdempotencyOwnershipAndRevocation(t *testing.T) {
	var calls atomic.Int32
	s, journal, registry := serviceFixture(t, func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error) {
		calls.Add(1)
		return json.RawMessage(`{"ok":true}`), nil
	})
	key := runtimeKey("a")
	status, receipt := submit(t, s, key)
	if status != 200 || receipt.State != "completed" || receipt.InvocationID == "" || calls.Load() != 1 {
		t.Fatal(status, receipt, calls.Load())
	}
	status, again := submit(t, s, key)
	if status != 200 || again.ID != receipt.ID || calls.Load() != 1 {
		t.Fatal("duplicate dispatch")
	}
	altered := `{"tool_id":"echo","version":"1","arguments":{"message":"different"}}`
	if status, _ = request(t, s, owner, "POST", "/v1/invocations", key, altered); status != 409 {
		t.Fatal("idempotency conflict accepted", status)
	}
	other := owner
	other.ActorID = "other"
	if status, _ = request(t, s, other, "GET", "/v1/invocations/"+receipt.ID, "", ""); status != 404 {
		t.Fatal("cross-owner receipt leak")
	}
	if status, _ = request(t, s, owner, "GET", "/v1/invocations/"+receipt.ID, "", ""); status != 200 {
		t.Fatal(status)
	}
	registry.denied.Store(true)
	if status, _ = request(t, s, owner, "GET", "/v1/invocations/"+receipt.ID, "", ""); status != 403 {
		t.Fatal("revoked result still visible", status)
	}
	if status, _ = submit(t, s, runtimeKey("b")); status != 403 {
		t.Fatal("revoked submit accepted")
	}
	registry.denied.Store(false)
	items, _ := journal.Load(t.Context())
	if len(items) != 1 || strings.Contains(string(items[0].Body), "Bearer") {
		t.Fatal("credential persisted")
	}
}

func TestConcurrentDuplicateAndIndeterminateEffect(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	s, _, _ := serviceFixture(t, func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error) {
		calls.Add(1)
		close(started)
		<-release
		return nil, errors.New("connection lost after possible side effect")
	})
	key := runtimeKey("c")
	done := make(chan Receipt)
	go func() { _, r := submit(t, s, key); done <- r }()
	<-started
	code, r := submit(t, s, key)
	if code != 202 || r.State != "running" || calls.Load() != 1 {
		t.Fatal("duplicate ran while in flight", code, r)
	}
	close(release)
	first := <-done
	if first.State != "indeterminate" {
		t.Fatal(first)
	}
	code, r = request(t, s, owner, "POST", "/v1/invocations/"+first.ID+"/resume", "", "{}")
	if code != 409 || r.State != "indeterminate" || calls.Load() != 1 {
		t.Fatal("uncertain effect replayed", code, r)
	}
}

func TestCommitFailuresNeverDispatchEarly(t *testing.T) {
	for _, failAt := range []int{1, 2, 3, 4} {
		t.Run(fmt.Sprint(failAt), func(t *testing.T) {
			var calls atomic.Int32
			s, journal, _ := serviceFixture(t, func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error) {
				calls.Add(1)
				return json.RawMessage(`{"ok":true}`), nil
			})
			journal.failAt = failAt
			status, receipt := submit(t, s, runtimeKey("d"))
			if failAt < 4 && calls.Load() != 0 {
				t.Fatal("dispatch preceded durable commit")
			}
			checkCommitFailureStatus(t, failAt, status, receipt)
			if failAt == 4 {
				requireRecoveredIndeterminate(t, s, journal)
			}
		})
	}
}

// checkCommitFailureStatus: a failed dispatch checkpoint (third commit) leaves
// the receipt pending; every other failed commit is unavailable.
func checkCommitFailureStatus(t *testing.T, failAt, status int, receipt Receipt) {
	t.Helper()
	if failAt != 3 {
		if status != 503 {
			t.Fatal(status)
		}
		return
	}
	if status != 202 || receipt.State != "pending" {
		t.Fatal(status, receipt)
	}
}

func requireRecoveredIndeterminate(t *testing.T, s *Service, journal *memoryJournal) {
	t.Helper()
	restarted, e := New(s.core, journal, s.config)
	if e != nil {
		t.Fatal(e)
	}
	for _, record := range restarted.records {
		if record.State != "indeterminate" {
			t.Fatal("running effect replayable after crash")
		}
	}
}

func TestRecoveryAndExpiryAreBounded(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	id, expires, _ := s.key(owner, runtimeKey("e"))
	for state, expected := range map[string]string{"leased": "pending", "running": "indeterminate", "completed": "completed"} {
		r := Record{ID: id, Subject: owner, Call: invocation, Hash: callHash(invocation), State: state, Expires: expires}
		body, _ := json.Marshal(r)
		journal.items = map[string][]byte{id: body}
		recovered, e := New(s.core, journal, s.config)
		if e != nil {
			t.Fatal(e)
		}
		if recovered.records[id].State != expected {
			t.Fatal(state, recovered.records[id].State)
		}
	}
	journal.items = map[string][]byte{}
	s.records = map[string]Record{}
	code, r := submit(t, s, runtimeKey("f"))
	if code != 200 {
		t.Fatal(code)
	}
	now := r.Expires.Add(time.Second)
	s.clock = func() time.Time { return now }
	expireLocked(t, s)
	expired := s.records[r.ID]
	if expired.State != "expired" || len(expired.Call.Arguments) != 0 || len(expired.Result) != 0 {
		t.Fatal("expired payload retained")
	}
	code, r = request(t, s, owner, "POST", "/v1/invocations/"+r.ID+"/resume", "", "")
	if code != 410 {
		t.Fatal("expired call resumed", code)
	}
	now = now.Add(time.Minute)
	expireLocked(t, s)
	if len(s.records) != 0 {
		t.Fatal("expired record never removed")
	}
}

func expireLocked(t *testing.T, s *Service) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.expire(t.Context()); e != nil {
		t.Fatal(e)
	}
}

func TestAdmissionLimitsAndHTTPRejections(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	requireMalformedRequestsRejected(t, s)
	s.config.Capacity = 1
	requireCapacityAndClosedInbox(t, s, journal)
}

func requireMalformedRequestsRejected(t *testing.T, s *Service) {
	t.Helper()
	for _, key := range []string{"bad", strings.Repeat("1", 13) + "." + strings.Repeat("a", 22), "nope." + strings.Repeat("a", 22), "0." + strings.Repeat("a", 22), strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10) + "." + strings.Repeat("a", 22)} {
		if code, _ := submit(t, s, key); code != 400 {
			t.Fatal("bad key accepted", key, code)
		}
	}
	for _, body := range []string{`{}`, `{"tool_id":"echo","tool_id":"echo"}`, `{"unknown":true}`, strings.Repeat("x", 81<<10), `{"tool_id":"echo","version":"1","arguments":null}`} {
		if code, _ := request(t, s, owner, "POST", "/v1/invocations", runtimeKey("g"), body); code != 400 && code != 403 {
			t.Fatal(code)
		}
	}
	for _, test := range []struct {
		method, path, body string
		want               int
	}{{"GET", "/v1/execute", "", 404}, {"GET", "/v1/search", "", 0}, {"GET", "/v1/invocations?query=forbidden", "", 400}, {"GET", "/v1/invocations/not-valid", "", 400}, {"DELETE", "/v1/invocations/" + strings.Repeat("a", 64), "", 400}, {"GET", "/v1/invocations/" + strings.Repeat("a", 64), "", 404}, {"GET", "/v1/invocations/" + strings.Repeat("a", 64) + "/resume", "", 400}, {"POST", "/v1/invocations/" + strings.Repeat("a", 64) + "/resume", `{"owner":"other"}`, 400}, {"POST", "/v1/invocations/" + strings.Repeat("a", 64) + "/resume", strings.Repeat("x", 257), 400}} {
		if code, _ := request(t, s, owner, test.method, test.path, "", test.body); code != test.want {
			t.Fatal(test.path, code)
		}
	}
	if code, _ := request(t, s, orchestrator.Subject{}, "GET", "/v1/invocations", "", ""); code != 400 {
		t.Fatal(code)
	}
}

func requireCapacityAndClosedInbox(t *testing.T, s *Service, journal *memoryJournal) {
	t.Helper()
	if code, _ := submit(t, s, runtimeKey("h")); code != 200 {
		t.Fatal(code)
	}
	if code, _ := submit(t, s, runtimeKey("i")); code != 429 {
		t.Fatal("capacity not enforced", code)
	}
	journal.deleteErr = true
	now := time.Now().Add(2 * time.Minute)
	s.clock = func() time.Time { return now }
	if _, code := s.lookup(t.Context(), owner, strings.Repeat("a", 64)); code != 503 {
		t.Fatal("expiry IO failure hidden")
	}
	journal.deleteErr = false
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	if _, code := s.lookup(t.Context(), owner, strings.Repeat("a", 64)); code != 503 {
		t.Fatal("closed inbox still readable")
	}
}

func TestRecoveryRejectsInvalidJournalAndConfiguration(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	for _, config := range []Config{{}, {Capacity: MaxRecords + 1, RetentionSeconds: 60}, {Capacity: 1, RetentionSeconds: 3601}} {
		if _, e := New(s.core, journal, config); e == nil {
			t.Fatal("bad config")
		}
	}
	if _, e := New(nil, journal, s.config); e == nil {
		t.Fatal("missing core")
	}
	if _, e := New(s.core, nil, s.config); e == nil {
		t.Fatal("missing journal")
	}
	journal.loadErr = true
	if _, e := New(s.core, journal, s.config); e == nil {
		t.Fatal("failed recovery accepted")
	}
	journal.loadErr = false
	id, expires, _ := s.key(owner, runtimeKey("j"))
	r := Record{ID: id, Subject: owner, Call: invocation, Hash: callHash(invocation), State: "pending", Expires: expires}
	for _, mutate := range []func(*Record){func(r *Record) { r.State = "unknown" }, func(r *Record) { r.Hash = "bad" }, func(r *Record) { r.Subject = orchestrator.Subject{} }, func(r *Record) { r.Expires = time.Now().Add(2 * time.Hour) }} {
		bad := r
		mutate(&bad)
		body, _ := json.Marshal(bad)
		journal.items = map[string][]byte{id: body}
		if _, e := New(s.core, journal, s.config); e == nil {
			t.Fatal("invalid record recovered")
		}
	}
	journal.items = map[string][]byte{id: []byte(`{"unknown":true}`)}
	if _, e := New(s.core, journal, s.config); e == nil {
		t.Fatal("malformed record recovered")
	}
	body, _ := json.Marshal(r)
	journal.items = map[string][]byte{id: body}
	journal.extra = []Item{{id, body}}
	if _, e := New(s.core, journal, s.config); e == nil {
		t.Fatal("duplicate receipt recovered")
	}
	journal.extra = nil
	s.config.Capacity = 1
	journal.items[strings.Repeat("b", 64)] = body
	if _, e := New(s.core, journal, s.config); e == nil {
		t.Fatal("oversized recovered inbox")
	}
	journal.items = map[string][]byte{}
	r.State = "leased"
	body, _ = json.Marshal(r)
	journal.items[id] = body
	journal.failAt = journal.puts + 1
	if _, e := New(s.core, journal, s.config); e == nil {
		t.Fatal("recovery transition not committed")
	}
}

func TestMaintenanceAndPayloadFailures(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	time.Sleep(1100 * time.Millisecond)
	cancel()
	<-done
	if _, ok := canonicalCall(orchestrator.Call{ToolID: "echo", Version: "1", Arguments: []byte(`{`)}); ok {
		t.Fatal("bad arguments")
	}
	if validRecord(Record{}) {
		t.Fatal("invalid record")
	}
	if decodeRecord([]byte(`{`), new(any)) {
		t.Fatal("malformed JSON")
	}
	oversized := Record{ID: strings.Repeat("a", 64), Call: orchestrator.Call{Arguments: []byte(`"` + strings.Repeat("a", MaxRecordBytes) + `"`)}}
	if e := s.save(t.Context(), oversized); e == nil {
		t.Fatal("oversized saved record")
	}
	r := Record{ID: strings.Repeat("a", 64), Subject: owner, Call: invocation, Hash: callHash(invocation), State: "pending", Expires: time.Now().Add(-time.Second)}
	s.records[r.ID] = r
	journal.failAt = journal.puts + 1
	s.mu.Lock()
	e := s.expire(t.Context())
	s.mu.Unlock()
	if e == nil {
		t.Fatal("expiry write failure hidden")
	}
}

func TestAuthenticatedHTTPProofIsNeverJournaled(t *testing.T) {
	const proof = "Bearer original-runtime-proof-0123456789"
	s, journal, _ := serviceFixture(t, func(ctx context.Context, _ orchestrator.Subject, _ orchestrator.Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
		if orchestrator.RuntimeAuthorization(ctx) != proof {
			t.Fatal("fresh proof not retained in request context")
		}
		return json.RawMessage(`{"ok":true}`), nil
	})
	server := &orchestrator.Server{Core: s.core, Auth: orchestrator.AuthenticatorFunc(func(_ context.Context, r *http.Request) (orchestrator.Subject, error) {
		if r.Header.Get("Authorization") != proof {
			return orchestrator.Subject{}, errors.New("unauthorized")
		}
		return owner, nil
	}), InvocationHandler: s.Handle}
	body, _ := json.Marshal(invocation)
	for _, valid := range []bool{false, true} {
		r := httptest.NewRequest("POST", "/v1/invocations", strings.NewReader(string(body)))
		r.Header.Set("Idempotency-Key", runtimeKey("z"))
		if valid {
			r.Header.Set("Authorization", proof)
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		if (valid && w.Code != 200) || (!valid && w.Code != 401) {
			t.Fatal("authentication boundary failed", w.Code)
		}
	}
	items, _ := journal.Load(t.Context())
	for _, item := range items {
		if strings.Contains(string(item.Body), proof) {
			t.Fatal("runtime bearer persisted")
		}
	}
}

// A durable invocation never journals a get_vault handle: the call is refused.
func TestCanonicalCallRefusesSecretHandles(t *testing.T) {
	call := orchestrator.Call{ToolID: "echo", Version: "1", Arguments: []byte(`{}`), SecretHandles: []string{"kvh_handle"}}
	if _, ok := canonicalCall(call); ok {
		t.Fatal("journaled a secret handle")
	}
	call.SecretHandles = nil
	if _, ok := canonicalCall(call); !ok {
		t.Fatal("refused a plain call")
	}
}
