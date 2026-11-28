package adapters

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// This server is a test fixture, never a release or session image.
type fixtureSession struct {
	identity string
	expires  time.Time
}
type fixtureWorker struct {
	ids, requests, mismatches atomic.Uint64
	mu                        sync.Mutex
	sessions                  map[string]fixtureSession
	delay                     time.Duration
}
type fixtureCall struct {
	ID        json.RawMessage `json:"id"`
	Method    string          `json:"method"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
	Params    struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	} `json:"params"`
}

func (w *fixtureWorker) prune() {
	for id, session := range w.sessions {
		if time.Now().After(session.expires) {
			delete(w.sessions, id)
		}
	}
}
func (w *fixtureWorker) identity(r *http.Request) (string, bool) {
	expected := ""
	switch r.Header.Get("X-Tenant-ID") {
	case "tenant-a":
		expected = os.Getenv("WORKER_SECRET_A")
	case "tenant-b":
		expected = os.Getenv("WORKER_SECRET_B")
	}
	if expected == "" || r.Header.Get("Authorization") != "Bearer "+expected {
		w.mismatches.Add(1)
		return "", false
	}
	return r.Header.Get("X-Tenant-ID") + "/" + r.Header.Get("X-Actor-ID") + "/" + r.Header.Get("X-Agent-ID") + "/" + r.Header.Get("X-Session-ID"), true
}
func (w *fixtureWorker) ServeHTTP(out http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		out.WriteHeader(200)
		return
	}
	if r.URL.Path == "/stats" {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.prune()
		_ = json.NewEncoder(out).Encode(map[string]any{"sessions": len(w.sessions), "requests": w.requests.Load(), "identity_mismatches": w.mismatches.Load()})
		return
	}
	identity, ok := w.identity(r)
	if !ok {
		http.Error(out, "denied", http.StatusForbidden)
		return
	}
	if r.Method == http.MethodDelete {
		w.mu.Lock()
		delete(w.sessions, r.Header.Get("Mcp-Session-Id"))
		w.mu.Unlock()
		out.WriteHeader(200)
		return
	}
	var in fixtureCall
	if json.NewDecoder(http.MaxBytesReader(out, r.Body, 65536)).Decode(&in) != nil {
		http.Error(out, "bad JSON", 400)
		return
	}
	out.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/mcp" && !w.mcp(out, r, identity, &in) {
		return
	}
	if in.Name != "echo" && in.Name != "report" {
		http.Error(out, "tool denied", http.StatusForbidden)
		return
	}
	time.Sleep(w.delay)
	w.requests.Add(1)
	result := map[string]any{"tenant_id": r.Header.Get("X-Tenant-ID"), "actor_id": r.Header.Get("X-Actor-ID"), "agent_id": r.Header.Get("X-Agent-ID"), "session_id": r.Header.Get("X-Session-ID"), "arguments": in.Arguments}
	if in.Name == "report" {
		result["rows"] = fixtureReportRows()
	}
	if r.URL.Path == "/mcp" {
		b, _ := json.Marshal(result)
		_ = json.NewEncoder(out).Encode(map[string]any{"jsonrpc": "2.0", "id": in.ID, "result": map[string]any{"content": []any{map[string]string{"type": "text", "text": string(b)}}}})
		return
	}
	_ = json.NewEncoder(out).Encode(result)
}
func (w *fixtureWorker) mcp(out http.ResponseWriter, r *http.Request, identity string, in *fixtureCall) bool {
	if in.Method == "initialize" {
		w.initialize(out, identity, in.ID)
		return false
	}
	w.mu.Lock()
	session, ok := w.sessions[r.Header.Get("Mcp-Session-Id")]
	w.mu.Unlock()
	if !ok || session.identity != identity || time.Now().After(session.expires) {
		w.mismatches.Add(1)
		http.Error(out, "session denied", http.StatusForbidden)
		return false
	}
	if in.Method == "notifications/initialized" {
		out.WriteHeader(202)
		return false
	}
	in.Name = in.Params.Name
	in.Arguments = in.Params.Arguments
	return true
}
func (w *fixtureWorker) initialize(out http.ResponseWriter, identity string, callID json.RawMessage) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.prune()
	if len(w.sessions) >= 128 {
		http.Error(out, "session capacity reached", http.StatusTooManyRequests)
		return
	}
	id := fmt.Sprintf("test-session-%d", w.ids.Add(1))
	w.sessions[id] = fixtureSession{identity, time.Now().Add(5 * time.Second)}
	out.Header().Set("Mcp-Session-Id", id)
	_ = json.NewEncoder(out).Encode(map[string]any{"jsonrpc": "2.0", "id": callID, "result": map[string]string{"protocolVersion": "2025-11-25"}})
}
func TestWorkerFixture(t *testing.T) {
	if os.Getenv("TOOL_ORCHESTRATOR_WORKER_FIXTURE") != "1" {
		t.Skip("fixture server disabled")
	}
	delay := 0
	if configured := os.Getenv("TOOL_ORCHESTRATOR_FIXTURE_DELAY_MS"); configured != "" {
		var e error
		delay, e = strconv.Atoi(configured)
		if e != nil || delay < 0 || delay > 100 {
			t.Fatal("invalid fixture delay")
		}
	}
	worker := &fixtureWorker{sessions: map[string]fixtureSession{}, delay: time.Duration(delay) * time.Millisecond}
	server := &http.Server{Addr: ":8080", Handler: worker, ReadHeaderTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, IdleTimeout: 10 * time.Second, MaxHeaderBytes: 16384}
	t.Fatal(server.ListenAndServe())
}
func TestWorkerHealth(t *testing.T) {
	if os.Getenv("TOOL_ORCHESTRATOR_WORKER_FIXTURE") != "1" {
		t.Skip("fixture health disabled")
	}
	client := &http.Client{Timeout: time.Second}
	r, e := client.Get("http://127.0.0.1:8080/healthz")
	if e != nil {
		t.Fatal(e)
	}
	_ = r.Body.Close()
	if r.StatusCode != 200 {
		t.Fatal(r.StatusCode)
	}
}

// fixtureReportRows is a large result (about 300 KiB) with personal data, used
// to exercise paged large results and masking against a live cluster.
func fixtureReportRows() []map[string]any {
	rows := make([]map[string]any, 3000)
	for i := range rows {
		note := "sale"
		if i%97 == 0 {
			note = "refund"
		}
		rows[i] = map[string]any{"id": i, "customer": fmt.Sprintf("customer-%d", i), "email": fmt.Sprintf("user%d@example.test", i), "note": note}
	}
	return rows
}
