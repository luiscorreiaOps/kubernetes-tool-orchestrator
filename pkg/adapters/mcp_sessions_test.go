package adapters

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// poolServer is a minimal Streamable HTTP MCP server that records how each
// session is used.
type poolServer struct {
	mu          sync.Mutex
	sessions    map[string]string // session -> identity
	initialize  int
	calls       int
	deleted     []string
	noSession   bool
	callStatus  int  // non-zero answers tools/call with this HTTP status
	toolError   bool // answers tools/call with isError
	initVersion string
	notifyFails bool
}

func (p *poolServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	identity := r.Header.Get("X-Actor-ID") + "/" + r.Header.Get("X-Session-ID") + "/" + r.Header.Get("Authorization")
	session := r.Header.Get(mcpSessionHeader)
	if r.Method == http.MethodDelete {
		p.deleted = append(p.deleted, session)
		delete(p.sessions, session)
		return
	}
	var in struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	w.Header().Set(contentTypeHeader, "application/json")
	if in.Method == "initialize" {
		p.initialize++
		if !p.noSession {
			id := fmt.Sprintf("s%d", p.initialize)
			p.sessions[id] = identity
			w.Header().Set(mcpSessionHeader, id)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": in.ID, "result": map[string]string{"protocolVersion": cmpString(p.initVersion, orchestrator.MCPProtocolVersion)}})
		return
	}
	if !p.noSession && p.sessions[session] != identity {
		http.Error(w, "unknown session", http.StatusNotFound)
		return
	}
	if in.Method == "notifications/initialized" {
		if p.notifyFails {
			http.Error(w, "no", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		return
	}
	p.calls++
	if p.callStatus != 0 {
		http.Error(w, "failed", p.callStatus)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": in.ID, "result": map[string]any{"isError": p.toolError, "content": []any{map[string]string{"type": "text", "text": "ok"}}}})
}

func cmpString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func poolFixture(t *testing.T, pool SessionPool) (*ProxyExecutor, *poolServer) {
	t.Helper()
	server := &poolServer{sessions: map[string]string{}}
	h := httptest.NewServer(server)
	t.Cleanup(h.Close)
	x, err := NewProxyExecutor(map[string]Target{"m": {Kind: targetKindMCP, URL: h.URL, SessionPool: &pool}})
	if err != nil {
		t.Fatal(err)
	}
	return x, server
}

var poolDefinition = orchestrator.Definition{Target: "m", RemoteName: "echo"}

func poolCall(t *testing.T, x *ProxyExecutor, s orchestrator.Subject, credential string) error {
	t.Helper()
	_, err := x.Execute(t.Context(), s, poolDefinition, json.RawMessage(`{}`), credential)
	return err
}

func TestMCPSessionPoolReusesOnlyWithinTheSameContextAndCredential(t *testing.T) {
	x, server := poolFixture(t, SessionPool{MaxSessions: 8, IdleSeconds: 60, MaxAgeSeconds: 600})
	a := orchestrator.Subject{TenantID: "t", ActorID: "alice", AgentID: "g", SessionID: "chat-1"}
	for range 3 {
		if err := poolCall(t, x, a, "cred-1"); err != nil {
			t.Fatal(err)
		}
	}
	if server.initialize != 1 || server.calls != 3 {
		t.Fatal("pooled session not reused", server.initialize, server.calls)
	}
	other := a
	other.SessionID = "chat-2"
	_ = poolCall(t, x, other, "cred-1")
	_ = poolCall(t, x, a, "cred-rotated")
	bob := a
	bob.ActorID = "bob"
	_ = poolCall(t, x, bob, "cred-1")
	if server.initialize != 4 {
		t.Fatal("session shared across chat, credential or actor", server.initialize)
	}
	var metrics bytes.Buffer
	x.WriteMetrics(&metrics)
	for _, want := range []string{`{target="m",event="opened"} 4`, `{target="m",event="reused"} 2`, `tool_orchestrator_mcp_sessions_idle{target="m"} 4`} {
		if !strings.Contains(metrics.String(), want) {
			t.Fatal(want, metrics.String())
		}
	}
}

func TestMCPSessionPoolReopensOnlyWhenTheServerForgotTheSession(t *testing.T) {
	x, server := poolFixture(t, SessionPool{MaxSessions: 8, IdleSeconds: 60, MaxAgeSeconds: 600})
	s := orchestrator.Subject{TenantID: "t", ActorID: "a", AgentID: "g", SessionID: "c"}
	_ = poolCall(t, x, s, "k")
	server.sessions = map[string]string{} // server restarted
	if err := poolCall(t, x, s, "k"); err != nil {
		t.Fatal(err)
	}
	if server.initialize != 2 || server.calls != 2 {
		t.Fatal("404 not recovered once", server.initialize, server.calls)
	}
	// Any other failure is returned, never sent again, and the session closed.
	server.callStatus = http.StatusBadGateway
	if poolCall(t, x, s, "k") == nil || server.calls != 3 || len(server.deleted) != 1 || x.sessions["m"].size() != 0 {
		t.Fatal("uncertain failure retried or session kept", server.calls, server.deleted)
	}
	// A tool error is a complete answer: the session stays usable.
	server.callStatus, server.toolError = 0, true
	if poolCall(t, x, s, "k") == nil || x.sessions["m"].size() != 1 {
		t.Fatal("tool error discarded a healthy session")
	}
}

func TestMCPSessionPoolExpiresAndEvicts(t *testing.T) {
	x, server := poolFixture(t, SessionPool{MaxSessions: 1, IdleSeconds: 10, MaxAgeSeconds: 20})
	pool := x.sessions["m"]
	now := time.Unix(1000, 0)
	pool.now = func() time.Time { return now }
	a := orchestrator.Subject{TenantID: "t", ActorID: "a", AgentID: "g", SessionID: "c"}
	_ = poolCall(t, x, a, "k")
	now = now.Add(11 * time.Second)
	_ = poolCall(t, x, a, "k") // idle expired: closed with its credential, reopened
	if server.initialize != 2 || len(server.deleted) != 1 || server.deleted[0] != "s1" {
		t.Fatal("expired session not closed", server.deleted)
	}
	b := a
	b.ActorID = "b"
	_ = poolCall(t, x, b, "k") // pool full: least recently used dropped
	if pool.size() != 1 || pool.dropped.Load() != 1 {
		t.Fatal("pool bound not enforced", pool.size())
	}
	now = now.Add(time.Hour)
	c := a
	c.ActorID = "c"
	_ = poolCall(t, x, c, "k") // full of expired entries: they are dropped first
	if pool.expired.Load() != 2 || pool.size() != 1 {
		t.Fatal("expired entries kept", pool.expired.Load())
	}
	if pool.put(sessionKey("m", c, "k"), pooledSession{id: "dup", created: now}) {
		t.Fatal("two idle sessions stored for one key")
	}
}

func TestMCPSessionPoolWithoutSessionIDsAndFailedInitialization(t *testing.T) {
	x, server := poolFixture(t, SessionPool{MaxSessions: 4, IdleSeconds: 60, MaxAgeSeconds: 60})
	s := orchestrator.Subject{TenantID: "t", ActorID: "a", AgentID: "g", SessionID: "c"}
	server.noSession = true
	if err := poolCall(t, x, s, "k"); err != nil || x.sessions["m"].size() != 0 {
		t.Fatal("server without sessions", err)
	}
	server.noSession, server.initVersion = false, "1999-01-01"
	if poolCall(t, x, s, "k") == nil || len(server.deleted) != 1 {
		t.Fatal("unsupported initialization accepted or session left open", server.deleted)
	}
	server.initVersion, server.notifyFails = "", true
	if poolCall(t, x, s, "k") == nil || len(server.deleted) != 2 {
		t.Fatal("failed initialized notification left the session open", server.deleted)
	}
	server.callStatus = 0
	x.targets["m"] = Target{Kind: targetKindMCP, URL: "http://127.0.0.1:1"}
	if poolCall(t, x, s, "k") == nil {
		t.Fatal("unreachable server")
	}
}

func TestMCPSessionPoolConfiguration(t *testing.T) {
	for name, pool := range map[string]SessionPool{
		"empty":        {},
		"too many":     {MaxSessions: maxPooledSessions + 1, IdleSeconds: 1, MaxAgeSeconds: 1},
		"age < idle":   {MaxSessions: 1, IdleSeconds: 10, MaxAgeSeconds: 5},
		"age too long": {MaxSessions: 1, IdleSeconds: 1, MaxAgeSeconds: maxSessionAge + 1},
	} {
		if _, err := NewProxyExecutor(map[string]Target{"m": {Kind: targetKindMCP, URL: "https://m.example", SessionPool: &pool}}); err == nil {
			t.Fatal(name)
		}
	}
	pool := SessionPool{MaxSessions: 1, IdleSeconds: 1, MaxAgeSeconds: 1}
	if _, err := NewProxyExecutor(map[string]Target{"h": {Kind: targetKindHTTP, URL: "https://h.example", SessionPool: &pool}}); err == nil {
		t.Fatal("session pool on an http target")
	}
	x, _ := NewProxyExecutor(map[string]Target{"h": {Kind: targetKindHTTP, URL: "https://h.example"}})
	var metrics bytes.Buffer
	x.WriteMetrics(&metrics)
	if metrics.Len() != 0 {
		t.Fatal("metrics without pools")
	}
	if sessionKey("m", orchestrator.Subject{ActorID: "ab"}, "c") == sessionKey("m", orchestrator.Subject{ActorID: "a"}, "bc") {
		t.Fatal("ambiguous session key")
	}
}
