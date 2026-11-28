package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestAdapterCollectionBounds(t *testing.T) {
	if _, e := NewEnvironmentAuth(make([]Identity, orchestrator.MaxIdentities+1)); e == nil {
		t.Fatal("identity envelope ignored")
	}
	targets := map[string]Target{}
	for i := 0; i < orchestrator.MaxTargets+1; i++ {
		targets[fmt.Sprint(i)] = Target{Kind: "http", URL: "http://example.test"}
	}
	if _, e := NewProxyExecutor(targets); e == nil {
		t.Fatal("target envelope ignored")
	}
	for _, actors := range [][]string{{""}, nil} {
		s := testSnapshot()
		s.Agents[0].Actors = actors
		if _, e := NewMemoryRegistry(s); e == nil {
			t.Fatal("invalid actors accepted")
		}
	}
}

func TestRegistryMemoryCeiling(t *testing.T) {
	s := Snapshot{}
	for i := 0; i < orchestrator.MaxAgents; i++ {
		actors := make([]string, orchestrator.MaxActorsPerAgent)
		for j := range actors {
			actors[j] = strings.Repeat("x", orchestrator.MaxIdentifierBytes)
		}
		s.Agents = append(s.Agents, Agent{TenantID: fmt.Sprint("tenant-", i/128), ID: fmt.Sprint("agent-", i), Revision: "1", Actors: actors})
	}
	if _, e := NewMemoryRegistry(s); e == nil || !strings.Contains(e.Error(), "memory envelope") {
		t.Fatal("registry memory ceiling ignored", e)
	}
}

func TestDelegatedToolCallPreservesContract(t *testing.T) {
	for _, response := range []struct {
		status int
		body   string
		valid  bool
	}{
		{200, `{"result":{"ok":true}}`, true}, {403, `{}`, false}, {200, `{`, false}, {200, `{}`, false},
	} {
		t.Run(fmt.Sprint(response.status, response.body), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assertDelegatedRequest(t, r)
				w.WriteHeader(response.status)
				_, _ = w.Write([]byte(response.body))
			}))
			defer server.Close()
			x, e := NewProxyExecutor(map[string]Target{"delegate": {Kind: "toolorchestrator", URL: server.URL}})
			if e != nil {
				t.Fatal(e)
			}
			out, e := x.Execute(t.Context(), testSubject, orchestrator.Definition{Entry: orchestrator.Entry{Version: "1"}, Target: "delegate", RemoteName: "remote-id"}, json.RawMessage(`{}`), "context-bound-token")
			if (e == nil) != response.valid {
				t.Fatal(string(out), e)
			}
		})
	}
}

func assertDelegatedRequest(t *testing.T, r *http.Request) {
	t.Helper()
	var in orchestrator.Call
	if json.NewDecoder(r.Body).Decode(&in) != nil || in.ToolID != "remote-id" || in.Version != "1" {
		t.Error("call correlation changed")
	}
	if r.Header.Get("X-Tenant-ID") != testSubject.TenantID || r.Header.Get("X-Session-ID") != testSubject.SessionID {
		t.Error("execution context changed")
	}
	if r.Header.Get("X-Product-Agent-ID") != testSubject.AgentID || r.Header.Get("X-Chat-Session-ID") != testSubject.SessionID {
		t.Error("delegated agent/chat selection changed")
	}

}

func TestForwardedRuntimeAuthorizationTarget(t *testing.T) {
	if _, e := NewProxyExecutor(map[string]Target{"bad": {Kind: "http", URL: "http://worker", ForwardRuntimeAuthorization: true}}); e == nil {
		t.Fatal("public target accepted runtime authorization forwarding")
	}
	var seen string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"result":{"ok":true}}`))
	}))
	defer server.Close()
	x, e := NewProxyExecutor(map[string]Target{"cli": {Kind: "toolorchestrator", URL: server.URL, ForwardRuntimeAuthorization: true}})
	if e != nil {
		t.Fatal(e)
	}
	d := orchestrator.Definition{Entry: orchestrator.Entry{Version: "1"}, Target: "cli", RemoteName: "remote-id"}
	if _, e = x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), ""); e == nil {
		t.Fatal("forwarding without a verified runtime bearer")
	}
	ctx, e := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), "Bearer verified-runtime-bearer-value")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = x.Execute(ctx, testSubject, d, json.RawMessage(`{}`), "static-tool-credential"); e == nil {
		t.Fatal("forwarding combined with a resolved tool credential")
	}
	if _, e = x.Execute(ctx, testSubject, d, json.RawMessage(`{}`), ""); e != nil || seen != "Bearer verified-runtime-bearer-value" {
		t.Fatal(seen, e)
	}
}

func TestToolTargetsMayRespondAfterProviderHeaderTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2200 * time.Millisecond)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	x, e := NewProxyExecutor(map[string]Target{"slow": {Kind: "http", URL: server.URL}})
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	d := orchestrator.Definition{Entry: orchestrator.Entry{Version: "1"}, Target: "slow", RemoteName: "slow"}
	if out, e := x.Execute(ctx, testSubject, d, json.RawMessage(`{}`), ""); e != nil || string(out) != `{"ok":true}` {
		t.Fatal(string(out), e)
	}
	short, stop := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer stop()
	if _, e := x.Execute(short, testSubject, d, json.RawMessage(`{}`), ""); e == nil {
		t.Fatal("call deadline did not bound a slow tool")
	}
}

func TestCredentialHeadersPerTarget(t *testing.T) {
	for _, bad := range [][]string{{"Host"}, {"X-Agent-ID"}, {"x-tenant-id"}, {"bad header"}, {"A", "a"}, {"A", "B", "C", "D", "E"}} {
		if _, e := NewProxyExecutor(map[string]Target{"gw": {Kind: "mcp", URL: "http://gateway", CredentialHeaders: bad}}); e == nil {
			t.Fatal("unsafe credential header accepted", bad)
		}
	}
	var authorization, userToken string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization, userToken = r.Header.Get("Authorization"), r.Header.Get("X-User-Token")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	d := orchestrator.Definition{Entry: orchestrator.Entry{Version: "1"}, Target: "gw", RemoteName: "tool"}
	for _, test := range []struct {
		headers             []string
		wantAuth, wantToken string
	}{
		{nil, "Bearer user-jwt", ""},
		{[]string{"X-User-Token"}, "", "user-jwt"},
		{[]string{"authorization", "X-User-Token"}, "Bearer user-jwt", "user-jwt"},
	} {
		x, e := NewProxyExecutor(map[string]Target{"gw": {Kind: "http", URL: server.URL, CredentialHeaders: test.headers}})
		if e != nil {
			t.Fatal(e)
		}
		if _, e = x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), "user-jwt"); e != nil || authorization != test.wantAuth || userToken != test.wantToken {
			t.Fatal(test.headers, authorization, userToken, e)
		}
	}
}
