package adapters

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const injectedSecret = "sk-live-0d9c8b7a-injected"

// staticBroker grants any alias and resolves it to one header.
type staticBroker struct{ header orchestrator.SecretHeader }

func (staticBroker) AdmitGrant(orchestrator.Subject, string) time.Duration { return 0 }
func (staticBroker) RequireAudit() bool                                    { return false }
func (staticBroker) Grant(context.Context, orchestrator.SecretBinding, string) (orchestrator.SecretGrant, error) {
	return orchestrator.SecretGrant{Handle: "kvh_" + rand.Text(), HandleID: "fp", Expires: time.Now().Add(time.Minute)}, nil
}
func (staticBroker) Redeem(context.Context, string, orchestrator.SecretBinding) (orchestrator.SecretClaim, error) {
	return orchestrator.SecretClaim{Alias: "billing", HandleID: "fp"}, nil
}
func (b staticBroker) Resolve(context.Context, string) (orchestrator.SecretHeader, error) {
	return orchestrator.SecretHeader{Name: b.header.Name, Value: append([]byte(nil), b.header.Value...)}, nil
}

type recorded struct {
	mu       sync.Mutex
	requests []string
	headers  []http.Header
}

func (r *recorded) add(req *http.Request, body []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, req.URL.String()+" "+string(body))
	r.headers = append(r.headers, req.Header.Clone())
}

// secretTarget answers as an http tool or an MCP server, echoing the header.
func secretTarget(t *testing.T, header string) (*httptest.Server, *recorded) {
	t.Helper()
	seen := &recorded{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen.add(r, body)
		var rpc struct {
			Method string `json:"method"`
		}
		_ = json.Unmarshal(body, &rpc)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete || rpc.Method == "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case rpc.Method == "initialize":
			_, _ = io.WriteString(w, `{"result":{"protocolVersion":"2025-11-25"}}`)
		case rpc.Method == "tools/call":
			_, _ = io.WriteString(w, `{"result":{"content":[],"echo":"`+r.Header.Get(header)+`"}}`)
		default:
			_, _ = io.WriteString(w, `{"echo":"`+r.Header.Get(header)+`","note":"value `+r.Header.Get(header)+` seen"}`)
		}
	}))
	t.Cleanup(server.Close)
	return server, seen
}

type toolCredential string

func (c toolCredential) ResolveTool(context.Context, orchestrator.Subject, orchestrator.Definition) (string, error) {
	return string(c), nil
}

func secretCoreFor(t *testing.T, targets map[string]Target, target string, header orchestrator.SecretHeader, change func(*orchestrator.Options)) *orchestrator.Core {
	t.Helper()
	proxy, e := NewProxyExecutor(targets)
	if e != nil {
		t.Fatal(e)
	}
	subject := orchestrator.Subject{TenantID: "tenant-a", ActorID: "user-a", AgentID: "agent-a", SessionID: "chat-a"}
	d := orchestrator.Definition{Entry: orchestrator.Entry{ID: "billing.lookup", Name: "billing", Description: "Billing lookup", Version: "1"}, Schema: json.RawMessage(`{"type":"object"}`), Target: target, RemoteName: "lookup", Effect: "read", SecretAliases: []string{"billing"}}
	registry, e := NewMemoryRegistry(Snapshot{Agents: []Agent{{TenantID: subject.TenantID, ID: subject.AgentID, Actors: []string{subject.ActorID}, Revision: "1", Bindings: []orchestrator.Binding{{ToolID: d.ID, RemoteName: "lookup"}}}}, Tools: []RegisteredTool{{TenantID: subject.TenantID, Definition: d}}})
	if e != nil {
		t.Fatal(e)
	}
	options := orchestrator.Options{Registry: registry, Executor: proxy, Secrets: staticBroker{header}}
	if change != nil {
		change(&options)
		d.SecretRef = "tool-token"
		options.Registry, _ = NewMemoryRegistry(Snapshot{Agents: []Agent{{TenantID: subject.TenantID, ID: subject.AgentID, Actors: []string{subject.ActorID}, Revision: "1", Bindings: []orchestrator.Binding{{ToolID: d.ID, RemoteName: "lookup"}}}}, Tools: []RegisteredTool{{TenantID: subject.TenantID, Definition: d}}})
	}
	c, e := orchestrator.New(options)
	if e != nil {
		t.Fatal(e)
	}
	return c
}

func executeWithSecret(t *testing.T, c *orchestrator.Core) (json.RawMessage, error) {
	t.Helper()
	s := orchestrator.Subject{TenantID: "tenant-a", ActorID: "user-a", AgentID: "agent-a", SessionID: "chat-a"}
	g, e := c.GetVault(t.Context(), s, orchestrator.VaultRequest{Alias: "billing", ToolID: "billing.lookup"})
	if e != nil || g.State != "granted" {
		t.Fatal(g, e)
	}
	return c.Execute(t.Context(), s, orchestrator.Call{ToolID: "billing.lookup", Version: "1", Arguments: json.RawMessage(`{"invoice":"42"}`), SecretHandles: []string{g.Handle}})
}

func TestSecretInjectedOnlyIntoTheConfiguredHeader(t *testing.T) {
	for _, kind := range []string{targetKindHTTP, targetKindMCP} {
		server, seen := secretTarget(t, "X-Api-Key")
		c := secretCoreFor(t, map[string]Target{"billing": {Kind: kind, URL: server.URL + "/tool?q=1"}}, "billing", orchestrator.SecretHeader{Name: "X-Api-Key", Value: []byte(injectedSecret)}, nil)
		out, e := executeWithSecret(t, c)
		if e != nil || strings.Contains(string(out), injectedSecret) {
			t.Fatal(kind, "echoed value not masked", string(out), e)
		}
		if len(seen.requests) == 0 {
			t.Fatal(kind, "no request")
		}
		for i, request := range seen.requests {
			if strings.Contains(request, injectedSecret) || strings.Contains(request, "kvh_") || strings.Contains(request, "secret_handles") {
				t.Fatal(kind, "value or handle in URL or body", request)
			}
			for name, values := range seen.headers[i] {
				if name != "X-Api-Key" && strings.Contains(strings.Join(values, ","), injectedSecret) {
					t.Fatal(kind, "value in another header", name)
				}
			}
			if seen.headers[i].Get("X-Api-Key") != injectedSecret {
				t.Fatal(kind, "header missing on request", i)
			}
		}
	}
}

func TestSecretInjectionRefusedAtDispatch(t *testing.T) {
	server, seen := secretTarget(t, "Authorization")
	// A private toolorchestrator target never receives a secret.
	c := secretCoreFor(t, map[string]Target{"private": {Kind: targetKindToolOrchestrator, URL: server.URL}}, "private", orchestrator.SecretHeader{Name: "X-Api-Key", Value: []byte(injectedSecret)}, nil)
	if _, e := executeWithSecret(t, c); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	// The resolved tool credential already uses the header: refuse, do not overwrite.
	c = secretCoreFor(t, map[string]Target{"billing": {Kind: targetKindHTTP, URL: server.URL}}, "billing", orchestrator.SecretHeader{Name: "Authorization", Value: []byte("Bearer " + injectedSecret)}, func(o *orchestrator.Options) {
		o.Credentials = toolCredential("tool-credential-value")
	})
	if _, e := executeWithSecret(t, c); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	if len(seen.requests) != 0 {
		t.Fatal("refused injection still reached the target")
	}
}

func TestSecretHeaderAllowed(t *testing.T) {
	plain := Target{Kind: targetKindHTTP}
	for name, target := range map[string]Target{
		"X-Api-Key":     plain,
		"Authorization": {Kind: targetKindMCP},
		"X-Token":       {Kind: targetKindHTTP, AWSSigV4: &SigV4Target{Service: "execute-api", Region: "us-east-1"}},
		"X-Key":         {Kind: targetKindHTTP, AzureEntra: &EntraTarget{Scope: "api://x/.default"}},
	} {
		if e := secretHeaderAllowed(target, name); e != nil {
			t.Fatal(name, e)
		}
	}
	refused := []struct {
		target Target
		name   string
	}{
		{Target{Kind: targetKindToolOrchestrator}, "X-Api-Key"},
		{Target{Kind: "cli"}, "X-Api-Key"},
		{Target{Kind: targetKindMCP, SessionPool: &SessionPool{MaxSessions: 1}}, "X-Api-Key"},
		{plain, "Host"}, {plain, "Content-Length"}, {plain, "X-Tenant-ID"}, {plain, "Cookie"}, {plain, "Proxy-Authorization"}, {plain, "X-KTO-Forwarded-Read"}, {plain, "bad header"},
		{Target{Kind: targetKindHTTP, AWSSigV4: &SigV4Target{}}, "Authorization"},
		{Target{Kind: targetKindHTTP, AWSSigV4: &SigV4Target{}}, "X-Amz-Date"},
		{Target{Kind: targetKindHTTP, AzureEntra: &EntraTarget{}}, "Authorization"},
		{Target{Kind: targetKindHTTP, AzureEntra: &EntraTarget{Header: "X-User-Token"}}, "x-user-token"},
	}
	for _, test := range refused {
		if secretHeaderAllowed(test.target, test.name) == nil {
			t.Fatal("allowed", test.name, test.target.Kind)
		}
	}
	proxy, _ := NewProxyExecutor(map[string]Target{"billing": {Kind: targetKindHTTP, URL: "https://billing.example"}})
	if proxy.AcceptsSecretHeader("billing", "X-Api-Key") != nil || proxy.AcceptsSecretHeader("missing", "X-Api-Key") == nil {
		t.Fatal("target check")
	}
}
