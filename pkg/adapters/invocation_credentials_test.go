package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

type ticketTestExecutor func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error)

func (f ticketTestExecutor) Execute(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, credential string) (json.RawMessage, error) {
	return f(ctx, s, d, args, credential)
}

func TestInvocationRemoteSendsFinalArgumentsAndInvocation(t *testing.T) {
	s := orchestrator.Subject{TenantID: "tenant", ActorID: "actor", AgentID: "agent", SessionID: "chat"}
	tool := orchestrator.Definition{
		Entry:  orchestrator.Entry{ID: "tool", Name: "Tool", Description: "Tool description", Version: "1"},
		Schema: json.RawMessage(`{"type":"object"}`), Target: "worker", RemoteName: "tool", Effect: "read", SecretRef: "ticket",
	}
	registry, err := NewMemoryRegistry(Snapshot{
		Agents: []Agent{{TenantID: s.TenantID, ID: s.AgentID, Actors: []string{s.ActorID}, Revision: "1",
			Bindings: []orchestrator.Binding{{ToolID: tool.ID, RemoteName: tool.RemoteName}}}},
		Tools: []RegisteredTool{{TenantID: s.TenantID, Definition: tool}},
	})
	if err != nil {
		t.Fatal(err)
	}
	type payload struct {
		Invocation string                 `json:"invocation_id"`
		Arguments  json.RawMessage        `json:"arguments"`
		Delegation []orchestrator.Subject `json:"delegation"`
	}
	messages := make(chan payload, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var received payload
		if r.URL.Path != "/credential" || r.Header.Get("X-Runtime-Authorization") != "Bearer runtime-token-for-fixture" ||
			json.NewDecoder(r.Body).Decode(&received) != nil {
			http.Error(w, "invalid credential request", http.StatusBadRequest)
			return
		}
		messages <- received
		_, _ = w.Write([]byte(`{"credential":"fixture-ticket","tool_bound":true,"permission_intersection":true}`))
	}))
	defer server.Close()
	t.Setenv("INVOCATION_SERVICE_TOKEN", "fixture-service-token")
	remote, err := NewRemote(server.URL, "INVOCATION_SERVICE_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	provider := InvocationRemote{Remote: remote}
	if _, err = provider.ResolveInvocation(t.Context(), []orchestrator.Subject{s}, tool, nil); err == nil {
		t.Fatal("credential without invocation accepted")
	}
	core, err := orchestrator.New(orchestrator.Options{Registry: registry, Credentials: provider,
		Executor: ticketTestExecutor(func(ctx context.Context, _ orchestrator.Subject, _ orchestrator.Definition, args json.RawMessage, credential string) (json.RawMessage, error) {
			received := <-messages
			if received.Invocation != orchestrator.InvocationID(ctx) || string(received.Arguments) != string(args) ||
				len(received.Delegation) != 1 || received.Delegation[0] != s || credential != "fixture-ticket" {
				t.Fatal(received, credential)
			}
			return json.RawMessage(`{}`), nil
		})})
	if err != nil {
		t.Fatal(err)
	}
	defer core.Close()
	ctx, err := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), "Bearer runtime-token-for-fixture")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = core.Execute(ctx, s, orchestrator.Call{ToolID: tool.ID, Version: tool.Version, Arguments: json.RawMessage(`{"query":"x"}`)}); err != nil {
		t.Fatal(err)
	}
}
