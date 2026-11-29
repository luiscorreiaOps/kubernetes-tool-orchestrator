package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestRemoteToolFlagsUseVerifiedScopeAndConfiguredEnvironment(t *testing.T) {
	t.Setenv("FLAGS_SERVICE_CREDENTIAL", "ephemeral-service-proof")
	var input map[string]any
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tool-flags/evaluate" || r.Header.Get("Authorization") != "Bearer ephemeral-service-proof" || r.Header.Get("X-Runtime-Authorization") != "Bearer runtime-context-bound-token" {
			t.Error("unverified flag request")
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
		}
		_ = json.NewEncoder(w).Encode(orchestrator.ToolFlagDecision{Managed: true, Allowed: true, Revision: "release", ExpiresAt: time.Now().Add(time.Second)})
	}))
	defer source.Close()
	remote, err := NewRemote(source.URL, "FLAGS_SERVICE_CREDENTIAL")
	if err != nil {
		t.Fatal(err)
	}
	flags := &RemoteToolFlags{Remote: remote, Environment: "development"}
	subject := orchestrator.Subject{TenantID: "tenant", ActorID: "actor", AgentID: "agent", SessionID: "session"}
	entry := orchestrator.Entry{ID: "echo", Name: "echo", Description: "Echo", Version: "1"}
	ctx, err := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), "Bearer runtime-context-bound-token")
	if err != nil {
		t.Fatal(err)
	}
	decision, err := flags.EvaluateTool(ctx, subject, entry)
	if err != nil || !decision.Allowed || input["environment"] != "development" || input["tool_id"] != "echo" || input["tool_version"] != "1" || len(input) != 4 {
		t.Fatal(decision, input, err)
	}
	for _, args := range []struct {
		ctx context.Context
		s   orchestrator.Subject
		e   orchestrator.Entry
	}{{t.Context(), subject, entry}, {ctx, orchestrator.Subject{}, entry}, {ctx, subject, orchestrator.Entry{}}} {
		if _, err = flags.EvaluateTool(args.ctx, args.s, args.e); err == nil {
			t.Fatal("invalid request forwarded")
		}
	}
	flags.Environment = ""
	if _, err = flags.EvaluateTool(ctx, subject, entry); err == nil {
		t.Fatal("missing environment")
	}
	flags.Environment = "development"
	source.Close()
	if _, err = flags.EvaluateTool(ctx, subject, entry); err == nil {
		t.Fatal("partition allowed")
	}
	flags.Remote = nil
	if _, err = flags.EvaluateTool(ctx, subject, entry); err == nil {
		t.Fatal("missing remote")
	}
}
