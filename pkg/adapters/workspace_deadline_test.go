package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestWorkspaceDoesNotDispatchAfterReadinessExhaustsDeadline(t *testing.T) {
	var pod map[string]any
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		if r.Method == "POST" {
			if strings.HasSuffix(r.URL.Path, "/pods") {
				_ = json.NewDecoder(r.Body).Decode(&pod)
				pod["metadata"].(map[string]any)["uid"] = "pod-uid"
				pod["status"] = map[string]any{"phase": "Running", "containerStatuses": []any{map[string]bool{"ready": true}}}
			}
			return 201, `{}`, nil
		}
		if r.Method == "PATCH" {
			time.Sleep(40 * time.Millisecond)
		}
		if pod == nil && strings.Contains(r.URL.Path, "/pods/") {
			return 404, `{}`, nil
		}
		raw, _ := json.Marshal(pod)
		return 200, string(raw), nil
	})
	k.Config = workspaceConfig()
	k.WorkspaceCommand = func(context.Context, string, []byte) ([]byte, error) {
		t.Fatal("dispatched after deadline")
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := k.Execute(ctx, testSubject, workspaceDefinition(), json.RawMessage(`{"argv":["/bin/sh"]}`), "")
	if orchestrator.Code(err) != "timeout" {
		t.Fatal(err)
	}
}

func TestWorkspaceUnconfirmedTimeoutDiscardsSession(t *testing.T) {
	f := newWorkspaceFixture(t)
	f.cli.WorkspaceCommand = func(ctx context.Context, _ string, _ []byte) ([]byte, error) { <-ctx.Done(); return nil, ctx.Err() }
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := f.cli.Execute(ctx, testSubject, workspaceDefinition(), json.RawMessage(`{"argv":["/bin/sh"]}`), "")
	if orchestrator.Code(err) != "timeout" {
		t.Fatal(err)
	}
	for path := range f.objects {
		if strings.Contains(path, "/pods/") {
			t.Fatal("unconfirmed timed-out session retained")
		}
	}
}
