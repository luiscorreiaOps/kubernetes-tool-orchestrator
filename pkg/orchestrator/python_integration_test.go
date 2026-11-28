package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"testing"
)

func TestPythonRuntimeUsesHTTPForNestedTaskPlans(t *testing.T) {
	core := taskCore(t, func(o *Options) {
		o.Concurrency = 32
		o.Executor = executeFunc(func(_ context.Context, s Subject, _ Definition, args json.RawMessage, _ string) (json.RawMessage, error) {
			var input map[string]string
			if e := json.Unmarshal(args, &input); e != nil {
				return nil, e
			}
			return json.Marshal(map[string]string{"agent": s.AgentID, "message": input["message"]})
		})
	})
	server := httptest.NewServer(&Server{Core: core, Auth: AuthenticatorFunc(func(_ context.Context, r *http.Request) (Subject, error) {
		if r.Header.Get("Authorization") != "Bearer python-runtime-fixture-token" {
			return Subject{}, errors.New("denied")
		}
		return subject, nil
	}), TaskPolicies: planPolicyFunc(func(context.Context, Subject) (TaskPolicy, error) { return taskPolicy(), nil })})
	defer server.Close()
	cmd := exec.CommandContext(t.Context(), "python3", "testdata/python_runtime.py", server.URL, "python-runtime-fixture-token")
	output, e := cmd.CombinedOutput()
	if e != nil {
		t.Fatalf("Python protocol integration failed: %s: %v", output, e)
	}
	t.Log(string(output))
}
