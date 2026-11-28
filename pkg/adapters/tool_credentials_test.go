package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func credentialContext(t *testing.T) context.Context {
	t.Helper()
	ctx, e := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), "Bearer verified-runtime-credential-fixture")
	if e != nil {
		t.Fatal(e)
	}
	return ctx
}

func TestCredentialReferenceCannotBorrowAnotherToolsGrant(t *testing.T) {
	t.Setenv("TOOL_SCOPED_SECRET", "opaque-scoped-value")
	provider := EnvironmentCredentials{Variables: map[string]string{"tenant-a/user-a/other-tool/ref": "TOOL_SCOPED_SECRET", "tenant-a/user-a/ref": "TOOL_SCOPED_SECRET"}}
	d := orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo-id"}, SecretRef: "ref"}
	if _, e := provider.ResolveTool(t.Context(), testSubject, d); e == nil {
		t.Fatal("tool borrowed actor-only or another tool's grant")
	}
	provider.Variables["tenant-a/user-a/echo-id/ref"] = "TOOL_SCOPED_SECRET"
	if credential, e := provider.ResolveTool(t.Context(), testSubject, d); e != nil || credential != "opaque-scoped-value" {
		t.Fatal("exact grant failed", e)
	}
	for _, bad := range []orchestrator.Definition{{}, {Entry: orchestrator.Entry{ID: "path/tool"}, SecretRef: "ref"}, {Entry: orchestrator.Entry{ID: "echo-id"}, SecretRef: "path/ref"}} {
		if _, e := provider.ResolveTool(t.Context(), testSubject, bad); e == nil {
			t.Fatal("ambiguous tool grant accepted")
		}
	}
}

func TestRemoteCredentialRequiresExplicitToolAndDelegationBinding(t *testing.T) {
	t.Setenv("CREDENTIAL_SERVICE_TOKEN", "private-integration-token")
	mode := "bound"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in map[string]json.RawMessage
		if json.NewDecoder(r.Body).Decode(&in) != nil || string(in["tool_id"]) != `"echo-id"` || string(in["secret_ref"]) != `"ref"` || r.Header.Get("Authorization") != "Bearer private-integration-token" || r.Header.Get("X-Runtime-Authorization") != "Bearer verified-runtime-credential-fixture" {
			t.Error("credential lookup omitted verified tool context")
		}
		if mode == "trailing" {
			_, _ = w.Write([]byte(`{"credential":"scoped","tool_bound":true} {}`))
			return
		}
		response := map[string]any{"credential": "scoped", "tool_bound": mode != "unbound", "permission_intersection": mode == "intersection"}
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer server.Close()
	remote, e := NewRemote(server.URL, "CREDENTIAL_SERVICE_TOKEN")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = remote.ResolveDelegated(t.Context(), nil, orchestrator.Definition{}); e == nil {
		t.Fatal("service identity replaced missing runtime proof")
	}
	d := orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo-id", Version: "1"}, SecretRef: "ref", Target: "worker", RemoteName: "echo"}
	if _, e = remote.ResolveTool(credentialContext(t), testSubject, d); e != nil {
		t.Fatal(e)
	}
	child := testSubject
	child.AgentID = "child"
	chain := []orchestrator.Subject{testSubject, child}
	if _, e = remote.ResolveDelegated(credentialContext(t), chain, d); e == nil {
		t.Fatal("ordinary credential used for delegation")
	}
	mode = "intersection"
	if _, e = remote.ResolveDelegated(credentialContext(t), chain, d); e != nil {
		t.Fatal(e)
	}
	for _, mode = range []string{"unbound", "trailing"} {
		if _, e = remote.ResolveTool(credentialContext(t), testSubject, d); e == nil || strings.Contains(e.Error(), "private") {
			t.Fatal("unbound/ambiguous credential accepted", e)
		}
	}
	if _, e = remote.ResolveDelegated(credentialContext(t), nil, d); e == nil {
		t.Fatal("missing ancestry accepted")
	}
}
