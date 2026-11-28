package adapters

import (
	"context"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGroupPortRequiresVerifiedScopedAccess(t *testing.T) {
	t.Setenv("GROUP_SERVICE_TOKEN", "private-group-service-token")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/groups" || r.Header.Get("X-Runtime-Authorization") != "Bearer group-runtime-proof-fixture" {
			t.Error("group scope proof missing")
		}
		_, _ = io.WriteString(w, `{"groups":[{"id":"utilities","tool_ids":["echo"]}]}`)
	}))
	defer server.Close()
	remote, e := NewRemote(server.URL, "GROUP_SERVICE_TOKEN")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = remote.Groups(t.Context(), testSubject); e == nil {
		t.Fatal("unverified access")
	}
	ctx, e := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), "Bearer group-runtime-proof-fixture")
	if e != nil {
		t.Fatal(e)
	}
	if groups, e := remote.Groups(ctx, testSubject); e != nil || len(groups) != 1 {
		t.Fatal(groups, e)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, e = remote.Groups(canceled, testSubject); e == nil {
		t.Fatal("dependency failure")
	}
}
