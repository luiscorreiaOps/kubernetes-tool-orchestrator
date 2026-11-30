package adapters

import (
	"context"
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/internet"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPrivateInternetAndTaskPortsRequireVerifiedProof(t *testing.T) {
	t.Setenv("PORT_TEST_TOKEN", "private-service-token")
	allowed := true
	server := privatePortsServer(t, &allowed)
	defer server.Close()
	remote, e := NewRemote(server.URL, "PORT_TEST_TOKEN")
	if e != nil {
		t.Fatal(e)
	}
	assertPrivatePortsRequireProof(t, remote)
	ctx, e := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), "Bearer verified-runtime-proof-fixture")
	if e != nil {
		t.Fatal(e)
	}
	assertPrivatePortsAllowVerifiedProof(t, ctx, remote)
	allowed = false
	if _, e = remote.ResolveInternetPolicy(ctx, testSubject); e == nil {
		t.Fatal("policy denial")
	}
	if _, e = remote.ResolveTaskPolicy(ctx, testSubject); e == nil {
		t.Fatal("task denial")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, e = remote.CheckInternetContent(canceled, nil, "query", "docs"); e == nil || strings.Contains(e.Error(), "private-service") {
		t.Fatal(e)
	}
}

// privatePortsServer answers the private policy endpoints; allowed controls
// every decision it returns.
func privatePortsServer(t *testing.T, allowed *bool) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Runtime-Authorization") != "Bearer verified-runtime-proof-fixture" {
			t.Error("missing execution proof")
		}
		switch r.URL.Path {
		case "/internet-policy":
			_ = json.NewEncoder(w).Encode(map[string]any{"verified": *allowed, "chain": []internet.ScopedPolicy{{Subject: testSubject}}})
		case "/internet-guardrail":
			_ = json.NewEncoder(w).Encode(internet.Decision{Allowed: *allowed, PublicData: true, ExternalDisclosureApproved: true})
		case "/task-policy":
			_ = json.NewEncoder(w).Encode(map[string]any{"allowed": *allowed, "allowed_agents": []string{"child"}, "max_tasks": 4, "max_depth": 2, "max_calls": 8, "parallelism": 2, "timeout_ms": 1000})
		}
	}))
}

func assertPrivatePortsRequireProof(t *testing.T, remote *Remote) {
	t.Helper()
	if _, e := remote.ResolveInternetPolicy(t.Context(), testSubject); e == nil {
		t.Fatal("unverified policy")
	}
	if _, e := remote.CheckInternetContent(t.Context(), nil, "query", "docs"); e == nil {
		t.Fatal("unverified guardrail")
	}
	if _, e := remote.ResolveTaskPolicy(t.Context(), testSubject); e == nil {
		t.Fatal("unverified task policy")
	}
}

func assertPrivatePortsAllowVerifiedProof(t *testing.T, ctx context.Context, remote *Remote) {
	t.Helper()
	if chain, e := remote.ResolveInternetPolicy(ctx, testSubject); e != nil || len(chain) != 1 {
		t.Fatal(chain, e)
	}
	if decision, e := remote.CheckInternetContent(ctx, nil, "query", "docs"); e != nil || !decision.Allowed {
		t.Fatal(decision, e)
	}
	if policy, e := remote.ResolveTaskPolicy(ctx, testSubject); e != nil || policy.MaxCalls != 8 {
		t.Fatal(policy, e)
	}
}
