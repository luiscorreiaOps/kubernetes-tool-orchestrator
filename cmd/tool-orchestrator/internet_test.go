package main

import (
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/internet"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInternetBuildRejectsUnsafeConfiguration(t *testing.T) {
	key := filepath.Join(t.TempDir(), "key")
	if e := os.WriteFile(key, []byte(strings.Repeat("k", 32)), 0600); e != nil {
		t.Fatal(e)
	}
	config := configFixture(t)
	config.Mode = "internet-tools"
	config.Internet = raw(internet.Config{Enabled: true, Concurrency: 2, ReferenceKeyFile: key})
	config.InternetPolicy = raw(providerConfig{Kind: "http", Endpoint: "http://policy.example.test"})
	for _, change := range []func(*orchestrator.ServiceConfig){
		func(c *orchestrator.ServiceConfig) { c.ResultCache = &orchestrator.CacheConfig{Enabled: true} },
		func(c *orchestrator.ServiceConfig) { c.Internet = json.RawMessage(`{`) },
		func(c *orchestrator.ServiceConfig) { c.InternetPolicy = raw(providerConfig{Kind: "env"}) },
		func(c *orchestrator.ServiceConfig) {
			c.InternetPolicy = raw(providerConfig{Kind: "http", Endpoint: "%"})
		},
		func(c *orchestrator.ServiceConfig) { c.Internet = raw(internet.Config{Enabled: false}) },
	} {
		changed := config
		change(&changed)
		if _, e := build(changed); e == nil {
			t.Fatal("unsafe internet config accepted")
		}
	}
	handler, e := build(config)
	if e != nil {
		t.Fatal(e)
	}
	server := handler.(*orchestrator.Server)
	defer server.Core.Close()
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(`{"tool_id":"echo","version":"1","arguments":{}}`))
	r.Header.Set("Authorization", "Bearer runtime-context-bound-token")
	server.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestTaskPolicyBuildRequiresPrivateIntegration(t *testing.T) {
	for _, policy := range []json.RawMessage{raw(providerConfig{Kind: "env"}), raw(providerConfig{Kind: "http", Endpoint: "%"})} {
		config := configFixture(t)
		config.TaskPolicy = policy
		if _, e := build(config); e == nil {
			t.Fatal("invalid task integration")
		}
	}
	config := configFixture(t)
	config.TaskPolicy = raw(providerConfig{Kind: "http", Endpoint: "https://policy.example.com"})
	handler, e := build(config)
	if e != nil {
		t.Fatal(e)
	}
	server := handler.(*orchestrator.Server)
	defer server.Core.Close()
	if server.TaskPolicies == nil {
		t.Fatal("task policies not configured")
	}
}

func TestInternetAuditEventMapsToolVersionAndOutcome(t *testing.T) {
	subject := orchestrator.Subject{TenantID: "tenant", ActorID: "actor", AgentID: "agent", SessionID: "chat"}
	success := internetAuditEvent(internet.Event{Subject: subject, InvocationID: "invocation", Operation: "web_read", Version: "v1", Outcome: "success", DurationMS: 7})
	if success.Component != "internet" || success.ToolID != "web_read" || success.Version != "v1" || success.Outcome != "success" || success.TenantID != "tenant" || success.InvocationID != "invocation" || success.DurationMS != 7 {
		t.Fatalf("%+v", success)
	}
	failure := internetAuditEvent(internet.Event{Subject: subject, Operation: "web_search", Version: "v2", Outcome: "failure", Stage: "fetch", Reason: "site_http_error"})
	if failure.ToolID != "web_search" || failure.Version != "v2" || failure.Outcome != "failure:fetch:site_http_error" {
		t.Fatalf("%+v", failure)
	}
	if partial := internetOutcome(internet.Event{Outcome: "failure", Reason: "worker_closed"}); partial != "failure:worker_closed" {
		t.Fatal(partial)
	}
}

func TestInternetAuditEventReportsControlledFailureCodes(t *testing.T) {
	cases := []struct {
		event         internet.Event
		stage, reason string
	}{
		{internet.Event{Outcome: "failure", Code: "overloaded", Stage: "admission", Reason: "worker_capacity"}, orchestrator.StageAdmission, "overloaded"},
		{internet.Event{Outcome: "failure", Code: "forbidden", Stage: "policy", Reason: "policy_unavailable"}, orchestrator.StageAuthorization, "forbidden"},
		{internet.Event{Outcome: "failure", Code: "forbidden", Stage: "source", Reason: "reference_invalid"}, orchestrator.StageValidation, "invalid_arguments"},
		{internet.Event{Outcome: "failure", Code: "unavailable", Stage: "fetch", Reason: "site_http_error"}, orchestrator.StageDownstream, orchestrator.ReasonDownstreamRejected},
		{internet.Event{Outcome: "failure", Code: "unavailable", Stage: "network", Reason: "network_timeout"}, orchestrator.StageDownstream, "timeout"},
		{internet.Event{Outcome: "failure", Code: "limit_exceeded", Stage: "extract", Reason: "document_budget_exceeded"}, orchestrator.StageDownstream, orchestrator.ReasonResponseTooLarge},
		{internet.Event{Outcome: "failure"}, orchestrator.StageDownstream, "internal"},
	}
	for _, test := range cases {
		event := internetAuditEvent(test.event)
		if event.TargetKind != "internet" || event.Target != "internet" || event.ErrorStage != test.stage || event.ErrorReason != test.reason {
			t.Fatalf("%+v -> %+v", test.event, event)
		}
	}
	hit := internetAuditEvent(internet.Event{Outcome: "success", CacheHit: true})
	if !hit.CacheHit || hit.ErrorStage != "" || hit.ErrorReason != "" {
		t.Fatalf("%+v", hit)
	}
}
