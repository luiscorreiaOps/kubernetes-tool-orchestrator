package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// publicCacheBackend serves the policy endpoints and the tool target, checking
// that runtime proof reaches only the policy service.
func publicCacheBackend(t *testing.T, executions *atomic.Int32) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/authorize", "/cache-policy":
			if r.Header.Get("X-Runtime-Authorization") != "Bearer runtime-context-bound-token" {
				t.Error("policy did not receive verified runtime proof")
			}
			if r.URL.Path == "/authorize" {
				_, _ = w.Write([]byte(`{"allowed":true}`))
				return
			}
			_, _ = w.Write([]byte(`{"classification":"public","authorization_revision":"1","ttl_ms":1000}`))
		default:
			executions.Add(1)
			if r.Header.Get("X-Runtime-Authorization") != "" {
				t.Error("user proof leaked to a tool target")
			}
			_, _ = w.Write([]byte(`{"public":"documentation"}`))
		}
	}
}

func TestPublicCacheWorksThroughHTTPWithoutForwardingRuntimeProofToTool(t *testing.T) {
	var executions atomic.Int32
	t.Setenv("POLICY_SERVICE_TOKEN", "private-policy-service-token")
	backend := httptest.NewServer(publicCacheBackend(t, &executions))
	defer backend.Close()
	config := configFixture(t)
	config.Policy = raw(providerConfig{Kind: "http", Endpoint: backend.URL, TokenEnv: "POLICY_SERVICE_TOKEN"})
	config.ResultCache = &orchestrator.CacheConfig{Enabled: true}
	config.Targets = raw(map[string]adapters.Target{"http": {Kind: "http", URL: backend.URL + "/execute"}})
	handler, e := build(config)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(handler.(*orchestrator.Server).Core.Close)
	for range 2 {
		req := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(`{"tool_id":"echo","version":"1","arguments":{}}`))
		req.Header.Set("Authorization", "Bearer runtime-context-bound-token")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != 200 {
			t.Fatal(response.Code, response.Body.String())
		}
	}
	if executions.Load() != 1 {
		t.Fatal("public read was not reused", executions.Load())
	}
}

func TestPolicyAndCacheConfigurationFailClosed(t *testing.T) {
	changes := []func(*orchestrator.ServiceConfig){
		func(c *orchestrator.ServiceConfig) { c.Policy = json.RawMessage(`{`) },
		func(c *orchestrator.ServiceConfig) { c.Policy = raw(providerConfig{Kind: "env"}) },
		func(c *orchestrator.ServiceConfig) { c.Policy = raw(providerConfig{Kind: "http", Endpoint: "%"}) },
		func(c *orchestrator.ServiceConfig) { c.ResultCache = &orchestrator.CacheConfig{Enabled: true} },
		func(c *orchestrator.ServiceConfig) {
			c.ResultCache = &orchestrator.CacheConfig{Enabled: true, TTLSeconds: 31}
		},
	}
	for _, change := range changes {
		config := configFixture(t)
		change(&config)
		if _, e := build(config); e == nil {
			t.Fatal("invalid policy/cache configuration accepted")
		}
	}
	if cache, e := configuredCache(&orchestrator.CacheConfig{Enabled: false}); e != nil || cache != nil {
		t.Fatal("disabled cache initialized")
	}
}
