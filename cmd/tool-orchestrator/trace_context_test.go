package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestConfiguredTraceReachesApprovedTarget(t *testing.T) {
	received := ""
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received = r.Header.Get("Traceparent")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer target.Close()
	config := configFixture(t)
	config.TraceContext = &orchestrator.TraceContextConfig{Enabled: true, TrustIncoming: true}
	config.Targets = raw(map[string]adapters.Target{"http": {Kind: "http", URL: target.URL, PropagateTraceContext: true}})
	api, err := build(config)
	if err != nil {
		t.Fatal(err)
	}
	defer api.(*orchestrator.Server).Core.Close()
	request := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(`{"tool_id":"echo","version":"1","arguments":{}}`))
	request.Header.Set("Authorization", "Bearer runtime-context-bound-token")
	request.Header.Set("Traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	response := httptest.NewRecorder()
	api.ServeHTTP(response, request)
	if response.Code != 200 || response.Header().Get("X-Tool-Trace-ID") != "11111111111111111111111111111111" || !strings.HasPrefix(received, "00-11111111111111111111111111111111-") || strings.Contains(received, "2222222222222222") {
		t.Fatal(response.Code, received)
	}
}
