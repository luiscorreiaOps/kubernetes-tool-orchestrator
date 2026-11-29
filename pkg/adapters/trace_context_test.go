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

func TestTracePropagationRequiresTargetOptInAndNeverUsesCredentialHeaders(t *testing.T) {
	for _, name := range []string{"traceparent", "tracestate", "baggage", "x-tool-trace-id"} {
		if _, err := NewProxyExecutor(map[string]Target{"http": {Kind: "http", URL: "https://target.example.test", CredentialHeaders: []string{name}}}); err == nil {
			t.Fatal("credential can overwrite trace metadata", name)
		}
	}
	t.Setenv("TRACE_SERVICE_TOKEN", "private-trace-service-token")
	for _, forward := range []bool{false, true} {
		var targetHeader, privateHeader http.Header
		var event orchestrator.Event
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/authorize" {
				privateHeader = r.Header.Clone()
				_, _ = w.Write([]byte(`{"allowed":true}`))
				return
			}
			targetHeader = r.Header.Clone()
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		executor, err := NewProxyExecutor(map[string]Target{"http": {Kind: "http", URL: backend.URL + "/tool", PropagateTraceContext: forward}})
		if err != nil {
			t.Fatal(err)
		}
		registry, err := NewMemoryRegistry(testSnapshot())
		if err != nil {
			t.Fatal(err)
		}
		policy, err := NewRemote(backend.URL, "TRACE_SERVICE_TOKEN")
		if err != nil {
			t.Fatal(err)
		}
		c, err := orchestrator.New(orchestrator.Options{Registry: registry, Executor: executor, Policy: policy, TraceContext: true, Observer: orchestrator.ObserverFunc(func(e orchestrator.Event) { event = e })})
		if err != nil {
			t.Fatal(err)
		}
		api := &orchestrator.Server{Core: c, TraceContext: &orchestrator.TraceContextConfig{Enabled: true, TrustIncoming: true}, Auth: orchestrator.AuthenticatorFunc(func(context.Context, *http.Request) (orchestrator.Subject, error) { return testSubject, nil })}
		request := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(`{"tool_id":"echo-id","version":"1","arguments":{}}`))
		request.Header.Set("Authorization", "Bearer verified-runtime-credential-fixture")
		request.Header.Set("Traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
		request.Header.Set("Tracestate", "private=secret-marker")
		request.Header.Set("Baggage", "token=secret-marker")
		response := httptest.NewRecorder()
		api.ServeHTTP(response, request)
		if response.Code != 200 {
			t.Fatal(response.Code, response.Body.String())
		}
		expected := "00-" + event.TraceID + "-" + event.SpanID + "-01"
		if privateHeader.Get("Traceparent") != expected {
			t.Fatal("private port lost trace", privateHeader.Get("Traceparent"), expected)
		}
		if forward && targetHeader.Get("Traceparent") != expected || !forward && targetHeader.Get("Traceparent") != "" {
			t.Fatal("target opt-in ignored")
		}
		for _, headers := range []http.Header{privateHeader, targetHeader} {
			if headers.Get("Baggage") != "" || headers.Get("Tracestate") != "" {
				t.Fatal("arbitrary metadata propagated")
			}
		}
		if targetHeader.Get("X-Runtime-Authorization") != "" || targetHeader.Get("Authorization") != "" {
			t.Fatal("trace leaked authentication")
		}
		c.Close()
		backend.Close()
	}
}

func TestTraceContextDoesNotCreatePublicFieldsWhenDisabled(t *testing.T) {
	registry, err := NewMemoryRegistry(testSnapshot())
	if err != nil {
		t.Fatal(err)
	}
	var event orchestrator.Event
	c, err := orchestrator.New(orchestrator.Options{Registry: registry, Executor: unusedExecutor{}, Observer: orchestrator.ObserverFunc(func(e orchestrator.Event) { event = e })})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// The unused executor fails deliberately; correlation still must stay absent.
	_, _ = c.Execute(t.Context(), testSubject, orchestrator.Call{ToolID: "echo-id", Version: "1", Arguments: json.RawMessage(`{}`)})
	raw, _ := json.Marshal(event)
	for _, name := range []string{"trace_id", "span_id", "parent_span_id"} {
		if strings.Contains(string(raw), name) {
			t.Fatal("disabled fields exposed", name)
		}
	}
}
