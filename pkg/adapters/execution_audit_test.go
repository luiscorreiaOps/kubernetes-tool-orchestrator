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

const (
	auditArgumentMarker   = "argument-marker-7f3a"
	auditResultMarker     = "result-marker-91bc"
	auditCredentialMarker = "credential-marker-c0de"
	auditDownstreamMarker = "downstream-marker-5e11"
)

type staticCredential string

func (c staticCredential) ResolveTool(context.Context, orchestrator.Subject, orchestrator.Definition) (string, error) {
	return string(c), nil
}

func assertEventWithoutPayload(t *testing.T, event any, extra ...string) {
	t.Helper()
	encoded, _ := json.Marshal(event)
	for _, marker := range append([]string{auditArgumentMarker, auditResultMarker, auditCredentialMarker, auditDownstreamMarker, "127.0.0.1", "http://", "Bearer"}, extra...) {
		if strings.Contains(string(encoded), marker) {
			t.Fatalf("audit event carries payload %q: %s", marker, encoded)
		}
	}
}

// proxyAuditEvent executes one call through a core backed by a proxy executor
// whose single target answers with handler, and returns the audit event.
func proxyAuditEvent(t *testing.T, kind string, handler http.HandlerFunc) orchestrator.Event {
	t.Helper()
	server := httptest.NewServer(handler)
	defer server.Close()
	executor, e := NewProxyExecutor(map[string]Target{"http": {Kind: kind, URL: server.URL}})
	if e != nil {
		t.Fatal(e)
	}
	snapshot := testSnapshot()
	snapshot.Tools[0].Definition.SecretRef = "ref"
	registry, e := NewMemoryRegistry(snapshot)
	if e != nil {
		t.Fatal(e)
	}
	var event orchestrator.Event
	core, e := orchestrator.New(orchestrator.Options{Registry: registry, Executor: executor, Credentials: staticCredential(auditCredentialMarker), Observer: orchestrator.ObserverFunc(func(e orchestrator.Event) { event = e })})
	if e != nil {
		t.Fatal(e)
	}
	_, _ = core.Execute(t.Context(), testSubject, orchestrator.Call{ToolID: "echo-id", Version: "1", Arguments: json.RawMessage(`{"text":"` + auditArgumentMarker + `"}`)})
	assertEventWithoutPayload(t, event, server.URL)
	return event
}

func TestProxyAuditReportsTargetAndDownstreamReasons(t *testing.T) {
	cases := []struct {
		name, kind, reason string
		handler            http.HandlerFunc
	}{
		{"ok", targetKindHTTP, "", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"text":"` + auditResultMarker + `"}`))
		}},
		{"rejected", targetKindHTTP, orchestrator.ReasonDownstreamRejected, func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, auditDownstreamMarker, http.StatusBadGateway)
		}},
		{"stream", targetKindHTTP, orchestrator.ReasonInvalidResult, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: " + auditDownstreamMarker + "\n\n"))
		}},
		{"orchestrator", targetKindToolOrchestrator, orchestrator.ReasonInvalidResult, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"error":"` + auditDownstreamMarker + `"}`))
		}},
		{"mcp", targetKindMCP, orchestrator.ReasonInvalidResult, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":2,"error":{"message":"` + auditDownstreamMarker + `"}}`))
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			event := proxyAuditEvent(t, test.kind, test.handler)
			if event.TargetKind != test.kind || event.Target != "http" || event.ErrorReason != test.reason || event.ExecutionMS == nil {
				t.Fatalf("%#v", event)
			}
			if test.reason != "" && event.ErrorStage != orchestrator.StageDownstream {
				t.Fatalf("%#v", event)
			}
		})
	}
}

func TestProxyErrorsCarryControlledReasons(t *testing.T) {
	x, e := NewProxyExecutor(map[string]Target{})
	if e != nil {
		t.Fatal(e)
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	if _, _, e = x.do(t.Context(), testSubject, Target{Kind: targetKindHTTP, URL: closed.URL}, "", "", http.MethodPost, nil); orchestrator.AuditReason(e) != "unavailable" || strings.Contains(e.Error(), closed.URL) {
		t.Fatal(e)
	}
	if _, e = decodeMCPToolResult([]byte(`{"error":{}}`)); orchestrator.AuditReason(e) != orchestrator.ReasonDownstreamRejected {
		t.Fatal(e)
	}
	if _, e = decodeMCPToolResult([]byte(`{"result":{"isError":true}}`)); orchestrator.AuditReason(e) != reasonInternalForTest {
		t.Fatal(e)
	}
	if kind := x.TargetKind("missing"); kind != "" {
		t.Fatal(kind)
	}
}

const reasonInternalForTest = "internal"

func TestCLIAuditReportsTargetAndFailureStage(t *testing.T) {
	cases := []struct {
		name, stage string
		status      int
		argv        string
	}{
		{"ok", "", 201, `{"argv":["echo","` + auditArgumentMarker + `"]}`},
		{"validation", orchestrator.StageValidation, 201, `{"argv":["/bin/sh","` + auditArgumentMarker + `"]}`},
		{"dispatch", orchestrator.StageDispatch, 403, `{"argv":["echo","` + auditArgumentMarker + `"]}`},
	}
	for _, test := range cases {
		var events []CLIEvent
		k := fakeCLI(func(r *http.Request) (int, string, error) {
			switch r.Method {
			case "POST":
				return test.status, `{}`, nil
			case "GET":
				return 200, completedPod, nil
			}
			return 200, `{}`, nil
		})
		k.Audit = func(e CLIEvent) { events = append(events, e) }
		_, e := k.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "cli", RemoteName: "approved"}, json.RawMessage(test.argv), "")
		event := events[0]
		if (e == nil) != (test.stage == "") || event.Target != "cli" || event.ErrorStage != test.stage || (test.stage != "" && event.ErrorReason == "") || k.TargetKind("any") != "cli" {
			t.Fatalf("%s: %v %#v", test.name, e, event)
		}
		assertEventWithoutPayload(t, event, "token=secret")
	}
}

func TestCLIAuditReportsDownstreamAndCleanupStages(t *testing.T) {
	for _, test := range []struct {
		name, getBody, stage string
		deleteStatus         int
	}{
		{"downstream", `{"status":{"phase":"Failed"}}`, orchestrator.StageDownstream, 200},
		{"cleanup", completedPod, orchestrator.StageDispatch, 403},
	} {
		var events []CLIEvent
		k := fakeCLI(func(r *http.Request) (int, string, error) {
			switch r.Method {
			case "POST":
				return 201, `{}`, nil
			case "GET":
				return 200, test.getBody, nil
			}
			return test.deleteStatus, `{}`, nil
		})
		k.Audit = func(e CLIEvent) { events = append(events, e) }
		if _, e := k.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "cli", RemoteName: "approved"}, json.RawMessage(`{"argv":["echo"]}`), ""); e == nil || events[0].ErrorStage != test.stage || events[0].ErrorReason == "" {
			t.Fatalf("%s: %v %#v", test.name, e, events)
		}
	}
}
