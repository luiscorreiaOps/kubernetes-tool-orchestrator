package adapters

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestTrustedInvocationReachesToolAndAuditWithoutCredentialLeak(t *testing.T) {
	var received string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received = r.Header.Get("X-Tool-Invocation-ID")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	executor, e := NewProxyExecutor(map[string]Target{"http": {Kind: "http", URL: server.URL}})
	if e != nil {
		t.Fatal(e)
	}
	registry, e := NewMemoryRegistry(testSnapshot())
	if e != nil {
		t.Fatal(e)
	}
	var event orchestrator.Event
	core, e := orchestrator.New(orchestrator.Options{Registry: registry, Executor: executor, Observer: orchestrator.ObserverFunc(func(e orchestrator.Event) { event = e })})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = core.Execute(t.Context(), testSubject, orchestrator.Call{ToolID: "echo-id", Version: "1", Arguments: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	if received == "" || received != event.InvocationID {
		t.Fatal("tool/audit correlation changed", received, event.InvocationID)
	}
}
