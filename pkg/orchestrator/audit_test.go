package orchestrator

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestTaskAuditCorrelatesVerifiedOwnershipWithoutPayloads(t *testing.T) {
	var event Event
	c := taskCore(t, func(o *Options) { o.Observer = ObserverFunc(func(e Event) { event = e }) })
	root := beginTask(t, c, taskPolicy())
	child := delegateTask(t, root, "child")
	future := taskCall(t, child)
	if _, e := future.Wait(t.Context()); e != nil {
		t.Fatal(e)
	}
	if event.InvocationID != future.InvocationID() || event.TaskID != child.ID() || event.ParentTaskID != root.ID() || event.ActorID != subject.ActorID || event.SessionID != subject.SessionID || event.AgentID != "child" || event.Version != call.Version || event.Timestamp.IsZero() {
		t.Fatal("audit correlation/ownership missing", event)
	}
	encoded, _ := json.Marshal(event)
	for _, excluded := range []string{"arguments", "hello", "stdout", "credential", "workspace"} {
		if strings.Contains(string(encoded), excluded) {
			t.Fatal("audit collected payload", string(encoded))
		}
	}
}

func TestBatchAuditCorrelatesEachInvocation(t *testing.T) {
	var lock sync.Mutex
	events := map[string]Event{}
	c := fixture(t, nil, func(o *Options) {
		o.Observer = ObserverFunc(func(e Event) { lock.Lock(); defer lock.Unlock(); events[e.InvocationID] = e })
	})
	out, e := c.ExecuteBatch(t.Context(), subject, batchCalls(16))
	if e != nil || len(events) != 16 {
		t.Fatal("invocation audit lost or mixed", e, len(events))
	}
	for _, result := range out {
		if event, ok := events[result.InvocationID]; !ok || event.Outcome != "ok" || event.ToolID != call.ToolID {
			t.Fatal("missing result-to-audit correlation", result)
		}
	}
}

func TestInboundCorrelationCannotChooseOrchestratorInvocation(t *testing.T) {
	s, _ := serverFixture(t)
	r := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(`{"tool_id":"id-a","version":"1","arguments":{"message":"hello"}}`))
	r.Header.Set("X-Tool-Invocation-ID", "attacker-controlled")
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if id := w.Header().Get("X-Tool-Invocation-ID"); w.Code != 200 || id == "" || id == "attacker-controlled" {
		t.Fatal("untrusted invocation correlation accepted", w.Code, id)
	}
	if InvocationID(context.Background()) != "" {
		t.Fatal("context-free invocation invented")
	}
}
