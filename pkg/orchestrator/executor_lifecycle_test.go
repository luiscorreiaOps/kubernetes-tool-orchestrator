package orchestrator

import (
	"context"
	"encoding/json"
	"testing"
)

type closingExecutor struct {
	executeFunc
	closed bool
}

func (e *closingExecutor) Close() { e.closed = true }

func TestExecutorErrorsRemainControlledAndLifecycleCloses(t *testing.T) {
	for _, code := range []string{"forbidden", "unavailable", "limit_exceeded"} {
		executor := &closingExecutor{executeFunc: func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			return nil, fail(code, "sensitive backend details")
		}}
		core := fixture(t, nil, func(o *Options) { o.Executor = executor })
		if _, e := core.Execute(t.Context(), subject, call); Code(e) != code || e.Error() == "sensitive backend details" {
			t.Fatal(e)
		}
		core.Close()
		if !executor.closed {
			t.Fatal("executor not closed")
		}
	}
}

func TestClosedCoreRejectsDiscoveryAndExecution(t *testing.T) {
	core := fixture(t, nil, nil)
	core.Close()
	core.Close()
	if _, e := core.Index(t.Context(), subject); Code(e) != "unavailable" {
		t.Fatal("closed catalog served", e)
	}
	if _, e := core.Execute(t.Context(), subject, call); Code(e) != "unavailable" {
		t.Fatal("closed execution accepted", e)
	}
}
