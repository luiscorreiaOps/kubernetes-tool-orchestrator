package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBatchEventsCompleteFastItemBeforeSlowAndProtectResults(t *testing.T) {
	slowRelease := make(chan struct{})
	seen := map[string]Event{}
	var mu sync.Mutex
	c := fixture(t, nil, func(o *Options) {
		o.BatchParallelism = 2
		o.PerActorConcurrency = 2
		o.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, args json.RawMessage, _ string) (json.RawMessage, error) {
			if strings.Contains(string(args), `"slow"`) {
				select {
				case <-slowRelease:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return json.RawMessage(`{"password":"synthetic-sensitive-value","ok":true}`), nil
		})
		o.Observer = ObserverFunc(func(e Event) { mu.Lock(); defer mu.Unlock(); seen[e.InvocationID] = e })
	})
	defer c.Close()
	calls := batchCalls(2)
	calls[0].Arguments = json.RawMessage(`{"message":"slow"}`)
	calls[1].Arguments = json.RawMessage(`{"message":"fast"}`)
	events := []BatchEvent{}
	ids := map[string]string{}
	err := c.ExecuteBatchEvents(t.Context(), subject, calls, func(_ context.Context, e BatchEvent) error {
		events = append(events, e)
		switch e.Type {
		case "start":
			if len(e.Calls) != 2 || e.BatchID == "" {
				t.Fatal(e)
			}
			for _, call := range e.Calls {
				ids[call.CallID] = call.InvocationID
			}
			// Consumer-owned start metadata cannot change the retained invocation IDs.
			e.Calls[0].InvocationID = "consumer-mutated"
		case "result":
			if len(events) == 2 {
				if e.Item.CallID != calls[1].CallID {
					t.Fatal("slow item blocked fast completion")
				}
				close(slowRelease)
			}
			if strings.Contains(string(e.Item.Result), "synthetic-sensitive-value") || e.Item.InvocationID != ids[e.Item.CallID] {
				t.Fatal("unprotected or mixed result", e)
			}
		}
		return nil
	})
	if err != nil || len(events) != 4 || events[3].Type != "end" || events[3].Completed != 2 {
		t.Fatal(events, err)
	}
	for _, id := range ids {
		if seen[id].BatchID != events[0].BatchID {
			t.Fatal("audit lost batch correlation", seen[id])
		}
	}
}

func TestBatchEventsPreflightCannotDispatchOrConsumeGuard(t *testing.T) {
	for _, bad := range []string{"identity", "receiver", "empty", "duplicate", "tool", "version", "arguments", "policy", "canceled"} {
		t.Run(bad, func(t *testing.T) {
			calls := batchCalls(2)
			s := subject
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			receiver := func(context.Context, BatchEvent) error { t.Fatal("preflight failure emitted an event"); return nil }
			c := fixture(t, nil, func(o *Options) {
				o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
					t.Fatal("preflight consumed approval")
					return time.Time{}, nil
				})
				o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
					t.Fatal("preflight failure dispatched")
					return nil, nil
				})
				if bad == "policy" {
					o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error {
						return errors.New("private policy detail")
					})
				}
			})
			defer c.Close()
			switch bad {
			case "identity":
				s = Subject{}
			case "receiver":
				receiver = nil
			case "empty":
				calls = nil
			case "duplicate":
				calls[1].CallID = calls[0].CallID
			case "tool":
				calls[1].ToolID = ""
			case "version":
				calls[1].Version = "changed"
			case "arguments":
				calls[1].Arguments = json.RawMessage(`{}`)
			case "canceled":
				cancel()
			}
			if err := c.ExecuteBatchEvents(ctx, s, calls, receiver); err == nil || strings.Contains(err.Error(), "private policy detail") {
				t.Fatal(err)
			}
		})
	}
}

func TestBatchEventsFailuresRemainPerItemAndAreNeverRetried(t *testing.T) {
	executed := 0
	guarded := 0
	c := fixture(t, nil, func(o *Options) {
		o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
			guarded++
			return time.Now().Add(time.Second), nil
		})
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			executed++
			return nil, errors.New("private executor detail")
		})
		o.BatchParallelism = 1
	})
	defer c.Close()
	results := 0
	err := c.ExecuteBatchEvents(t.Context(), subject, batchCalls(2), func(_ context.Context, e BatchEvent) error {
		if e.Type == "result" {
			results++
			if e.Item.Error == nil || e.Item.Error.Code != "execution_failed" || strings.Contains(e.Item.Error.Message, "private executor detail") {
				t.Fatal(e)
			}
		}
		return nil
	})
	if err != nil || results != 2 || executed != 2 || guarded != 2 {
		t.Fatal(err, results, executed, guarded)
	}
}

func TestBatchEventReceiverFailureCancelsRunningCalls(t *testing.T) {
	for _, at := range []string{"start", "result", "end"} {
		t.Run(at, func(t *testing.T) {
			c := fixture(t, nil, func(o *Options) { o.BatchParallelism = 1 })
			defer c.Close()
			marker := errors.New("receiver disconnected")
			emitted := 0
			err := c.ExecuteBatchEvents(t.Context(), subject, batchCalls(1), func(_ context.Context, e BatchEvent) error {
				emitted++
				if e.Type == at {
					return marker
				}
				return nil
			})
			if !errors.Is(err, marker) || emitted > 3 {
				t.Fatal(err, emitted)
			}
		})
	}
}

func TestBatchEventsCancellationAndDeadlineDoNotEmitEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := fixture(t, nil, nil)
	defer c.Close()
	if err := c.ExecuteBatchEvents(ctx, subject, batchCalls(1), func(_ context.Context, e BatchEvent) error { cancel(); return nil }); Code(err) != codeTimeout {
		t.Fatal(err)
	}
	// Cancel while a cooperative executor is running. The emitter receives the
	// internal deadline too, so a Go consumer can bound its own backpressure.
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	stopped := make(chan struct{})
	c2 := fixture(t, nil, func(o *Options) {
		o.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
			close(started)
			<-ctx.Done()
			close(stopped)
			return nil, ctx.Err()
		})
	})
	defer c2.Close()
	done := make(chan error, 1)
	go func() {
		done <- c2.ExecuteBatchEvents(ctx, subject, batchCalls(1), func(ctx context.Context, e BatchEvent) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("missing emitter deadline")
			}
			if e.Type == "end" {
				t.Error("canceled batch emitted completion")
			}
			return nil
		})
	}()
	<-started
	cancel()
	if err := <-done; Code(err) != codeTimeout {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("executor did not receive cancellation")
	}
}

func TestBatchEventsCancellationAtPolicyAndFinalDelivery(t *testing.T) {
	for _, at := range []string{"policy", "last-result"} {
		ctx, cancel := context.WithCancel(t.Context())
		c := fixture(t, nil, func(o *Options) {
			if at == "policy" {
				o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { cancel(); return nil })
			}
		})
		emitted := []string{}
		err := c.ExecuteBatchEvents(ctx, subject, batchCalls(1), func(_ context.Context, e BatchEvent) error {
			emitted = append(emitted, e.Type)
			if e.Type == "result" {
				cancel()
			}
			if e.Type == "end" {
				t.Fatal("completion emitted after cancellation")
			}
			return nil
		})
		if Code(err) != codeTimeout || at == "policy" && len(emitted) != 0 {
			t.Fatal(at, err, emitted)
		}
		cancel()
		c.Close()
	}
}

func TestBatchEventWorkerStopsBeforeDispatchAndDuringBackpressure(t *testing.T) {
	for _, before := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		executions := 0
		c := fixture(t, nil, func(o *Options) {
			o.Observer = ObserverFunc(func(Event) { cancel() })
			o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
				executions++
				return json.RawMessage(`{}`), nil
			})
		})
		invocation, id := newInvocation(ctx)
		prepared := []batchEventCall{{call: batchCalls(1)[0], ctx: invocation, id: id}}
		jobs := make(chan int, 1)
		jobs <- 0
		close(jobs)
		if before {
			cancel()
		}
		c.runBatchEventWorker(ctx, subject, prepared, jobs, make(chan BatchResult))
		if before && executions != 0 || !before && executions != 1 {
			t.Fatal(before, executions)
		}
		cancel()
		c.Close()
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := emitBatchEventResult(ctx, func(context.Context, BatchEvent) error { t.Fatal("canceled result delivered"); return nil }, BatchEvent{}); Code(err) != codeTimeout {
		t.Fatal(err)
	}
}

func TestBatchEventsReauthorizeAfterStartAndReportDispatchDenial(t *testing.T) {
	for _, denyAt := range []string{"policy", "dispatch"} {
		started := false
		c := fixture(t, nil, func(o *Options) {
			o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error {
				if started && denyAt == "policy" {
					return errors.New("private revoked policy")
				}
				return nil
			})
			o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
				if !started {
					t.Error("approval consumed before start")
				}
				return time.Time{}, fail(codeForbidden, "dispatch denied")
			})
			o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
				t.Error("denied invocation dispatched")
				return nil, nil
			})
		})
		results := 0
		err := c.ExecuteBatchEvents(t.Context(), subject, batchCalls(1), func(_ context.Context, event BatchEvent) error {
			if event.Type == "start" {
				started = true
			}
			if event.Type == "result" {
				results++
				if event.Item.Error == nil || event.Item.Error.Code != codeForbidden || strings.Contains(event.Item.Error.Message, "private") {
					t.Error(event)
				}
			}
			return nil
		})
		c.Close()
		if err != nil || results != 1 {
			t.Fatal(denyAt, err, results)
		}
	}
}
