package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func batchCalls(n int) []BatchCall {
	calls := make([]BatchCall, n)
	for i := range calls {
		calls[i] = BatchCall{fmt.Sprint(i), Call{ToolID: call.ToolID, Version: call.Version, Arguments: json.RawMessage(fmt.Sprintf(`{"message":"%d"}`, i))}}
	}
	return calls
}

func recordPeak(peak *atomic.Int32, current int32) {
	for old := peak.Load(); current > old; old = peak.Load() {
		if peak.CompareAndSwap(old, current) {
			return
		}
	}
}

func TestBatchCorrelationAndParallelism(t *testing.T) {
	started, release := make(chan struct{}, 2), make(chan struct{})
	var active, peak atomic.Int32
	c := fixture(t, nil, func(o *Options) {
		o.BatchParallelism = 2
		o.Executor = executeFunc(func(_ context.Context, s Subject, _ Definition, args json.RawMessage, _ string) (json.RawMessage, error) {
			if s != subject {
				return nil, errors.New("identity mismatch")
			}
			current := active.Add(1)
			defer active.Add(-1)
			recordPeak(&peak, current)
			started <- struct{}{}
			<-release
			return args, nil
		})
	})
	done := make(chan []BatchResult, 1)
	go func() { out, _ := c.ExecuteBatch(t.Context(), subject, batchCalls(2)); done <- out }()
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("parallel workers failed to start")
		}
	}
	close(release)
	out := <-done
	for i, result := range out {
		if result.Error != nil || result.CallID != fmt.Sprint(i) || string(result.Result) != fmt.Sprintf(`{"message":"%d"}`, i) {
			t.Fatalf("misrouted result: %+v", result)
		}
	}
	if peak.Load() != 2 || len(out) != 2 {
		t.Fatal("parallelism/correlation", peak.Load(), len(out))
	}
}

func TestBatchPartialFailureAndNoRetries(t *testing.T) {
	var dispatched atomic.Int32
	c := fixture(t, nil, func(o *Options) {
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			dispatched.Add(1)
			return nil, errors.New("private downstream detail")
		})
	})
	calls := batchCalls(3)
	calls[1].ToolID = "unbound"
	calls[2].Version = "stale"
	out, e := c.ExecuteBatch(t.Context(), subject, calls)
	if e != nil || len(out) != 3 || dispatched.Load() != 1 {
		t.Fatal(out, e, dispatched.Load())
	}
	for i, code := range []string{"execution_failed", "forbidden", "version_conflict"} {
		if out[i].Error.Code != code || strings.Contains(out[i].Error.Message, "private") {
			t.Fatal(out[i])
		}
	}
}

func TestBatchRejectsBeforeDispatch(t *testing.T) {
	c := fixture(t, nil, nil)
	cases := [][]BatchCall{nil, batchCalls(MaxBatchCalls + 1), {{"", call}}, {{"same", call}, {"same", call}}, {{strings.Repeat("x", 129), call}}}
	oversized := batchCalls(5)
	for i := range oversized {
		oversized[i].Arguments = json.RawMessage(strings.Repeat(" ", MaxArgumentBytes))
	}
	cases = append(cases, oversized)
	for _, calls := range cases {
		if _, e := c.ExecuteBatch(t.Context(), subject, calls); e == nil {
			t.Fatal("invalid batch admitted")
		}
	}
	if _, e := c.ExecuteBatch(t.Context(), Subject{}, batchCalls(1)); Code(e) != "unauthorized" {
		t.Fatal(e)
	}
	if n, _ := c.Stats(); n != 0 {
		t.Fatal("invalid batch dispatched", n)
	}
	for _, parallel := range []int{-1, MaxBatchParallelism + 1} {
		if _, e := New(Options{Registry: &fakeRegistry{}, Executor: c.options.Executor, BatchParallelism: parallel}); e == nil {
			t.Fatal("unbounded parallelism accepted")
		}
	}
}

func TestBatchCancellationAndRecovery(t *testing.T) {
	var dispatched atomic.Int32
	c := fixture(t, nil, func(o *Options) {
		o.Timeout = 20 * time.Millisecond
		o.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
			dispatched.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		})
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	out, e := c.ExecuteBatch(ctx, subject, batchCalls(16))
	if e != nil || dispatched.Load() != 0 {
		t.Fatal(e, dispatched.Load())
	}
	for _, item := range out {
		if item.Error.Code != "timeout" {
			t.Fatal(item)
		}
	}
	out, e = c.ExecuteBatch(t.Context(), subject, batchCalls(16))
	if e != nil || len(out) != 16 || len(c.slots) != 0 || len(c.pending) != 0 {
		t.Fatal("capacity leaked", e)
	}
}

func TestBatchHTTPBoundary(t *testing.T) {
	s, _ := serverFixture(t)
	for _, body := range []string{`{`, `{"calls":[]}`, `{"calls":[{"call_id":"x","tool_id":"id-a","version":"1","arguments":{},"actor_id":"victim"}]}`, `{"calls":[]} {}`} {
		if w := request(s, "POST", "/v1/execute-batch", body); w.Code == 200 {
			t.Fatal("invalid/spoofed batch accepted", w.Body.String())
		}
	}
	b, _ := json.Marshal(map[string]any{"calls": batchCalls(3)})
	w := request(s, "POST", "/v1/execute-batch", string(b))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"call_id":"2"`) {
		t.Fatal(w.Code, w.Body.String())
	}
}
