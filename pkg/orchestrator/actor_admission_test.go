package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var otherActor = Subject{"tenant-a", "user-b", "product-a", "chat-b"}

// blockingCore runs every call until release is closed and counts calls that
// are executing at the same time for each actor.
func blockingCore(t *testing.T, change func(*Options)) (*Core, chan struct{}, func(string) int32) {
	release := make(chan struct{})
	var mu sync.Mutex
	active, peak := map[string]int32{}, map[string]int32{}
	c := taskCore(t, func(o *Options) {
		o.Executor = executeFunc(func(ctx context.Context, s Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
			mu.Lock()
			active[s.ActorID]++
			peak[s.ActorID] = max(peak[s.ActorID], active[s.ActorID])
			mu.Unlock()
			defer func() { mu.Lock(); active[s.ActorID]--; mu.Unlock() }()
			select {
			case <-release:
				return json.RawMessage(`{"ok":true}`), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		if change != nil {
			change(o)
		}
	})
	return c, release, func(actor string) int32 { mu.Lock(); defer mu.Unlock(); return peak[actor] }
}

func eventually(condition func() bool) bool {
	for deadline := time.Now().Add(2 * time.Second); !condition(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	if !eventually(condition) {
		t.Fatal("condition not reached")
	}
}

func TestPerActorConcurrencyDefaultsAndEnvelope(t *testing.T) {
	executor := fixture(t, nil, nil).options.Executor
	for concurrency, want := range map[int]int{1: 1, 3: 1, 8: 2, 20: 5, 64: 16} {
		c, e := New(Options{Registry: &fakeRegistry{}, Executor: executor, Concurrency: concurrency, QueueSize: max(64, concurrency)})
		if e != nil || c.options.PerActorConcurrency != want {
			t.Fatal(concurrency, want, e)
		}
	}
	for _, o := range []Options{{Concurrency: 8, PerActorConcurrency: -1}, {Concurrency: 2, PerActorConcurrency: 3}, {Concurrency: 64, PerActorConcurrency: MaxPerActorConcurrency + 1}} {
		o.Registry, o.Executor = &fakeRegistry{}, executor
		if _, e := New(o); e == nil {
			t.Fatal("per-actor concurrency outside envelope accepted", o.PerActorConcurrency)
		}
	}
	c := fixture(t, nil, func(o *Options) { o.Concurrency, o.QueueSize, o.PerActorConcurrency = 8, 64, 8 })
	if c.actors.running != 8 || c.actors.admitted != 64 {
		t.Fatal("explicit per-actor share", c.actors.running, c.actors.admitted)
	}
	c = fixture(t, nil, nil)
	if c.actors.running != 2 || c.actors.admitted != 16 {
		t.Fatal("default per-actor share", c.actors.running, c.actors.admitted)
	}
}

func TestOneActorCannotOccupyEveryReplicaSlot(t *testing.T) {
	c, release, _ := blockingCore(t, func(o *Options) { o.QueueTimeout = 20 * time.Millisecond })
	var group sync.WaitGroup
	for range 2 {
		group.Go(func() {
			if _, e := c.Execute(t.Context(), subject, call); e != nil {
				t.Error(e)
			}
		})
	}
	waitFor(t, func() bool { return len(c.slots) == 2 })
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "overloaded" || !strings.Contains(e.Error(), "per-user") {
		t.Fatal("actor exceeded per-replica share", e)
	}
	other := make(chan error, 1)
	go func() { _, e := c.Execute(t.Context(), otherActor, call); other <- e }()
	waitFor(t, func() bool { return len(c.slots) == 3 })
	if c.actors.size() != 2 {
		t.Fatal("actor entries", c.actors.size())
	}
	close(release)
	group.Wait()
	if e := <-other; e != nil {
		t.Fatal(e)
	}
	if c.actors.size() != 0 || len(c.slots) != 0 || len(c.pending) != 0 {
		t.Fatal("admission state leaked", c.actors.size(), len(c.slots), len(c.pending))
	}
}

func TestActorQueueShareIsBoundedAndKeyedByTenant(t *testing.T) {
	c, release, _ := blockingCore(t, func(o *Options) {
		o.Concurrency, o.QueueSize, o.PerActorConcurrency, o.QueueTimeout = 4, 4, 1, 2*time.Second
	})
	done := make(chan error, 1)
	go func() { _, e := c.Execute(t.Context(), subject, call); done <- e }()
	waitFor(t, func() bool { return len(c.slots) == 1 })
	started := time.Now()
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "overloaded" || !strings.Contains(e.Error(), "share exhausted") || time.Since(started) > time.Second {
		t.Fatal("queued work beyond actor share was admitted", e)
	}
	sameActorOtherTenant := subject
	sameActorOtherTenant.TenantID = "tenant-b"
	other := make(chan error, 1)
	go func() { _, e := c.Execute(t.Context(), sameActorOtherTenant, call); other <- e }()
	waitFor(t, func() bool { return len(c.slots) == 2 })
	close(release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if e := <-other; e != nil {
		t.Fatal(e)
	}
	if c.actors.size() != 0 || len(c.pending) != 0 {
		t.Fatal("admission state leaked")
	}
}

func TestActorAdmissionReleasesOnEveryWaitFailure(t *testing.T) {
	c := fixture(t, nil, func(o *Options) { o.Concurrency, o.PerActorConcurrency, o.QueueTimeout = 2, 1, 2*time.Second })
	held, e := c.admit(t.Context(), subject)
	if e != nil {
		t.Fatal(e)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e = c.admit(canceled, subject); Code(e) != "timeout" {
		t.Fatal("canceled wait for actor share", e)
	}
	held()
	c.slots <- struct{}{}
	c.slots <- struct{}{}
	short, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stop()
	if _, e = c.admit(short, subject); Code(e) != "timeout" {
		t.Fatal("deadline while waiting for a global slot", e)
	}
	c.options.QueueTimeout = 10 * time.Millisecond
	if _, e = c.admit(t.Context(), subject); Code(e) != "overloaded" || !strings.Contains(e.Error(), "queue deadline") {
		t.Fatal("global slot wait", e)
	}
	<-c.slots
	<-c.slots
	if c.actors.size() != 0 || len(c.pending) != 0 || len(c.slots) != 0 {
		t.Fatal("admission state leaked", c.actors.size(), len(c.pending))
	}
}

func TestBatchAndTaskPlanShareThePerActorCap(t *testing.T) {
	c, release, peak := blockingCore(t, func(o *Options) { o.QueueTimeout = 2 * time.Second })
	go func() {
		eventually(func() bool { return len(c.slots) == 2 })
		time.Sleep(20 * time.Millisecond)
		close(release)
	}()
	results, e := c.ExecuteBatch(t.Context(), subject, batchCalls(MaxBatchParallelism))
	if e != nil || peak(subject.ActorID) != 2 {
		t.Fatal("batch exceeded actor cap", e, peak(subject.ActorID))
	}
	for _, result := range results {
		if result.Error != nil {
			t.Fatal(result.Error)
		}
	}

	c, release, peak = blockingCore(t, func(o *Options) { o.QueueTimeout = 20 * time.Millisecond })
	plan := TaskPlan{Nodes: []PlanNode{{ID: "child", AgentID: "child", ToolIDs: []string{call.ToolID}, TimeoutMS: 1000}}}
	for i := range 4 {
		plan.Calls = append(plan.Calls, BatchCall{CallID: fmt.Sprint("root-", i), Call: call})
		plan.Nodes[0].Calls = append(plan.Nodes[0].Calls, BatchCall{CallID: fmt.Sprint("child-", i), Call: call})
	}
	policy := taskPolicy()
	policy.Parallelism = MaxBatchParallelism
	var rejected atomic.Int32
	go func() {
		eventually(func() bool { return len(c.slots) == 2 })
		time.Sleep(100 * time.Millisecond)
		close(release)
	}()
	planResults, e := c.ExecutePlan(t.Context(), subject, plan, policy)
	for _, result := range planResults {
		if result.Error != nil && result.Error.Code == "overloaded" {
			rejected.Add(1)
		}
	}
	if e != nil || peak(subject.ActorID) != 2 || rejected.Load() == 0 || c.actors.size() != 0 {
		t.Fatal("task plan bypassed actor cap", e, peak(subject.ActorID), rejected.Load())
	}
}
