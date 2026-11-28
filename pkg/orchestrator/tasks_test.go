package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func taskPolicy() TaskPolicy {
	return TaskPolicy{AllowedAgents: []string{"child", "grandchild"}, MaxTasks: 8, MaxDepth: 2, MaxCalls: 8, Parallelism: 2, Timeout: time.Second}
}

func beginTask(t *testing.T, c *Core, p TaskPolicy) *Task {
	t.Helper()
	task, e := c.BeginTask(t.Context(), subject, p)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(task.Cancel)
	return task
}

func delegateTask(t *testing.T, parent *Task, agent string) *Task {
	t.Helper()
	child, e := parent.Delegate(agent, []string{call.ToolID}, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(child.Cancel)
	return child
}

func taskCall(t *testing.T, task *Task) *TaskFuture {
	t.Helper()
	future, e := task.Start(call)
	if e != nil {
		t.Fatal(e)
	}
	return future
}

func taskCore(t *testing.T, change func(*Options)) *Core {
	return fixture(t, nil, func(o *Options) {
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return nil })
		if change != nil {
			change(o)
		}
	})
}

func TestNestedTasksNarrowPermissionsAndCorrelate(t *testing.T) {
	var chain []Subject
	c := taskCore(t, func(o *Options) {
		o.Executor = executeFunc(func(ctx context.Context, s Subject, _ Definition, args json.RawMessage, _ string) (json.RawMessage, error) {
			chain = DelegationSubjects(ctx)
			if s.TenantID != subject.TenantID || s.ActorID != subject.ActorID || s.SessionID != subject.SessionID || s.AgentID != "grandchild" {
				return nil, errors.New("ownership changed")
			}
			return args, nil
		})
	})
	p := taskPolicy()
	root := beginTask(t, c, p)
	p.AllowedAgents[0] = "mutated"
	child := delegateTask(t, root, "child")
	grandchild := delegateTask(t, child, "grandchild")
	f := taskCall(t, grandchild)
	out, e := f.Wait(t.Context())
	if e != nil || string(out) != string(call.Arguments) || len(chain) != 3 || chain[0] != subject {
		t.Fatal(string(out), e, chain)
	}
	out[0] = 'x'
	second, e := f.Wait(t.Context())
	if e != nil || second[0] != '{' {
		t.Fatal("result alias escaped", e)
	}
	if _, e = grandchild.Delegate("child", []string{call.ToolID}, time.Second); Code(e) != "limit_exceeded" {
		t.Fatal(e)
	}
	if _, e = child.Delegate("child", []string{"not-parent-tool"}, time.Second); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	if _, e = child.Delegate("child", []string{call.ToolID, call.ToolID}, time.Second); Code(e) != "forbidden" {
		t.Fatal(e)
	}
}

func TestTaskPolicyEnvelope(t *testing.T) {
	c := taskCore(t, nil)
	cases := []TaskPolicy{{}, taskPolicy(), taskPolicy(), taskPolicy(), taskPolicy(), taskPolicy(), taskPolicy(), taskPolicy()}
	cases[1].MaxTasks = MaxTaskScopes + 1
	cases[2].MaxDepth = MaxTaskDepth + 1
	cases[3].MaxCalls = MaxTaskCalls + 1
	cases[4].Parallelism = MaxBatchParallelism + 1
	cases[5].Timeout = 121 * time.Second
	cases[6].AllowedAgents = make([]string, MaxTaskScopes+1)
	cases[7].AllowedAgents = []string{""}
	for _, p := range cases {
		if _, e := c.BeginTask(t.Context(), subject, p); e == nil {
			t.Fatal("unsafe policy accepted")
		}
	}
	if _, e := c.BeginTask(t.Context(), Subject{}, taskPolicy()); Code(e) != "unauthorized" {
		t.Fatal(e)
	}
	root := beginTask(t, c, taskPolicy())
	if _, e := root.Delegate("unapproved", []string{call.ToolID}, time.Second); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	if _, e := root.Delegate("child", nil, time.Second); Code(e) != "limit_exceeded" {
		t.Fatal(e)
	}
	if _, e := root.Delegate("child", []string{call.ToolID}, 2*time.Second); Code(e) != "limit_exceeded" {
		t.Fatal(e)
	}
	root.Cancel()
	if _, e := root.Delegate("child", []string{call.ToolID}, time.Second); Code(e) != "timeout" {
		t.Fatal(e)
	}
	if _, e := root.Start(call); Code(e) != "timeout" {
		t.Fatal(e)
	}
}

func TestTaskBudgetsCannotBeReplenished(t *testing.T) {
	c := taskCore(t, nil)
	p := taskPolicy()
	p.MaxTasks, p.MaxCalls = 2, 1
	root := beginTask(t, c, p)
	child := delegateTask(t, root, "child")
	child.Cancel()
	if _, e := root.Delegate("child", []string{call.ToolID}, time.Second); Code(e) != "limit_exceeded" {
		t.Fatal(e)
	}
	f := taskCall(t, root)
	if _, e := f.Wait(t.Context()); e != nil {
		t.Fatal(e)
	}
	if _, e := root.Start(call); Code(e) != "limit_exceeded" {
		t.Fatal(e)
	}
	oversized := call
	oversized.Arguments = make([]byte, MaxArgumentBytes+1)
	if _, e := root.Start(oversized); Code(e) != "limit_exceeded" {
		t.Fatal(e)
	}
	if len(c.taskWorkers) != 0 || len(root.budget.workers) != 0 {
		t.Fatal("reservation leaked")
	}
}

func TestTaskFailureAndChildCancellationDoNotCancelParent(t *testing.T) {
	c := taskCore(t, func(o *Options) {
		o.Executor = executeFunc(func(_ context.Context, s Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
			if s.AgentID == "child" {
				return nil, errors.New("failed")
			}
			return json.RawMessage(`{"parent":"healthy"}`), nil
		})
	})
	root := beginTask(t, c, taskPolicy())
	child := delegateTask(t, root, "child")
	if _, e := taskCall(t, child).Wait(t.Context()); Code(e) != "execution_failed" {
		t.Fatal(e)
	}
	child.Cancel()
	if _, e := taskCall(t, root).Wait(t.Context()); e != nil {
		t.Fatal("child canceled parent", e)
	}
}

func TestTaskNonCooperativeExecutorCannotHoldParentWaitOrGrowWorkers(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	c := taskCore(t, func(o *Options) {
		o.Concurrency = 1
		o.Timeout = 30 * time.Millisecond
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			started <- struct{}{}
			<-release
			return json.RawMessage(`{}`), nil
		})
	})
	root := beginTask(t, c, taskPolicy())
	f := taskCall(t, root)
	<-started
	if _, e := f.Wait(t.Context()); Code(e) != "timeout" {
		t.Fatal(e)
	}
	if len(c.taskWorkers) != 1 {
		t.Fatal("abandoned executor lost reservation")
	}
	if _, e := root.Start(call); Code(e) != "overloaded" {
		t.Fatal("global worker limit bypassed", e)
	}
	close(release)
	select {
	case <-f.done:
	case <-time.After(time.Second):
		t.Fatal("executor failed to drain")
	}
	if len(c.taskWorkers) != 0 {
		t.Fatal("worker did not recover")
	}
	if _, e := f.Wait(t.Context()); Code(e) != "timeout" {
		t.Fatal("late output accepted", e)
	}
}

func TestTaskPlanParallelismAndCanceledWait(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	c := taskCore(t, func(o *Options) {
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			started <- struct{}{}
			<-release
			return json.RawMessage(`{}`), nil
		})
	})
	p := taskPolicy()
	p.Parallelism = 1
	root := beginTask(t, c, p)
	f := taskCall(t, root)
	<-started
	if _, e := root.Start(call); Code(e) != "overloaded" {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := f.Wait(ctx); Code(e) != "timeout" {
		t.Fatal(e)
	}
	close(release)
	if _, e := f.Wait(t.Context()); e != nil {
		t.Fatal(e)
	}
	if _, e := f.completedOrTimeout("unused"); e != nil {
		t.Fatal(e)
	}
}

func TestTaskCapabilityCannotChangeOwner(t *testing.T) {
	c := taskCore(t, nil)
	root := beginTask(t, c, taskPolicy())
	ctx := context.WithValue(t.Context(), taskContextKey{}, root)
	other := subject
	other.ActorID = "victim"
	if e := authorizeTask(ctx, c, other, call.ToolID); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	if e := authorizeTask(ctx, taskCore(t, nil), subject, call.ToolID); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	if e := authorizeTask(ctx, c, subject, "not-bound"); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	if _, e := c.Execute(ctx, other, call); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	if e := authorizeTask(t.Context(), c, subject, call.ToolID); e != nil {
		t.Fatal(e)
	}
	if DelegationSubjects(t.Context()) != nil {
		t.Fatal("unexpected delegation")
	}
}

func TestTaskAtomicSharedBudget(t *testing.T) {
	var counter, accepted atomic.Int64
	var group sync.WaitGroup
	for range 256 {
		group.Go(func() {
			if reserveTaskBudget(&counter, 32) {
				accepted.Add(1)
			}
		})
	}
	group.Wait()
	if accepted.Load() != 32 || counter.Load() != 32 {
		t.Fatal("budget race", accepted.Load(), counter.Load())
	}
}
