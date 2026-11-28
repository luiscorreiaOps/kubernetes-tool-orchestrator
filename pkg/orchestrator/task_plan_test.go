package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func validPlan() TaskPlan {
	return TaskPlan{Calls: []BatchCall{{CallID: "root", Call: call}}, Nodes: []PlanNode{
		{ID: "child", AgentID: "child", ToolIDs: []string{call.ToolID}, TimeoutMS: 1000, Calls: []BatchCall{{CallID: "first", Call: call}}},
		{ID: "grandchild", ParentID: "child", AgentID: "grandchild", ToolIDs: []string{call.ToolID}, TimeoutMS: 1000, Calls: []BatchCall{{CallID: "second", Call: call}}},
	}}
}

func TestTaskPlanPreservesHierarchyAndCallCorrelation(t *testing.T) {
	c := taskCore(t, func(o *Options) {
		o.Executor = executeFunc(func(ctx context.Context, s Subject, _ Definition, args json.RawMessage, _ string) (json.RawMessage, error) {
			return json.Marshal(map[string]any{"agent": s.AgentID, "depth": len(DelegationSubjects(ctx)), "arguments": args})
		})
	})
	results, e := c.ExecutePlan(t.Context(), subject, validPlan(), taskPolicy())
	if e != nil || len(results) != 3 {
		t.Fatal(results, e)
	}
	ids := map[string]bool{}
	for i, result := range results {
		if result.Error != nil || result.TaskID == "" || result.InvocationID == "" || ids[result.InvocationID] {
			t.Fatal(result)
		}
		ids[result.InvocationID] = true
		var out struct {
			Agent string
			Depth int
		}
		if json.Unmarshal(result.Result, &out) != nil || out.Depth != i+1 {
			t.Fatal(string(result.Result))
		}
	}
	if results[0].CallID != "root" || results[1].NodeID != "child" || results[2].NodeID != "grandchild" {
		t.Fatal(results)
	}
}

func TestInvalidTaskPlanCannotExecutePartialSideEffects(t *testing.T) {
	var calls atomic.Int32
	c := taskCore(t, func(o *Options) {
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			calls.Add(1)
			return []byte(`{}`), nil
		})
	})
	for _, mutate := range []func(*TaskPlan){
		func(p *TaskPlan) { p.Nodes[1].ParentID = "missing" },
		func(p *TaskPlan) { p.Nodes[0].AgentID = "unapproved" },
		func(p *TaskPlan) { p.Nodes[1].ID = p.Nodes[0].ID },
		func(p *TaskPlan) { p.Nodes[0].ToolIDs = []string{"unbound"} },
		func(p *TaskPlan) { p.Nodes[0].Calls[0].CallID = "root" },
		func(p *TaskPlan) { p.Nodes[0].TimeoutMS = 0 },
		func(p *TaskPlan) { p.Nodes = make([]PlanNode, MaxTaskScopes) },
		func(p *TaskPlan) { p.Calls = make([]BatchCall, MaxTaskCalls+1) },
		func(p *TaskPlan) { p.Calls[0].Arguments = make([]byte, MaxArgumentBytes+1) },
		func(p *TaskPlan) { p.Calls = nil; p.Nodes = nil },
	} {
		p := validPlan()
		mutate(&p)
		if _, e := c.ExecutePlan(t.Context(), subject, p, taskPolicy()); e == nil {
			t.Fatal("invalid plan accepted")
		}
	}
	p := taskPolicy()
	p.MaxCalls = 1
	if _, e := c.ExecutePlan(t.Context(), subject, validPlan(), p); e == nil {
		t.Fatal("shared calls exceeded")
	}
	p.MaxCalls = 0
	if _, e := c.ExecutePlan(t.Context(), subject, validPlan(), p); e == nil {
		t.Fatal("invalid policy")
	}
	plan := validPlan()
	plan.Nodes = nil
	plan.Calls = nil
	for i := range 5 {
		plan.Calls = append(plan.Calls, BatchCall{CallID: strings.Repeat("x", i+1), Call: Call{Arguments: make([]byte, MaxArgumentBytes)}})
	}
	if e := validatePlan(plan); e == nil {
		t.Fatal("aggregate arguments exceeded")
	}
	if calls.Load() != 0 {
		t.Fatal("failed plan caused side effect")
	}
}

func TestTaskPlanIndependentFailureAndNonCooperativeExecutor(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	c := taskCore(t, func(o *Options) {
		o.Timeout = 20 * time.Millisecond
		o.Executor = executeFunc(func(_ context.Context, s Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
			if s.AgentID == "child" {
				<-release
			}
			if s.AgentID == "grandchild" {
				return nil, errors.New("failed")
			}
			return []byte(`{"ok":true}`), nil
		})
	})
	start := time.Now()
	results, e := c.ExecutePlan(t.Context(), subject, validPlan(), taskPolicy())
	if e != nil || len(results) != 3 || time.Since(start) > time.Second {
		t.Fatal(results, e)
	}
	if results[0].Error != nil || results[1].Error == nil || results[2].Error == nil {
		t.Fatal(results)
	}
}

type planPolicyFunc func(context.Context, Subject) (TaskPolicy, error)

func (f planPolicyFunc) ResolveTaskPolicy(ctx context.Context, s Subject) (TaskPolicy, error) {
	return f(ctx, s)
}

func TestTaskPlanHTTPIsOptionalAndUsesPrivatePolicy(t *testing.T) {
	c := taskCore(t, nil)
	s := &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	raw, _ := json.Marshal(validPlan())
	request := func(body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/v1/tasks/execute", strings.NewReader(body))
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	if w := request(string(raw)); w.Code != 403 {
		t.Fatal(w.Code)
	}
	s.TaskPolicies = planPolicyFunc(func(context.Context, Subject) (TaskPolicy, error) { return TaskPolicy{}, errors.New("private error") })
	if w := request(string(raw)); w.Code != 403 || strings.Contains(w.Body.String(), "private error") {
		t.Fatal(w.Code, w.Body.String())
	}
	s.TaskPolicies = planPolicyFunc(func(context.Context, Subject) (TaskPolicy, error) { return taskPolicy(), nil })
	if w := request(`{"owner":"attacker"}`); w.Code != 400 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := request(`{"nodes":[]}`); w.Code != 413 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := request(string(raw)); w.Code != 200 || !strings.Contains(w.Body.String(), "invocation_id") {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestTaskPlanCooperativeTimeoutDoesNotOverloadQueuedSibling(t *testing.T) {
	c := taskCore(t, func(o *Options) {
		o.Timeout = 20 * time.Millisecond
		o.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, args json.RawMessage, _ string) (json.RawMessage, error) {
			if string(args) == `{"message":"slow"}` {
				<-ctx.Done()
				time.Sleep(5 * time.Millisecond)
				return nil, ctx.Err()
			}
			return []byte(`{"ok":true}`), nil
		})
	})
	p := taskPolicy()
	p.Parallelism = 1
	slow := call
	slow.Arguments = json.RawMessage(`{"message":"slow"}`)
	plan := TaskPlan{Calls: []BatchCall{{CallID: "slow", Call: slow}, {CallID: "fast", Call: call}}}
	results, e := c.ExecutePlan(t.Context(), subject, plan, p)
	if e != nil || results[0].Error == nil || results[0].Error.Code != "timeout" || results[1].Error != nil {
		t.Fatal(e, results[0].Error, results[1].Error)
	}
}

func TestTaskPlanQueuedCallStopsAtTaskDeadline(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	c := taskCore(t, func(o *Options) {
		o.Timeout = 20 * time.Millisecond
		o.Executor = executeFunc(func(_ context.Context, _ Subject, _ Definition, args json.RawMessage, _ string) (json.RawMessage, error) {
			if string(args) == `{"message":"stuck"}` {
				<-release
			}
			return []byte(`{"ok":true}`), nil
		})
	})
	p := taskPolicy()
	p.Parallelism = 1
	p.Timeout = 100 * time.Millisecond
	stuck := call
	stuck.Arguments = json.RawMessage(`{"message":"stuck"}`)
	plan := TaskPlan{Calls: []BatchCall{{CallID: "stuck", Call: stuck}, {CallID: "queued", Call: call}}}
	start := time.Now()
	results, e := c.ExecutePlan(t.Context(), subject, plan, p)
	if e != nil || time.Since(start) > time.Second || results[1].Error == nil || results[1].Error.Code != "timeout" || results[1].InvocationID != "" {
		t.Fatal(e, time.Since(start), results)
	}
}

func TestTaskPlanAndBatchGenerateDistinctInvocationIDsUnderCallerInvocation(t *testing.T) {
	c := taskCore(t, nil)
	ctx, inherited := withInvocation(t.Context())
	calls := []BatchCall{{CallID: "a", Call: call}, {CallID: "b", Call: call}}
	batch, e := c.ExecuteBatch(ctx, subject, calls)
	if e != nil || batch[0].InvocationID == batch[1].InvocationID || batch[0].InvocationID == inherited {
		t.Fatal(e, batch)
	}
	plan, e := c.ExecutePlan(ctx, subject, TaskPlan{Calls: calls}, taskPolicy())
	if e != nil || plan[0].InvocationID == plan[1].InvocationID || plan[0].InvocationID == inherited {
		t.Fatal(e, plan)
	}
}
