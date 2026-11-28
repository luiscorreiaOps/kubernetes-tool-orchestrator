package orchestrator

import (
	"context"
	"sync"
	"time"
)

// TaskPolicySource resolves the root ceiling from private platform policy. It
// must independently verify the authenticated runtime's delegation authority.
type TaskPolicySource interface {
	ResolveTaskPolicy(context.Context, Subject) (TaskPolicy, error)
}

type PlanNode struct {
	ID        string      `json:"id"`
	ParentID  string      `json:"parent_id,omitempty"`
	AgentID   string      `json:"agent_id"`
	ToolIDs   []string    `json:"tool_ids"`
	TimeoutMS int         `json:"timeout_ms"`
	Calls     []BatchCall `json:"calls"`
}
type TaskPlan struct {
	Nodes []PlanNode  `json:"nodes"`
	Calls []BatchCall `json:"calls,omitempty"`
}
type PlanResult struct {
	NodeID string `json:"node_id"`
	TaskID string `json:"task_id"`
	BatchResult
}
type plannedCall struct {
	nodeID string
	task   *Task
	call   BatchCall
}

// ExecutePlan is an ephemeral, request-scoped hierarchy. The runtime supplies a
// bounded explicit plan, not new permissions, model contexts, or recursive code.
// All delegation edges are validated before any tool starts. No sticky session,
// database, cross-replica task handle, or automatic retry is required.
func (c *Core) ExecutePlan(ctx context.Context, s Subject, plan TaskPlan, policy TaskPolicy) ([]PlanResult, error) {
	if e := validatePlan(plan); e != nil {
		return nil, e
	}
	root, e := c.BeginTask(ctx, s, policy)
	if e != nil {
		return nil, e
	}
	defer root.Cancel()
	tasks := map[string]*Task{"": root}
	calls := make([]plannedCall, 0, MaxTaskCalls)
	for _, call := range plan.Calls {
		calls = append(calls, plannedCall{"", root, call})
	}
	for _, node := range plan.Nodes {
		parent, ok := tasks[node.ParentID]
		if !ok {
			return nil, fail(codeInvalidArguments, "parent must precede child in task plan")
		}
		child, e := parent.Delegate(node.AgentID, node.ToolIDs, time.Duration(node.TimeoutMS)*time.Millisecond)
		if e != nil {
			return nil, e
		}
		tasks[node.ID] = child
		for _, call := range node.Calls {
			calls = append(calls, plannedCall{node.ID, child, call})
		}
	}
	if len(calls) > policy.MaxCalls {
		return nil, fail(codeLimitExceeded, "task plan exceeds shared call budget")
	}
	return runPlannedCalls(ctx, calls, policy.Parallelism), nil
}

// planBudget accumulates call IDs, call count and argument bytes across every
// scope of a task plan.
type planBudget struct {
	callIDs map[string]bool
	count   int
	bytes   int
}

func (b *planBudget) add(calls []BatchCall) error {
	if len(calls) > MaxTaskCalls-b.count {
		return fail(codeLimitExceeded, "task plan call count exceeded")
	}
	for _, call := range calls {
		if !ValidText(call.CallID, MaxIdentifierBytes) || b.callIDs[call.CallID] {
			return fail(codeInvalidArguments, "plan call IDs must be unique and bounded")
		}
		if len(call.Arguments) > MaxArgumentBytes {
			return fail(codeLimitExceeded, "plan call arguments exceeded")
		}
		b.callIDs[call.CallID] = true
		b.count++
		b.bytes += len(call.Arguments)
	}
	return nil
}

func validPlanNode(node PlanNode, ids map[string]bool) bool {
	return ValidText(node.ID, MaxIdentifierBytes) && !ids[node.ID] && len(node.ParentID) <= MaxIdentifierBytes && node.TimeoutMS >= 1 && node.TimeoutMS <= MaxTimeoutSeconds*1000
}

func validatePlan(plan TaskPlan) error {
	if len(plan.Nodes) >= MaxTaskScopes {
		return fail(codeLimitExceeded, "task plan node limit exceeded")
	}
	ids := map[string]bool{}
	budget := &planBudget{callIDs: map[string]bool{}}
	if e := budget.add(plan.Calls); e != nil {
		return e
	}
	for _, node := range plan.Nodes {
		if !validPlanNode(node, ids) {
			return fail(codeInvalidArguments, "invalid task plan node")
		}
		ids[node.ID] = true
		if e := budget.add(node.Calls); e != nil {
			return e
		}
	}
	if budget.count < 1 || budget.count > MaxTaskCalls || budget.bytes > MaxBatchArgumentBytes {
		return fail(codeLimitExceeded, "task plan aggregate call or argument limit exceeded")
	}
	return nil
}

func runPlannedCalls(ctx context.Context, calls []plannedCall, parallelism int) []PlanResult {
	results := make([]PlanResult, len(calls))
	jobs := make(chan int, len(calls))
	for i := range calls {
		jobs <- i
	}
	close(jobs)
	var workers sync.WaitGroup
	for range min(parallelism, len(calls)) {
		workers.Go(func() {
			for i := range jobs {
				results[i] = runPlannedCall(ctx, calls[i])
			}
		})
	}
	workers.Wait()
	return results
}

func runPlannedCall(ctx context.Context, planned plannedCall) PlanResult {
	result := PlanResult{NodeID: planned.nodeID, TaskID: planned.task.ID(), BatchResult: BatchResult{CallID: planned.call.CallID}}
	future, e := planned.task.start(ctx, true, planned.call.Call)
	if e == nil {
		result.InvocationID = future.InvocationID()
		result.Result, e = future.Wait(ctx)
	}
	if e != nil {
		result.Error = &CallFailure{Code: Code(e), Message: e.Error()}
	}
	return result
}
