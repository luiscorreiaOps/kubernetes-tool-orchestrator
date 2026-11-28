package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"sync/atomic"
	"time"
)

const (
	MaxTaskScopes = 32
	MaxTaskDepth  = 4
	MaxTaskCalls  = 64
)

const taskDeadlineMessage = "task deadline reached"

// TaskPolicy is supplied by trusted runtime/operator configuration, not a model.
// The runtime decides whether a delegation is useful. This layer only admits
// explicitly allowed agents and narrows permissions and shared budgets.
type TaskPolicy struct {
	AllowedAgents []string
	MaxTasks      int
	MaxDepth      int
	MaxCalls      int
	Parallelism   int
	Timeout       time.Duration
}

type taskBudget struct {
	policy  TaskPolicy
	tasks   atomic.Int64
	calls   atomic.Int64
	workers chan struct{}
}

type taskAncestor struct {
	subject  Subject
	revision string
	bindings map[string]Binding
}

// Task is an ephemeral capability owned by the trusted runtime for one turn.
// It is not a serialized identity, persistent job, or foundation-model agent.
// Never expose a Task pointer or a policy constructor to model-generated code.
type Task struct {
	id        string
	parentID  string
	core      *Core
	ctx       context.Context
	cancel    context.CancelFunc
	subject   Subject
	budget    *taskBudget
	ancestors []taskAncestor
	tools     map[string]Binding
}

func validateTaskPolicy(p TaskPolicy) error {
	if p.MaxTasks < 1 || p.MaxTasks > MaxTaskScopes || p.MaxDepth < 0 || p.MaxDepth > MaxTaskDepth || p.MaxCalls < 1 || p.MaxCalls > MaxTaskCalls || p.Parallelism < 1 || p.Parallelism > MaxBatchParallelism || p.Timeout <= 0 || p.Timeout > MaxTimeoutSeconds*time.Second {
		return fail(codeLimitExceeded, "task policy exceeds supported envelope")
	}
	if len(p.AllowedAgents) > MaxTaskScopes {
		return fail(codeLimitExceeded, "delegation agent allowlist exceeded")
	}
	for _, id := range p.AllowedAgents {
		if !ValidText(id, MaxIdentifierBytes) {
			return fail(codeInvalidArguments, "invalid delegated agent ID")
		}
	}
	return nil
}

// BeginTask requires an already verified Subject. Registry access is still
// checked. Call Cancel when the turn ends; cancellation reaches descendants.
func (c *Core) BeginTask(ctx context.Context, s Subject, p TaskPolicy) (*Task, error) {
	if e := validateTaskPolicy(p); e != nil {
		return nil, e
	}
	bindings, e := c.bindings(ctx, s)
	if e != nil {
		return nil, e
	}
	p.AllowedAgents = append([]string(nil), p.AllowedAgents...)
	work, cancel := context.WithTimeout(ctx, p.Timeout)
	budget := &taskBudget{policy: p, workers: make(chan struct{}, p.Parallelism)}
	budget.tasks.Store(1)
	return newTask(c, work, cancel, s, budget, nil, bindings), nil
}

func newTask(c *Core, ctx context.Context, cancel context.CancelFunc, s Subject, budget *taskBudget, ancestors []taskAncestor, bindings AgentBindings) *Task {
	tools := make(map[string]Binding, len(bindings.Tools))
	for _, binding := range bindings.Tools {
		tools[binding.ToolID] = binding
	}
	path := append([]taskAncestor(nil), ancestors...)
	path = append(path, taskAncestor{s, bindings.Revision, tools})
	return &Task{id: rand.Text(), core: c, ctx: ctx, cancel: cancel, subject: s, budget: budget, ancestors: path, tools: tools}
}

func (t *Task) Cancel() { t.cancel() }

// Delegate creates isolated cancellation state while retaining the same tenant,
// actor, and chat. Requested tools must exist in both parent and child bindings.
// No descendant can change root policy or replenish a shared budget.
func (t *Task) Delegate(agentID string, toolIDs []string, timeout time.Duration) (*Task, error) {
	if e := t.validateDelegation(agentID, toolIDs, timeout); e != nil {
		return nil, e
	}
	s := t.subject
	s.AgentID = agentID
	bindings, e := t.core.bindings(t.ctx, s)
	if e != nil {
		return nil, e
	}
	selected, e := t.selectTools(bindings, toolIDs)
	if e != nil {
		return nil, e
	}
	if !reserveTaskBudget(&t.budget.tasks, t.budget.policy.MaxTasks) {
		return nil, fail(codeLimitExceeded, "shared task count exhausted")
	}
	work, cancel := context.WithTimeout(t.ctx, timeout)
	child := newTask(t.core, work, cancel, s, t.budget, t.ancestors, AgentBindings{Revision: bindings.Revision, Tools: selected})
	child.parentID = t.id
	return child, nil
}

func (t *Task) validateDelegation(agentID string, tools []string, timeout time.Duration) error {
	if t.ctx.Err() != nil {
		return fail(codeTimeout, taskDeadlineMessage)
	}
	if len(t.ancestors) > t.budget.policy.MaxDepth || timeout <= 0 || timeout > t.budget.policy.Timeout || len(tools) == 0 || len(tools) > MaxBindingsPerAgent {
		return fail(codeLimitExceeded, "delegation envelope exceeded")
	}
	for _, allowed := range t.budget.policy.AllowedAgents {
		if agentID == allowed {
			return nil
		}
	}
	return fail(codeForbidden, "delegated agent is not allowed by root policy")
}

func (t *Task) selectTools(bindings AgentBindings, ids []string) ([]Binding, error) {
	selected := make([]Binding, 0, len(ids))
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		parent, ok := t.tools[id]
		child, own := bound(bindings, id)
		if !ok || !own || parent != child || seen[id] {
			return nil, fail(codeForbidden, "delegated tools must narrow parent and child permissions")
		}
		seen[id] = true
		selected = append(selected, child)
	}
	return selected, nil
}

func reserveTaskBudget(counter *atomic.Int64, limit int) bool {
	for {
		old := counter.Load()
		if old >= int64(limit) {
			return false
		}
		if counter.CompareAndSwap(old, old+1) {
			return true
		}
	}
}

type taskContextKey struct{}

func (t *Task) ID() string { return t.id }

func taskAuditIDs(ctx context.Context) (string, string) {
	if t, ok := ctx.Value(taskContextKey{}).(*Task); ok {
		return t.id, t.parentID
	}
	return "", ""
}

func authorizeTask(ctx context.Context, c *Core, s Subject, id string) error {
	t, ok := ctx.Value(taskContextKey{}).(*Task)
	if !ok {
		return nil
	}
	if t.core != c || t.subject != s {
		return fail(codeForbidden, "task capability belongs to another execution context")
	}
	if _, allowed := t.tools[id]; !allowed {
		return fail(codeForbidden, "tool is outside delegated permissions")
	}
	return t.recheckAncestors(ctx, id)
}

func (t *Task) recheckAncestors(ctx context.Context, id string) error {
	for _, ancestor := range t.ancestors {
		fresh, e := t.core.bindings(ctx, ancestor.subject)
		if e != nil {
			return e
		}
		binding, ok := bound(fresh, id)
		if !ok || binding != ancestor.bindings[id] || fresh.Revision != ancestor.revision {
			return fail(codeVersionConflict, "delegation ancestry changed; create a new task plan")
		}
	}
	return nil
}

// DelegationSubjects returns a defensive copy for trusted resource policies.
// The ordered chain includes the root and current task, never model ownership.
func DelegationSubjects(ctx context.Context) []Subject {
	t, ok := ctx.Value(taskContextKey{}).(*Task)
	if !ok {
		return nil
	}
	chain := make([]Subject, 0, len(t.ancestors))
	for _, ancestor := range t.ancestors {
		chain = append(chain, ancestor.subject)
	}
	return chain
}

func authorizeTaskResources(ctx context.Context, c *Core, d Definition, args json.RawMessage) error {
	chain := DelegationSubjects(ctx)
	if len(chain) < 2 {
		return nil
	}
	if c.options.Policy == nil {
		return fail(codeForbidden, "delegated execution requires an explicit resource policy")
	}
	for _, ancestor := range chain[:len(chain)-1] {
		if c.options.Policy.Authorize(ctx, ancestor, d, args) != nil {
			return fail(codeForbidden, "ancestor resource policy denied delegated tool")
		}
	}
	return nil
}

func (c *Core) taskCredential(ctx context.Context, s Subject, d Definition) (string, error) {
	chain := DelegationSubjects(ctx)
	if len(chain) < 2 {
		return c.options.Credentials.ResolveTool(ctx, s, d)
	}
	resolver, ok := c.options.Credentials.(DelegatedCredentials)
	if !ok {
		return "", fail(codeForbidden, "credential provider does not support delegated permission intersection")
	}
	return resolver.ResolveDelegated(ctx, chain, d)
}

type taskResult struct {
	output json.RawMessage
	err    error
}

// TaskFuture separates waiting from execution lifetime. A timed-out executor
// retains its worker reservation until it actually stops, preventing unlimited
// abandoned goroutines. A sibling failure does not cancel this future.
type TaskFuture struct {
	invocationID string
	ctx          context.Context
	done         chan struct{}
	result       taskResult
}

func (t *Task) Start(call Call) (*TaskFuture, error) {
	return t.start(context.Background(), false, call)
}

// start with queue set waits only for this tree's own parallelism slot, which
// an earlier call still holds until its executor really stops. It never waits
// for global capacity and never past the wait context or task deadline. Without
// queue the wait context is ignored and a busy slot fails immediately.
func (t *Task) start(wait context.Context, queue bool, call Call) (*TaskFuture, error) {
	if t.ctx.Err() != nil {
		return nil, fail(codeTimeout, taskDeadlineMessage)
	}
	if len(call.Arguments) > MaxArgumentBytes {
		return nil, fail(codeLimitExceeded, "task arguments exceed envelope")
	}
	release, e := t.reserveWorkers(wait, queue)
	if e != nil {
		return nil, e
	}
	if !reserveTaskBudget(&t.budget.calls, t.budget.policy.MaxCalls) {
		release()
		return nil, fail(codeLimitExceeded, "shared task call budget exhausted")
	}
	call.Arguments = append(json.RawMessage(nil), call.Arguments...)
	work, cancel := context.WithTimeout(t.ctx, t.core.options.Timeout)
	work, id := newInvocation(work)
	future := &TaskFuture{invocationID: id, ctx: work, done: make(chan struct{})}
	go func() {
		defer cancel()
		future.result.output, future.result.err = t.core.Execute(context.WithValue(work, taskContextKey{}, t), t.subject, call)
		release()
		close(future.done)
	}()
	return future, nil
}

func (f *TaskFuture) InvocationID() string { return f.invocationID }

func (t *Task) reserveWorkers(wait context.Context, queue bool) (func(), error) {
	if e := t.reserveTreeWorker(wait, queue); e != nil {
		return nil, e
	}
	select {
	case t.core.taskWorkers <- struct{}{}:
		return func() { <-t.core.taskWorkers; <-t.budget.workers }, nil
	default:
		<-t.budget.workers
		return nil, fail(codeOverloaded, "global task worker capacity exhausted")
	}
}

func (t *Task) reserveTreeWorker(wait context.Context, queue bool) error {
	select {
	case t.budget.workers <- struct{}{}:
		return nil
	default:
	}
	if !queue {
		return fail(codeOverloaded, "task plan parallelism exhausted")
	}
	select {
	case t.budget.workers <- struct{}{}:
		return nil
	case <-wait.Done():
	case <-t.ctx.Done():
	}
	return fail(codeTimeout, taskDeadlineMessage)
}

// Wait never joins a non-cooperative executor indefinitely. Canceling this wait
// does not cancel a sibling or retry an operation whose effects are unknown.
func (f *TaskFuture) Wait(ctx context.Context) (json.RawMessage, error) {
	select {
	case <-f.done:
		return append(json.RawMessage(nil), f.result.output...), f.result.err
	default:
	}
	select {
	case <-f.done:
		return append(json.RawMessage(nil), f.result.output...), f.result.err
	case <-ctx.Done():
		return f.completedOrTimeout("task result wait canceled")
	case <-f.ctx.Done():
		return f.completedOrTimeout("task result deadline reached")
	}
}

func (f *TaskFuture) completedOrTimeout(message string) (json.RawMessage, error) {
	select {
	case <-f.done:
		return append(json.RawMessage(nil), f.result.output...), f.result.err
	default:
		return nil, fail(codeTimeout, message)
	}
}
