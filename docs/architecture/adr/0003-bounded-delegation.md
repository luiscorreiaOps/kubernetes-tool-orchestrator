# ADR 0003: Bounded execution delegation

Status: accepted for the embedded Go execution API. This is not a model planner.
Later addition: remote task plans over HTTP (`/v1/tasks/execute`); see
[task plans](../../reference/task-plans.md). The rest of this record is unchanged.

The runtime owns agent selection, prompts, isolated model context, inference,
output relevance, refinement, and token/cost accounting. The orchestrator owns
execution capabilities, bounded parallel work, ancestry checks, and cancellation.
Tools remain ordinary tools; they do not need to know about task delegation.

A verified runtime starts an ephemeral root Task with an explicit operator policy.
Children retain the tenant, actor, and chat. Only the agent ID can change, to an
agent on the root allowlist whose registry grants that actor access. Delegated
tools are the intersection of the parent's narrowed tools and the child's own
bindings, including the individual remote tool name. All ancestry revisions are
checked before admission and again before dispatch. A changed revision requires
a new plan. No child can replace the root policy or replenish a consumed budget.

Every delegated call requires an explicit resource Policy. It is evaluated for
the ancestors and current subject. Credential-bearing delegation additionally
requires a DelegatedCredentials implementation that issues the intersection of
resource permissions. Ordinary credential resolution is never a fallback. This
does not replace database row authorization or target-side tenant checks.

The hard envelope is 32 scopes including the root, depth 4 below the root, 64
call attempts, 8 parallel calls per tree, and 120 seconds total. Trusted policy
must explicitly choose values within those ceilings. A child deadline is capped
by its parent's context. Workers also have a shared Core-wide ceiling and normal
Core admission. Admission rejects immediately instead of waiting for a child
slot while holding parent capacity. There is no implicit join of descendants.

TaskFuture.Wait can stop waiting independently of an executor. A canceled child
does not cancel its parent or siblings. Root cancellation reaches descendants.
An executor that ignores cancellation keeps its worker reservation until it
really exits; timing out must not create unbounded abandoned goroutines. Such
executors can exhaust capacity and require operator recovery. Go cannot forcibly
terminate an arbitrary function safely. Kubernetes process deadlines and bounded
HTTP transports provide the production execution termination boundaries.

Results are protected JSON, returned as defensive copies through their own
future. The runtime decides to accept, discard, or refine a result and preserves
its provenance. There is no automatic retry or silent replacement of an earlier
result. This API has no durable task recovery, cross-replica task handles, task
HTTP endpoint, model loop, or claim of isolated model context. The trusted runtime
must not expose Task pointers, policy construction, or raw Core access to
untrusted model-generated code.

The HTTP batch endpoint handles independent tool calls with explicit call IDs.
It does not create model agents or promise to accelerate an already assigned
batch merely because additional API replicas start.
