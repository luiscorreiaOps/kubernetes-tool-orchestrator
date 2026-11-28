# Request-scoped task plans

`POST /v1/tasks/execute` is disabled unless `task_policy` configures a private
HTTP policy integration. The original runtime bearer is verified by the identity
integration. A model cannot supply the root policy, owner, cloud role, or route.
The service calls `/task-policy` with the verified subject and runtime proof.
The response must explicitly allow delegation and provide `allowed_agents`,
`max_tasks`, `max_depth`, `max_calls`, `parallelism`, and `timeout_ms`.

A request contains optional root `calls` and `nodes`. Each node has `id`, optional
`parent_id` (empty means root), `agent_id`, `tool_ids`, `timeout_ms`, and `calls`.
Each call has a unique `call_id`, `tool_id`, `version`, and `arguments`.
Parents precede children. Duplicate IDs, cycles, missing parents, unknown fields,
and permission amplification are rejected. Every edge is validated before the
first execution. Tools must be in the exact intersection of parent and child
bindings, including the remote tool name. An explicit resource policy must also
approve every ancestor before delegated execution. Delegated credentials require
an intersecting credential provider; ordinary child credentials are insufficient.

The root counts toward the 32-task ceiling. The plan shares at most 64 calls,
depth 4, parallelism 8, and 120 seconds; the platform sets lower limits. Combined
arguments cannot exceed 256 KiB. Each result is at most 64 KiB, bounding raw result
payloads to 4 MiB per plan before response metadata. HTTP request concurrency and
global task-worker capacity apply independently. A queued plan call waits only
for the plan's own parallelism slot, until the request or its task deadline ends;
it holds no slot while waiting. Global saturation rejects work immediately.
Every plan call also counts against the actor's per-replica core share (see
[capacity](../operations/capacity.md#per-actor-admission)); a call that cannot obtain it
within the queue wait fails with `overloaded`.

Results retain input order: root calls followed by each node's calls. Each result
contains `node_id`, generated `task_id`, `call_id`, generated `invocation_id`, and
either `result` or a controlled `error`. A call rejected before it started has an
empty `invocation_id`. One failed call does not cancel siblings.
Closing the HTTP request or reaching the root deadline cancels descendants.
Non-cooperative embedded executors retain their reservation until they stop;
result waiting still expires. External tools must independently enforce their
execution deadline. No side effect is automatically retried.

Example request (JSON field names are exact; unknown fields are rejected):

```json
{
  "calls": [{"call_id": "c1", "tool_id": "search", "version": "1", "arguments": {"q": "x"}}],
  "nodes": [
    {"id": "n1", "agent_id": "researcher", "tool_ids": ["fetch"], "timeout_ms": 5000,
     "calls": [{"call_id": "c2", "tool_id": "fetch", "version": "3", "arguments": {"url": "https://example.com"}}]},
    {"id": "n2", "parent_id": "n1", "agent_id": "reader", "tool_ids": ["fetch"], "timeout_ms": 3000,
     "calls": [{"call_id": "c3", "tool_id": "fetch", "version": "3", "arguments": {"url": "https://example.org"}}]}
  ]
}
```

A plan that was admitted returns HTTP 200 even when individual calls fail:

```json
{"results": [
  {"node_id": "", "task_id": "...", "call_id": "c1", "invocation_id": "...", "result": {}},
  {"node_id": "n1", "task_id": "...", "call_id": "c2", "invocation_id": "...", "result": {}},
  {"node_id": "n2", "task_id": "...", "call_id": "c3", "invocation_id": "",
   "error": {"code": "timeout", "message": "task deadline reached"}}
]}
```

A rejected plan executes nothing and returns `{"code": ..., "message": ...}` with
400 (`invalid_arguments`), 401, 403 (`forbidden`, including a disabled or denied
policy), 409 (`version_conflict`), 413 (`limit_exceeded`), 429 (`overloaded`),
503 (`unavailable`), or 504 (`timeout`).
All calls in one plan run concurrently up to `parallelism`; a call that depends on
another call's result belongs in a later plan.

This contract is an ephemeral execution plan, not an asynchronous workflow store.
It does not create foundation models, manage model context windows, refine facts,
or infer arbitrary dependencies from tool code. The Python runtime owns those
decisions and may submit another bounded plan after inspecting prior results.
No task handle must be routed back to the same replica. Kubernetes Jobs are a
separate execution backend and are not implied by this API.
