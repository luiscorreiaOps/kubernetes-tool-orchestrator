# Runtime integration

<sub>🛠️ Model tools · <code>tool_orchestrator_search_tools</code>, <code>tool_orchestrator_execute_tool</code> · native, always on</sub>

KTO orchestrates tool discovery and dispatch. The AI runtime owns the
conversation, router, agent handoffs, inference, model tool-call IDs, streaming,
memory, retrieval, and termination conditions. Installing KTO does not
replace that cycle or move agent state into this service.

## Preserve the multi-agent cycle

### Mounted service credentials

Private HTTP providers for identity, registry, policy, credentials, task policy,
and cache authorization accept `token_file` as an alternative to `token_env`:

```json
{
  "kind": "http",
  "endpoint": "https://identity.internal.example",
  "token_file": "/var/run/tool-orchestrator/credentials/identity.token"
}
```

Configure exactly one source. The file is read for each private integration
request, so atomic Kubernetes Secret projection updates can rotate the service
token. There is no environment fallback when a configured file is missing,
unreadable, empty, oversized, or unsafe. Use a regular file with 0600 or 0440
permissions; group write/execute and all other-user access are rejected. The
2 KiB service-credential ceiling includes an optional terminal newline; CR, NUL,
and embedded newlines are rejected. Named pipes are opened nonblocking and
rejected before reading. Never log credential contents or error-specific paths.

The service token authenticates this integration only. The verified runtime
proof travels separately and is not persisted in invocation receipts. Mount
credentials only into the orchestrator component requiring them, never into
tool session pods or the inbox initialization container. Protect credential
projection, namespace writes, TLS trust, and peer authorization independently.

### Verified execution context

Create an authenticated execution context for every selected product agent and
chat session. The identity provider verifies the tenant and actor from the bearer
credential and verifies access to the requested agent and session. Never populate
ownership from model arguments. Each agent handoff establishes its own verified
context; do not share a downstream MCP session or credentials between agents.

Keep the model's original tool-call identifier in runtime state. Translate the
operation into `/v1/search` or `/v1/execute`, then return the result under that same
identifier through the model provider's tool-result mechanism. KTO does not
generate replacement model call identifiers or replace chat IDs. A parallel
runtime must correlate each result to its originating call, rather than rely on
completion order. Cancellation must cancel the corresponding HTTP request.

Manual selection and automatic routing stay in the existing runtime. The runtime
selects an agent before asking KTO for that agent's permitted tools. A
failure for one agent/tool should become a bounded tool error for that call;
whether the agent retries, switches tools, or answers is the runtime's decision.
Keep global conversation and tool-iteration budgets in the runtime.

## Discovery and model adapters

The portable default exposes two meta-tools. The model searches for an authorized
tool, reads selected schemas, and executes an exact ID/version with matching
arguments. Optional features add `tool_orchestrator_read_result` (large results)
and `tool_orchestrator_pulse` ([Pulse](../features/pulse.md)); with Pulse the
runtime can also report model outcomes and ask for a fallback recommendation
before each model call. A model needs the selected schema before generating those arguments;
it cannot reliably call an unknown schema just from a name and description.

This saves model context when catalogs are large, but discovery can add a model
round trip. It is not guaranteed to improve total latency or answer quality.
Compare schema bytes/tokens, model calls, complete-turn latency, error rate, and
task success against the existing runtime. Measure with the actual foundation
model before declaring an end-to-end improvement.

A runtime may prefetch a small authorized search result using the user's request
(`prefetch_for_prompt` in the reference client) and provide those schemas as
context before inference. Retain search as a fallback
when the candidates do not cover the task. Avoid treating lexical ranking as a
semantic router: the reference ranking is lexical. Router decisions and actual
record/document authorization remain outside this ranking.

For Bedrock Converse, translate each portable meta-tool into `toolSpec` with
`name`, `description`, and `inputSchema.json`. Return tool output using the original
`toolUseId`. The integration contract follows AWS's
[client-side tool use](https://docs.aws.amazon.com/bedrock/latest/userguide/tool-use-client-side.html)
and [tool specification](https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_ToolSpecification.html).
No live Bedrock model execution is implied by a local protocol fixture.

## Registration, updates, and removal

The application remains the protected authoring surface for tools and product
agents. Write a tool definition with immutable versioned execution semantics,
then add an individual tool binding to an authorized product agent and increment
the agent's binding revision. Bind a remote MCP tool by name; do not authorize an
entire server just because it hosts an allowed tool.

KTO's HTTP registry port can connect an existing registry backed by any
database. Implement scoped bindings, metadata, and single-definition lookups.
Registry failure rejects execution. Do not cache resolved secrets in the model
or in a shared agent object. The memory provider is a local snapshot provider;
its `Replace` method atomically validates and installs a complete new snapshot.
The executable's file configuration is loaded at startup and is not a public
administrative registration API.

To remove access, remove the binding and increase its revision before deleting
the tool definition. Queued work rechecks bindings and versions before dispatch.
Removal does not undo an already dispatched side effect. With
`revocation_check_seconds`, KTO cancels its running calls of a removed binding;
for immediate emergency revocation, also revoke the target credential/access and cancel outstanding work
at the target. Use target-side idempotency and explicit approval for writes.

The CLI controller performs independent authentication and binding checks. A
deployment forwarding CLI work must propagate a verifiable execution credential
for the same context; a shared service token must not silently become a user.
The reference HTTP adapter does not invent an identity delegation/token-exchange
scheme. Integrate that scheme with the existing identity service before production.

To route CLI tools through `tool-orchestrator-api`, register a private target
with `"kind": "toolorchestrator"` and `"forward_runtime_authorization": true`,
pointing at the `tool-orchestrator-cli-controller` Service, and omit `secret_ref`
from those tool definitions. The API then forwards the runtime bearer it has
already verified, plus the verified context headers, and the controller
authenticates both again. Forwarding is rejected for `http` and `mcp` targets
and when a tool credential is also resolved. Do not use a static per-user
credential for this hop: local credential keys contain tenant, actor, tool, and
reference, not the product agent, so one agent could act as another agent of the
same user. Both components must trust the same identity provider.
