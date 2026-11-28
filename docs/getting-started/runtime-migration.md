# Adopt KTO without replacing an existing runtime

Keep inference, chat state, agent selection, file authorization and document
generation in the current runtime. Configure a private KTO endpoint and migrate
tool calls by deployment or agent. Use a separate client per authenticated
context; the example client in `examples/agent-runtimes/kto_client.py` sends the
bearer, product-agent ID and chat-session ID to KTO.

The gateway, interceptor and existing HTTP/MCP tools can remain downstream
targets. An existing command executor can remain a fixed private target as
well, but its adapter must implement the documented request/response contract.
KTO does not automatically add terminal persistence or network access to it.
Do not retry through the previous backend after an authorization failure or an
uncertain dispatched write.

## Registry field mapping

The registry bridge defaults still read `tool_ids` and `mcp_bindings`. To read
other names and include required/output tools explicitly:

```json
{
  "tables": {
    "agents": {
      "tool_ids_path": "selected_tool_ids",
      "additional_tool_ids_paths": ["required_tool_ids", "selected_output_tool_ids"],
      "mcp_bindings_path": "global_mcp_bindings"
    }
  }
}
```

There are at most eight additional paths. Missing fields contribute no tools;
a malformed list or a combined list exceeding 512 IDs contributes no catalog
tools. IDs are deduplicated and still filtered through active definitions,
agent bindings and access grants. Required/output classification must not turn
into an implicit grant. MCP binding limits and per-operation authorization
remain unchanged.

Paths cannot find records in another table. Supply a registry adapter or a
trusted projection when an installation stores bindings separately. Do not
duplicate the entire registry into a shared model object or fabricate an agent
binding from a request header.

## Claims and discovery isolation

The bridge's `runtime_proof.group_claims` accepts literal dotted claim names
and nested paths. An exact key takes precedence when both exist. The native
Go authenticator's `groups_claim` is a separate configuration field; no change
to that authenticator's claim interpretation is implied.

Discovery entries are cached by server, version and SHA-256 of the credential
used for discovery. The credential must be valid before a cached entry can be
used. Rotating a service token or using another user token does not reuse the
previous token's schema entry. Cache contents are bounded and short lived;
raw credentials are not stored as keys or logged.

## Integration acceptance

Validate a real turn from the current runtime, with an authorized search,
exact-version execution and the original model tool-call ID on the result.
Then reject an expired bearer, another user's chat, an unbound tool, a changed
schema and a revoked grant. Compare two users whose discovery responses differ.
The identity integration must independently validate ownership of the requested
agent and chat; signature verification and syntactically valid headers alone
do not establish that ownership.

Keep document generation on its existing backend until output and download
parity are demonstrated. A remote executor and a KTO pod do not share a
filesystem just because both name a directory `/workspace`.
