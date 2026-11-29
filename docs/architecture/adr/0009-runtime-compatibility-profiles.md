# ADR 0009: Runtime compatibility through explicit execution profiles

Status: accepted integration direction; environment validation remains required.

## Context

An existing multi-agent runtime must adopt tool discovery and execution without
waiting for persistent command sessions or a new cluster isolation profile.
Conversation state, model inference, agent routing and file ownership stay in
the runtime. Registry layouts differ between installations.

## Decision

Use the existing authenticated HTTP/MCP contracts for initial integration. Keep
an existing command or document executor as a configured private target until a
replacement has demonstrated equivalent behavior. Backend selection belongs to
trusted deployment configuration, never model arguments. A downstream denial or
uncertain dispatched effect must not trigger execution through another backend.

Registry adapters can explicitly combine selected, required and output tool ID
fields. That union remains intersected with agent bindings and current grants;
an additional list is not a permission grant. Discovery caching is credential
scoped. Identity claims support literal dotted keys and nested paths, preferring
an exact literal key when both exist.

The restricted single-use CLI remains its own profile. Persistent command
execution requires a separate lifecycle, transport, resource, file and isolation
contract; installing a shell in its image does not implement that profile.

## Consequences

Existing clients and default registry fields remain compatible. Installations
supply their own endpoints, table names, field mappings, credentials and context
authorization. No organization-specific identity, hostname or registry layout
belongs in the core. Live integration with a runtime is separate evidence from
local protocol and rejection tests.
