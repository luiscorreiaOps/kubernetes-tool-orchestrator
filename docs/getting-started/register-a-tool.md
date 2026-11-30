# Register a tool

A tool in KTO is three things:

1. **Where it runs**: a target (an HTTP service, an MCP server, or a CLI image).
2. **What it does**: a definition with an ID, version, description, and input schema.
3. **Who may use it**: a binding from a product agent to the tool.

The model only ever sees tools bound to the agent it is running as, and only
their schemas after a search. It never sees URLs, images, or credentials.

## 1. Make your tool callable

| Kind | What KTO sends | What your tool returns |
| --- | --- | --- |
| HTTP | `POST {"name": "<remote_name>", "arguments": {...}}` | Any JSON value |
| MCP | Streamable HTTP (JSON or event-stream responses; protocol 2025-11-25, 2025-06-18, or 2025-03-26): `initialize`, then `tools/call` with `remote_name` (sessions reused per context with the target's optional `session_pool`) | A normal MCP tool result |
| CLI | A single-use pod running your reviewed image with `argv` | stdout, stderr, exit code |

HTTP and MCP calls carry the verified context in headers: `X-Tenant-ID`,
`X-Actor-ID`, `X-Agent-ID`, `X-Session-ID`, and `X-Tool-Invocation-ID`. Your tool
still authorizes access to its own records. If the tool needs a credential, KTO
sends it as `Authorization: Bearer ...`, resolved per call and never shown to
the model.

Keep calls under the configured deadline (`timeout_seconds`, at most 120). For
large responses, enable [large results](../features/large-results.md) so the
model reads them in pages.

### Reserved names

Tool IDs and names starting with `tool_orchestrator` are reserved for KTO's
native tools (`tool_orchestrator_search_tools`, `tool_orchestrator_execute_tool`,
`tool_orchestrator_get_vault`, `tool_orchestrator_read_result`,
`tool_orchestrator_pulse`). The check ignores case and treats `-`, `.` and
spaces as `_`. A catalog tool in that namespace is never bound, listed,
discovered, granted a secret or executed, whatever registry serves it:

| Registry | What happens |
| --- | --- |
| Config file (`memory`) | Startup fails with "reserved for native tools". |
| Kubernetes CRDs | The ToolDefinition is quarantined (`catalog_tools{state="quarantined"}`). |
| Your registry (`http`) | The tool is left out of bindings and search; executing it is forbidden. |

Native tools are called by name; catalog tools only through
`tool_orchestrator_execute_tool` with their `tool_id`. The two can never
collide. No Kubernetes namespace or permission is involved: it is a naming rule.

## 2. Choose where the catalog lives

| | Config file | Your registry | Kubernetes CRDs |
| --- | --- | --- | --- |
| `registry.kind` | `memory` | `http` | `kubernetes` |
| Best for | Few tools, demos, tests | Production with an existing tool registry | Platform teams managing tools with GitOps |
| Add or change a tool | Edit config and restart | Write to your registry | `kubectl apply` |
| Agent bindings | In the config file | In your registry | In your registry or config file |

### Option A: config file

Everything lives in the `registry.snapshot` of the configuration
([full example](../../examples/quickstart/config.json)):

```json
"targets": {
  "crm": {"kind": "http", "url": "http://crm-tools.tools.svc:8080/execute"}
},
"registry": {
  "kind": "memory",
  "snapshot": {
    "tools": [{
      "tenant_id": "acme",
      "definition": {
        "tool_id": "crm_find_customer", "name": "crm_find_customer", "version": "1",
        "description": "Find a customer by name or email and return the account summary",
        "target": "crm", "remote_name": "find_customer", "effect": "read",
        "secret_ref": "crm-api",
        "input_schema": {
          "type": "object",
          "properties": {"query": {"type": "string", "maxLength": 200}},
          "required": ["query"], "additionalProperties": false
        }
      }
    }],
    "agents": [{
      "tenant_id": "acme", "agent_id": "sales-assistant", "actors": ["user-1", "user-2"],
      "revision": "3",
      "bindings": [{"tool_id": "crm_find_customer", "remote_name": "find_customer"}]
    }]
  }
}
```

### Option B: your existing registry (recommended for production)

KTO reads your catalog through a small private HTTP service, so tools stay in
the database you already use. Configure:

```json
"registry": {"kind": "http", "endpoint": "http://registry-bridge.platform.svc:8080", "token_file": "/var/run/tool-orchestrator/registry-token"}
```

Your service implements three `POST` endpoints. Each request carries the
verified subject (`tenant_id`, `actor_id`, `agent_id`, `session_id`) and the
service token in `Authorization`:

| Endpoint | Request | Response |
| --- | --- | --- |
| `/bindings` | the subject | `{"revision": "3", "tools": [{"tool_id": "crm_find_customer", "remote_name": "find_customer"}]}` |
| `/metadata` | `{"subject": {...}, "tool_ids": ["crm_find_customer"]}` | `[{"tool_id": "crm_find_customer", "name": "...", "description": "...", "version": "1"}]` |
| `/definition` | `{"subject": {...}, "tool_id": "crm_find_customer"}` | the full definition, as in option A |

A definition may include `injected_arguments`, values your registry computes
for the verified subject, for example `{"allowed_kb_ids": ["kb-1"]}` for a
retrieval tool. KTO validates the model's arguments against the schema, then
writes these values into them, replacing anything the model sent under the same
name, and the policy and dispatch guard see the final arguments. A model key
that equals an injected name ignoring case (`ALLOWED_KB_IDS`, or Unicode
look-alikes that fold to it) is dropped, because many downstream JSON decoders
match field names case-insensitively. Leave these properties out of the
`input_schema` shown to the model, and prefer `"additionalProperties": false`
in that schema so the model cannot send fields the tool does not expect.

A definition may also include `secret_aliases`, the
[GetVault](../features/get-vault.md) aliases this subject may use with this tool,
for example `["billing-api-key"]` for users of the billing support group. It
holds names only (at most 16, `[a-z][a-z0-9_.-]{0,62}`); the source, header and
approved targets are in the operator's `secrets` configuration, and both must
allow a use. Compute it per subject as you do `injected_arguments`; a malformed
list grants nothing. The Kubernetes catalog does not carry this field.

Targets (`targets` in the config) map the definition's `target` alias to a URL,
so your registry never stores routable addresses. See
[contracts](../reference/contracts.md) for every port.

A runnable starting point that implements every private port is in
[examples/reference-provider](../../examples/reference-provider/README.md).
For tools, bindings and access rules kept in Amazon DynamoDB or Azure Cosmos DB (executed through an MCP gateway, AWS Lambda, or Azure Functions), see [examples/registry-bridge](../../examples/registry-bridge/README.md).

### Option C: Kubernetes CRDs

Install `deploy/operator`, then manage tools as resources in the catalog
namespace. A `ToolExecutionPolicy` lists exactly which tool, target, remote
name, credential, and effects are allowed; a `ToolDefinition` without a matching
grant is not served.

```yaml
apiVersion: tool-orchestrator.dev/v1alpha1
kind: ToolExecutionPolicy
metadata: {name: crm-tools, namespace: tool-orchestrator-catalog}
spec:
  enabled: true
  grants:
    - {toolId: crm_find_customer, targetRef: crm, remoteName: find_customer, credentialRef: crm-api, allowedEffects: [read]}
---
apiVersion: tool-orchestrator.dev/v1alpha1
kind: ToolDefinition
metadata: {name: crm-find-customer, namespace: tool-orchestrator-catalog}
spec:
  toolId: crm_find_customer
  name: crm_find_customer
  version: "1"
  description: Find a customer by name or email and return the account summary
  inputSchemaJSON: '{"type":"object","properties":{"query":{"type":"string","maxLength":200}},"required":["query"],"additionalProperties":false}'
  targetRef: crm
  remoteName: find_customer
  credentialRef: crm-api
  effect: read
  policyRef: crm-tools
```

```json
"registry": {
  "kind": "kubernetes",
  "catalog": {"namespace": "tool-orchestrator-catalog", "tenant_id": "acme", "refresh_seconds": 10},
  "upstream": {"kind": "http", "endpoint": "http://registry-bridge.platform.svc:8080", "token_file": "/var/run/tool-orchestrator/registry-token"}
}
```

The catalog is read again every `refresh_seconds` (2 to 30), so a new or
changed ToolDefinition is visible within that interval. `fetch_timeout_seconds`
(default 20, 5 to 60) is only the time limit for one read; a normal read
finishes well before it. A read that fails or runs out of time makes the
catalog unavailable until the next successful read, and a catalog not read
successfully for two `refresh_seconds` is not ready, so keep
`refresh_seconds` above how long your catalog takes to read.

Agent bindings still come from the `upstream` registry. One catalog namespace
serves one tenant. After `kubectl apply -k deploy/operator`, wait a second for the
namespace ResourceQuota to report status before creating resources (`kubectl -n
tool-orchestrator-catalog get resourcequota` shows usage); until then the API
server rejects new objects with "status unknown for quota". A definition the
catalog rejects is not served and appears as a `catalog_quarantined` audit event.

**Wiring the API.** The catalog reads a ServiceAccount token and the cluster CA
from `/var/run/secrets/kubernetes.io/serviceaccount` and lists both resources
from the Kubernetes API server, so the API needs that identity, a Role and
network egress:

- Helm: set `catalog.enabled`, `catalog.namespace`, `catalog.tenantId` and,
  with network policies, `catalog.apiServer.cidr`/`port` (see the
  [chart README](../../charts/kubernetes-tool-orchestrator/README.md#components)).
  The chart builds the registry above from your registry, mounts a projected
  token (one hour) and the CA in the API container only, and creates a
  list-only Role and RoleBinding in the catalog namespace.
- Kustomize: `kubectl apply -k deploy/api-catalog` instead of `deploy/api`. It
  runs the API as `tool-orchestrator-catalog-reader` (the account
  `deploy/operator` binds to its list-only Role) with the same projected token,
  and adds a NetworkPolicy to the API server whose documentation address
  `192.0.2.1/32` and port 443 you replace with the endpoints of the
  `kubernetes` Service and their port (often 6443).
  Put the `registry` above in `tool-orchestrator-api-config`.

Keep the registry of other components (Internet worker, CLI controller,
durable coordinator) on the upstream: they get no Kubernetes identity.

**Size.** The quota allows 2,048 ToolDefinitions and the catalog loads them all
at the CRD maximums (16 KiB schemas), including the
`kubectl.kubernetes.io/last-applied-configuration` annotation and
`managedFields`: each list page (32 objects) may take up to 8 MiB, metadata the
catalog does not use is dropped while decoding, and the kept definitions are
budgeted at about 40 MiB. Reconciling a full catalog keeps a few copies of it
while it compiles the next revision, so give the API about 256 MiB more memory
(and a matching `memory_target_mib`) than the 256 MiB reference for a catalog
near the quota. `kubectl apply --server-side` avoids the last-applied
annotation and halves what each refresh lists. A single definition whose spec
is invalid or larger than the catalog accepts is quarantined; transport,
authorization or malformed list responses still make the whole catalog
unavailable until the next successful refresh.

## 3. Examples by kind

**MCP server** (bind each MCP tool individually; binding a server never grants
all of its tools):

```json
"targets": {"docs": {"kind": "mcp", "url": "http://docs-mcp.tools.svc:8080/mcp"}}
```
```json
{"tool_id": "docs_search", "name": "docs_search", "version": "1", "target": "docs", "remote_name": "search",
 "effect": "read", "description": "Search the product documentation",
 "input_schema": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}}
```

**CLI** (runs in the CLI controller; see [warm sessions](../features/warm-sessions.md)
and [CLI image security](../deployment/cli-image-security.md)):

```json
"cli": {"skills": {"report-cli": {"image": "registry.example.com/report-cli@sha256:<digest>", "commands": ["summarize"],
  "timeout_seconds": 30, "memory_mi": 128, "cpu_milli": 250, "disk_mi": 16}}}
```
```json
{"tool_id": "report_summarize", "name": "report_summarize", "version": "1", "target": "cli", "remote_name": "report-cli",
 "effect": "read", "description": "Summarize a report file",
 "input_schema": {"type": "object", "properties": {"argv": {"type": "array", "items": {"type": "string"}}}, "required": ["argv"]}}
```

To call CLI tools through the API, add a `toolorchestrator` target with
`forward_runtime_authorization` (see [configuration](configuration.md#execution-targets-targets-mode-tool-api)).

## 4. Change, pause, and remove

- **Change behavior**: publish a new `version`; callers must discover it again.
  CRDs reject an in-place change without a new version.
- **Change who may use it**: update the agent's bindings and increase its
  `revision`. Queued calls recheck the revision before running.
- **Pause**: set `paused: true` on the ToolDefinition, or remove the binding.
- **Remove**: remove the binding first, then the definition. A call already sent
  to the tool is not undone; use idempotency on the tool side for writes.
- **Writes**: tools with `effect: write` need an approval `policy`; without it
  KTO refuses them.

## Checklist

- [ ] The tool ID and name do not start with `tool_orchestrator` (reserved).
- [ ] The description says when to use the tool; search ranks by it.
- [ ] The input schema is inline (no `$ref`, `$defs` or `$id`) and as strict as possible.
- [ ] The tool checks access to its own records.
- [ ] The tool answers within `timeout_seconds`, or large results are enabled.
- [ ] Credentials use `secret_ref`, never a value in the definition.
- [ ] For MCP tools, `catalog-admin contract-check` passes in the publication pipeline ([contract check](../features/catalog-administration.md#contract-check-before-publishing-a-tool)).
