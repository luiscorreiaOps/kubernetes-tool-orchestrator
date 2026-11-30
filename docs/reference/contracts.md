# API and integration contracts

All application API routes require a verified execution context except health
checks. `/metrics` uses its own collector credential. The production identity
adapter must validate the bearer, issuer/audience/expiry as applicable, tenant,
actor, agent selection, and chat-session access. HTTP identity and registry ports
are private trusted integrations, not public model endpoints.

| Method/path | Request | Result |
| --- | --- | --- |
| `GET /healthz` | None | Process health |
| `GET /readyz` | None | Readiness callback status |
| `GET /metrics` | Collector bearer | Bounded text metrics |
| `GET /v1/catalog` | Runtime bearer | `tools`: authorized entries without schemas/routes |
| `GET /v1/groups` | Runtime bearer | Optional groups filtered to individual authorized bindings |
| `POST /v1/search` | `query`, optional `limit` 1–5 | Selected entries with `input_schema` |
| `POST /v1/execute` | `tool_id`, `version`, `arguments`, optional `secret_handles` (when `secrets` is configured) | `result`: bounded redacted JSON |
| `POST /v1/get-standard` | `profile` and `files` (`path`, `content`) (when `standards` is configured) | `{"ok":true,"passed",…,"violations":[…]}` or `{"ok":false,"error","message"}`. See [GetStandard](../features/get-standard.md) |
| `POST /v1/get-schedule` | `action` (`create`, `update`, `list`, `cancel`, `explain`) and its fields (when `schedules` is configured) | `{"ok":true,…}` or `{"ok":false,"error","message"}`; only the caller's own schedules. See [GetSchedule](../features/get-schedule.md) |
| `POST /v1/get-vault` | `alias`, `tool_id`, optional `version` and `purpose` (when `secrets` is configured) | `{"state":"granted","handle",…}` or `{"state":"unavailable"}`; never a value. See [GetVault](../features/get-vault.md) |
| `POST /v1/execute-batch/events` | Optional, same bounded correlated `calls` | [NDJSON start/results/end](../features/batch-events.md), in completion order; incomplete delivery requires reconciliation |
| `POST /v1/execute-batch` | Up to 16 correlated `calls` | Independent ordered results/errors |
| `POST /v1/tasks/execute` | Bounded request-scoped hierarchy | Correlated results; private task policy required |
| `POST /v1/results/read` | `result_ref`, `offset`/`limit` or `query` | One page or search matches of a large result (when `large_results` is enabled) |
| `GET /v1/budget` | none | The caller's chat usage against `session_budget`: `tokens`, `cost_micros`, limits, `exhausted`, `resets_at` (404 when not configured) |
| `PUT`/`GET /v1/workspace/files` | `tool_id`, `version`, `path` query (`replace=true` on `PUT` to swap an existing file atomically); raw body with `Content-Length` for `PUT` | Store, return or list files of the chat's workspace (CLI controller with `allow_files`); see [file transfer](../features/workspaces.md#file-transfer-api-attachments-and-generated-files) |
| `GET /v1/pulse` | Optional `group` query parameter | Resource health, group and MCP aggregates (when `pulse` is enabled) |
| `GET /v1/pulse/recommend` | `group` query parameter | Recommended member of a fallback group and member states |
| `POST /v1/pulse/report` | 1–32 `samples` of `resource_id`, `outcome`, `latency_ms`, optional `observed_at`, `input_tokens`, `output_tokens`, `cost_micros` | `accepted` count |
| `POST /mcp` | JSON-RPC 2.0 | JSON-response MCP meta-tool facade |

Tool-call bodies cannot contain tenant, actor, agent, session ownership, routes,
credentials, images, namespaces, or service accounts. Unknown API body fields and
trailing JSON documents are rejected. A request body may hold the 256 KiB combined
argument limit plus 64 KiB for envelope fields (320 KiB in total); a larger body is
rejected with 413 and code `limit_exceeded`, while malformed JSON returns 400. The CLI input schema permits only an argv
array. A skill/tool binding is checked independently of what discovery returned.

The MCP facade lists `tool_orchestrator_search_tools` and `tool_orchestrator_execute_tool` with their
input schemas, plus `tool_orchestrator_read_result` when large results are enabled and
`tool_orchestrator_pulse` (optional `group` or `resource_id`) when Pulse is enabled, and
`tool_orchestrator_get_vault` when `secrets` is configured (the execute schema then also
accepts `secret_handles`), `tool_orchestrator_get_schedule` when `schedules` is configured, and
`tool_orchestrator_get_standard` when `standards` is configured. Custom catalog entries without schemas are not falsely presented
as complete MCP tool definitions. Only the configured JSON-response transport is
supported; unsupported SSE/sampling/elicitation capabilities are not advertised.

The HTTP registry provider uses authenticated POST requests. With
`environment` configured, every request to the registry and the other HTTP
integrations also carries `X-KTO-Environment` (for example `prd`), so one
service can answer each environment with its own catalog:

| Port | Request | Response |
| --- | --- | --- |
| `/identity` | Requested agent/session plus original bearer in `X-Runtime-Authorization` | Verified Subject |
| `/bindings` | Subject | Revision and individual tool bindings |
| `/metadata` | Subject and authorized tool IDs | Entry list |
| `/groups` | Verified Subject | Optional groups projected to current individual bindings |
| `/definition` | Subject and one tool ID | Versioned tool definition; optional `injected_arguments` (at most 16 names, 4 KiB each) that KTO writes into the validated arguments for this subject; optional `secret_aliases` (at most 16 alias names) this subject may use with this tool through [GetVault](../features/get-vault.md#registry-contract-secret_aliases) |
| `/credential` | Subject, tool ID/version/target/remote name, secret reference, delegation | Credential with `tool_bound: true`; delegated access also requires `permission_intersection: true` |
| `/credential` with `http_invocation` | The same scope plus the generated invocation ID and finalized arguments after dispatch authorization | A credential tied to that invocation and the finalized arguments |
| `/authorize` | Subject, exact tool context, arguments, delegation | Explicit `allowed` decision |
| `/dispatch-authorize` | Subject, exact definition/arguments/delegation, invocation ID, scope hash, configured approval/audit requirements | Short-lived receipt matching invocation/scope, policy revision and required consumption/audit acknowledgments; see [dispatch authorization](../features/dispatch-authorization.md) |
| `/cache-policy` | Subject, exact tool context, arguments, delegation | Public-data classification, authorization revision, bounded TTL |
| `/task-policy` | Verified root Subject | Explicit delegation ceiling and allowed agent IDs |
| `/internet-policy` | Verified Subject and delegation | Entire current scoped policy `chain`, `verified: true` |
| `/internet-guardrail` | Current policy chain, stage, bounded text | `allowed`, `public_data`, `external_disclosure_approved` |
| `/storage-capability` | Verified administrative proof, exact scope/key/method and ceilings | Bound expiring S3-compatible/Azure/GCS GET/PUT capability |
| `/workspace-snapshot-capability` | Service credential only (no runtime proof); `scope`, `key` (`ws-*`/`wsx-*`), `method` `GET` or `PUT`, `maximum_bytes` | Same capability, for [durable workspace](../features/workspaces.md#durable-workspaces-optional) snapshots; not called when `durable.s3` signs requests with the workload identity |

The integrating services must implement these contracts; pointing the adapter
directly at an unrelated cloud API will not work. Protect service credentials and
the transport with the platform's authenticated service networking. Plain HTTP
configuration assumes an independently protected local/mesh transport.

Definitions classify effects as `read` or `write`. Write execution requires an
explicit platform Policy implementation. The reference executable delegates
approvals through the optional private HTTP policy adapter and rejects writes
when it is absent. Backends must validate the original runtime proof and every
requested resource; a Subject assertion or service token alone is insufficient.

Error responses contain controlled `code` and `message` values. Authentication
fails with 401; forbidden access, or a pulse report for a resource without `accept_reports`, with 403;
an unknown, expired, or foreign result reference, an unknown pulse group, or a pulse route while Pulse
is disabled with 404; a pulse report with an unknown resource, outcome, latency, or time with 400; an
exceeded per-replica pulse report rate with 429;
changed definitions/bindings with 409;
envelope violations with 413; overload, including an exhausted per-user
replica share, with 429; unavailable dependencies with
503; downstream execution failures with 502; and timeouts with 504. Do not use
error messages to return raw upstream credentials, URLs, bodies, or stack traces.

Every 429 response has a `Retry-After` header with the whole seconds to wait
(at least 1), and code `overloaded` except on the durable invocation routes,
which answer with their receipt contract. Causes: the replica's concurrent HTTP
requests or core queue are full; the caller's tenant+actor exceeded its request
rate (`rate_limits`, default 20 requests per second with bursts of 60 per
replica); the source address used up its failed authentications (default 10 per
minute), in which case the identity provider is not called; the identity
verification capacity is busy; the `/metrics` rate is exceeded; or a pulse
report exceeded the per-actor or per-replica sample rate. Clients should wait at
least `Retry-After` and retry with jitter. `/healthz` and `/readyz` are never
rate limited.

No automatic retry is performed for arbitrary side effects. The runtime keeps
model call correlation and idempotency state. Version conflicts require renewed
discovery. Local environment identities are fixtures, not an OIDC verifier.


Optional `trace_context` adds `X-Tool-Trace-ID` to authenticated responses and
bounded correlation IDs to execution events. Incoming trust and target
propagation are explicit; arbitrary baggage and tracestate are not forwarded.
See [the supported privacy profile and its limits](../operations/trace-context.md).
This is log correlation and propagation without a tracing SDK; optional span
export is described in [observability](../operations/observability.md#span-export-otlp).
