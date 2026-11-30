# Configuration reference

Every component is the same `tool-orchestrator` binary started with one JSON file:

```bash
tool-orchestrator /etc/tool-orchestrator/config.json
```

The file holds references and metadata only. Credential values come from
mounted files or environment variables named in the file, never from the file
itself. Unknown keys and out-of-range values stop startup. For a checklist of
what each environment supplies (blocks per mode, mounted files, environment
variables, manifest placeholders), see [what to fill in](environment.md).

## Service

Unknown fields stop startup, at the top level and inside the typed blocks
(`targets`, `large_results`, `result_cache`, `pulse`, `rate_limits`, `otlp`,
`outbound`, `durable_inbox`, `dispatch_guard` and the others), with two
exceptions. An unknown field inside `registry` (and its `upstream`), `auth`,
`credentials`, `policy`, `internet_policy` or `task_policy` is logged at
startup as `toolorchestrator config warning: <block>: json: unknown field
"<name>"` and ignored, so a misspelled `required_groups` would not apply; fix
every warning, a future release will reject these fields too. Unknown fields
inside `cli` and `internet` are currently ignored without a warning.

| Field | Default | Description |
| --- | --- | --- |
| `mode` | required | `tool-api` (HTTP/MCP tools), `cli-controller` (isolated CLI sessions), `internet-tools` (search and page reading), `durable-coordinator` (optional durable invocations), or `schedule-coordinator` (the single GetSchedule coordinator). |
| `environment` | none | Deployment environment, for example `dev`, `hml` or `prd` (lowercase, up to 32 characters). Written as `environment` on every audit event, as `deployment.environment.name` on spans, and sent to the registry and other HTTP integrations as `X-KTO-Environment`. See [multiple environments](../deployment/environments.md). |
| `listen` | `:8080` | Listen address. |
| `concurrency` | `8` | Executions running at once in this replica. |
| `queue_size` | `64` | Calls admitted per replica, running or waiting (at least `concurrency`). A call waits at most 500 ms for a slot. |
| `per_actor_concurrency` | `max(1, concurrency/4)`, at most 8 (`min(max_pods_per_user, concurrency)` in `cli-controller`) | Running calls one tenant+actor may hold in this replica, so one user cannot occupy every slot. |
| `batch_parallelism` | `min(concurrency, 8)` (`max_pods_per_user` in `cli-controller`) | Parallel calls inside one `/v1/execute-batch` request. |
| `batch_events_enabled` | `false` | Optional HTTP NDJSON delivery of batch results by completion. See [batch events](../features/batch-events.md). |
| `otlp` | none | Span export to an OTLP/HTTP endpoint: `endpoint` (https; `allow_http` for a node-local agent), `service_name` (default `kto`), `headers_file`. See [span export](../operations/observability.md#span-export-otlp). |
| `revocation_check_seconds` | `0` (off) | Every N seconds (1–60), recheck running executions and cancel those whose tool is no longer bound to the agent or is denied by a feature flag; the call returns `forbidden` ("tool access revoked during execution"). An unavailable registry or flag source never cancels, and a version change lets the call finish. Cancellation stops the call and, for workspace commands, the command; it does not undo effects already made downstream. |
| `session_budget` | none | Per-chat usage cap: `max_tokens` and/or `max_cost_micros` within `window_seconds` (default 86400, 60–604800). Usage comes from Pulse reports of the verified caller (requires `pulse`). Over a limit, that chat's tool executions are refused with `limit_exceeded` (413) and `GET /v1/budget` returns `exhausted: true` so the runtime stops calling models. Enforced per replica, at most 4,096 chats tracked (the least recently active is forgotten first). |
| `search_rank_by_outcomes` | `false` | Multiply each search match's text score by the tool's observed reliability on this replica (0.5–1): target failures, timeouts and unavailability lower it; invalid arguments and denials do not, so a caller cannot sink a tool with bad calls. Tools without executions keep full weight. |
| `audit_required` | `false` | Refuse an execution (503 `unavailable`) when its audit event cannot be reserved in the audit queue, instead of running it without a record. The queue writes to stdout; durable retention is the log pipeline's job. |
| `audit_required_for` | `all` | With `audit_required`: `all` reserves for every execution; `write` only for tools whose effect is `write`, so a read still runs when the queue is full (its event then counts as dropped). Needs `audit_required: true`. |
| `timeout_seconds` | `5` | Per-call deadline, at most 120 seconds. |
| `memory_target_mib` | `96` | Go soft memory target (32–8192); keep it below the container memory limit. |
| `metrics_token_file` | none | File with the collector bearer for `/metrics`, 24-256 characters. Without it, or with a shorter or longer token, `/metrics` is closed. |
| `outbound` | direct | Optional corporate proxy for outbound calls; see [corporate proxy](../deployment/corporate-proxy.md). |
| `schema_cache` | disabled | Optional bounded compilation reuse; never caches grants or credentials. See [schema compilation](../features/schema-compilation.md). |
| `trace_context` | disabled | Optional bounded traceparent correlation; incoming trust and per-target propagation are explicit. See [trace context](../operations/trace-context.md). |
| `tool_flags` | absent | Restrictive flags by tool/context/cohort, native private journal or generic HTTP source. See [tool flags](../features/tool-flags.md). |
| `dispatch_guard` | absent | Optional final invocation-bound approval/audit gate; see [dispatch authorization](../features/dispatch-authorization.md). |
| `result_cache` | disabled | Optional result cache for public read tools; see [cache](../reference/cache.md). |
| `large_results` | disabled | Page results above a size budget instead of rejecting them; see [large results](../features/large-results.md). |
| `pulse` | disabled | Operational health of models, providers, MCP servers, and tools, with fallback recommendations; see [Pulse](../features/pulse.md). |
| `standards` | disabled | `tool_orchestrator_get_standard` (`tool-api` mode only): conformance profiles checked by an isolated validator service; profiles in enforce mode refuse guarded tool calls whose content violates them. See [GetStandard](../features/get-standard.md). |
| `datadog_logs` | disabled | `{"service", "version"}`: adds `dd.service`, `dd.env`, `dd.version`, `dd.trace_id`, `dd.span_id` to audit lines for Datadog log and trace correlation. See [dashboards](../operations/dashboards.md). |
| `schedules` | disabled | `tool_orchestrator_get_schedule`: on `tool-api` replicas the coordinator URL and service token; in `schedule-coordinator` mode the encrypted journal, the agent-runtime endpoint and the limits. See [GetSchedule](../features/get-schedule.md). |
| `secrets` | disabled | `tool_orchestrator_get_vault` (`tool-api` mode only): operator aliases for AWS Secrets Manager, Parameter Store, or Vault KV v2 values injected into one header of approved `http`/`mcp` targets through single-use handles; strict validation, `require_audit` on by default. See [GetVault](../features/get-vault.md). |
| `rate_limits` | defaults below | Request-rate and authentication-flood limits; see [rate limits](#rate-limits-rate_limits). |
| `result_reveal` | all masked | Personal-data categories that specific tools return unmasked; see [result reveal](#result-reveal-result_reveal). |

**Sizing.** The defaults are conservative. Tools mostly wait on the network, so
production replicas usually run well with `"concurrency": 32`, `"queue_size": 128`
and `"per_actor_concurrency": 8`, scaled out to more replicas (each replica adds
its own slots). `concurrency` can go up to 64 per replica; raise the container
CPU and memory limits with it and measure p95 latency before going higher. The
16-call batch limit is per request: send several batches concurrently or use a
task plan (up to 64 calls) for larger fan-out.

Exact ceilings live in [`pkg/orchestrator/limits.go`](../../pkg/orchestrator/limits.go) and
are explained in [capacity](../operations/capacity.md).

## Rate limits: `rate_limits`

Every authenticated route (`/v1/*`, `/mcp`, and the durable `/v1/invocations`)
is rate limited per verified tenant+actor in each replica. Before the identity
provider is called, each source address may fail authentication only a few
times per minute, and the number of identity verifications running at once is
capped. `/healthz` and `/readyz` are exempt; `/metrics` keeps its bearer check
and has a small global rate. Every field is optional:

```json
"rate_limits": {
  "requests_per_second": 20,
  "burst": 60,
  "failed_auth_per_minute": 10,
  "identity_concurrency": 8,
  "metrics_requests_per_second": 2,
  "trusted_proxies": ["10.0.0.0/8"]
}
```

| Field | Default | Range | Description |
| --- | --- | --- | --- |
| `requests_per_second` | `20` | 1–500 | Sustained requests per tenant+actor per replica. |
| `burst` | `60` | 1–1000 | Requests per tenant+actor allowed at once. |
| `failed_auth_per_minute` | `10` | 1–600 | Failed authentications per source per minute (also the burst). A source that used them up gets 429 without reaching the identity provider until one refills. |
| `identity_concurrency` | `8` | 1–32 | Identity verifications running at once per replica; excess requests get 429 immediately. |
| `metrics_requests_per_second` | `2` | 1–20 | `/metrics` requests per second per replica, burst twice the rate. |
| `trusted_proxies` | none | up to 32 CIDRs | Proxies whose `X-Forwarded-For` is believed when choosing the source. Without it the source is always the TCP peer address. |

A rejected request gets HTTP 429 with code `overloaded` and a `Retry-After`
header in seconds. At most 4,096 actors and 4,096 sources are tracked per
replica. Requests that one KTO component forwards to another (for example the
API to the CLI controller, or a peer read) count against the same actor in the
receiving component as well. Behind an ingress or L7 proxy, set
`trusted_proxies`; otherwise every client shares the proxy's address for the
failed-authentication limit. All limits are listed in
[capacity](../operations/capacity.md#limits-and-abuse-protection).

## Result reveal: `result_reveal`

KTO masks sensitive values in every tool result before the model sees it, by
field name (`email`, `phone`, `full_name`, `token`, ...) and by text pattern
(e-mail addresses, phone numbers, CPF/CNPJ, card numbers, AWS keys, JWTs,
bearer tokens, private keys). When an agent needs a personal-data value from a
specific tool, list the categories that tool may return unmasked, keyed by
tool ID:

```json
"result_reveal": {
  "crm.customer_lookup": ["email", "phone"],
  "delivery.address_check": ["address", "name"]
}
```

| Category | Field names | Text patterns |
|---|---|---|
| `email` | `email` | e-mail addresses |
| `phone` | `phone` | international phone numbers |
| `name` | `full_name`, `fullname` | none |
| `address` | `address` | none |
| `birth_date` | `birth_date` | none |
| `national_id` | `cpf`, `cnpj`, `ssn`, `passport` | CPF, CNPJ, SSN |
| `payment` | `credit_card`, `card_number`, `bank_account`, `iban` | card numbers |

- Credentials (`password`, `secret`, `token`, `api_key`, `authorization`,
  private keys, JWTs, bearer values, AWS keys) and the tool's own credential
  are always masked. Asking to reveal them, or any unknown category, fails
  startup.
- The same rule applies to inline, cached, paged and streamed results.
- Tools not listed keep every category masked. Keys must match tool IDs
  exactly; an ID that matches no tool is accepted and has no effect.
- A bare run of digits is masked as a CPF or CNPJ only when its check digits
  are valid, and as a card number only with an issuer prefix 2-6 and a valid
  Luhn checksum, so timestamps and numeric IDs stay readable. Punctuated
  documents (`123.456.789-01`) are always masked. JSON numbers follow the same
  rules on every path.

## Identity: `auth`

| `kind` | Use |
| --- | --- |
| `oidc` | Production. Verifies the runtime's OIDC access token locally against the issuer's JWKS. Tenant is static (`tenant`) or a claim (`tenant_claim`), actor comes from `actor_claim` (default `sub`), and agent and session come from the required `X-Product-Agent-ID` and `X-Chat-Session-ID` headers. Agent access is enforced by the registry's agent bindings. See [OIDC authentication](../deployment/oidc.md). |
| `http` | Production with a custom identity service. Calls your identity service (`/identity`) with the runtime's bearer and receives the verified tenant, actor, agent, and session. See [contracts](../reference/contracts.md). |
| `env` | Local development only. `identities` maps a token held in an environment variable (`token_env`) to a fixed subject. |

Private HTTP providers accept `endpoint` plus exactly one of `token_file`
(preferred; rotated from a mounted Secret) or `token_env`.

## Catalog: `registry`

| `kind` | Use |
| --- | --- |
| `memory` | A `snapshot` with `tools` and `agents` in the file. Good for small, static catalogs. |
| `http` | Production. Calls your existing tool registry (`/bindings`, `/metadata`, `/definition`). |
| `kubernetes` | Optional ToolDefinition/ToolExecutionPolicy CRDs on top of an `upstream` registry; see [catalog administration](../features/catalog-administration.md). The API needs a Kubernetes identity for it: Helm `catalog.enabled` or `deploy/api-catalog` ([register a tool](register-a-tool.md#option-c-kubernetes-crds)). |

A tool definition:

| Field | Description |
| --- | --- |
| `tool_id`, `name`, `description` | Identity and the text used by search. |
| `version` | Immutable execution version. Callers must send the version they discovered. |
| `input_schema` | Inline JSON Schema (Draft 7 profile). `$ref`, `$defs` and `$id` are rejected: write the schema inline. |
| `target` | Alias of an entry in `targets` (or `cli` in the CLI controller). |
| `remote_name` | Tool name at the target (MCP tool name, HTTP operation, or CLI skill). |
| `effect` | `read` or `write`. Writes require a configured approval `policy`. |
| `secret_ref` | Optional. Resolved per call through `credentials`; never shown to the model. |
| `groups` | Optional organizational labels, set on the memory registry record next to `definition` (`registry.snapshot.tools[].groups`), not inside it. Groups never grant access. |

An agent binding lists `tenant_id`, `agent_id`, `actors`, a `revision`, and
`bindings` of `{tool_id, remote_name}`. Increase `revision` whenever bindings
change; queued calls recheck it before dispatch.

## Execution targets: `targets` (mode `tool-api`)

```json
"targets": {
  "crm": {"kind": "http", "url": "http://crm-tools.tools.svc:8080/execute"},
  "docs": {"kind": "mcp", "url": "http://docs-mcp.tools.svc:8080/mcp", "concurrency": 8},
  "cli": {"kind": "toolorchestrator", "url": "http://tool-orchestrator-cli-controller.tool-orchestrator-system.svc:8080/v1/execute", "forward_runtime_authorization": true}
}
```

| Field | Description |
| --- | --- |
| `kind` | `http` (POST `{"name","arguments"}`), `mcp` (Streamable HTTP; JSON or event-stream responses; protocol 2025-11-25, 2025-06-18, or 2025-03-26, negotiated on `initialize`), or `toolorchestrator` (another orchestrator component, usually the CLI controller). |
| `url` | Server-side URL. Models and callers can never supply or change it. |
| `concurrency` | In-flight calls to this target per replica (1–16, default 4). A slow target cannot consume other targets' capacity. |
| `credential_headers` | Headers that carry the tool credential resolved for the call. Default `["Authorization"]` (sent as `Bearer <credential>`); other names get the raw value, e.g. `["X-User-Token"]` for a gateway whose interceptor reads the user token there. Verified-context and transport headers cannot be used. |
| `aws_sigv4` | Optional `{"service": "bedrock-agentcore", "region": "us-east-1"}` for an `https` `http` or `mcp` target with AWS IAM inbound authorization. Every request (including MCP `initialize` and session cleanup) is signed with temporary credentials from the pod's workload identity: EKS Pod Identity or IRSA (`AWS_ROLE_ARN` + `AWS_WEB_IDENTITY_TOKEN_FILE`, exchanged with STS through the outbound policy). Static access keys are never read; without workload identity the service does not start. Use `credential_headers: ["X-User-Token"]` alongside it, since SigV4 takes the `Authorization` header. |
| `azure_entra` | Optional `{"scope": "<resource-app-id>/.default", "on_behalf_of": false, "header": "Authorization"}` for an `https` `http` or `mcp` target that accepts Microsoft Entra ID tokens (for example Azure DevOps, Microsoft Graph, Azure API Management or Azure Functions with Entra authentication). The token comes from the pod's Azure Workload Identity (`AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_FEDERATED_TOKEN_FILE`, optional `AZURE_AUTHORITY_HOST`): the federated service-account token is the client assertion, so no client secret or certificate is stored; without that identity the service does not start. By default it is the service's own token (client credentials). With `on_behalf_of: true` the caller's verified bearer, which must be an Entra access token issued to this service's client ID, is exchanged for a token that acts as that user, so the target applies the user's own permissions; it is sent only to the identity platform, never to the target. A refused exchange (consent, conditional access, expired user token) returns `forbidden` and does not count against the target's health. Tokens are cached until five minutes before expiry, on-behalf-of tokens per user token and scope (at most 1,024). `header` defaults to `Authorization` (`Bearer <token>`); another name receives the raw token. It cannot share a header with `credential_headers`, nor be combined with `aws_sigv4`. |
| `stream_results` | Optional for `http` targets with large results enabled: the first page of a large result returns while the rest is still arriving; only redacted text is published. See [large results](../features/large-results.md#streamed-results-optional). |
| `session_pool` | Optional for `mcp` targets: `{"max_sessions": 256, "idle_seconds": 300, "max_age_seconds": 1800}`. Without it each call opens a session (`initialize`, `notifications/initialized`), sends `tools/call` and closes it. With it, an initialized session is kept for the next call of the same tenant, actor, product agent and chat with the same resolved credential (the key includes a digest of the credential, so rotation opens a new session); it is never shared between identities, and authorization and credential resolution still run on every call. A session serves one call at a time. Only an HTTP 404 (session unknown to the server, so the call was not processed) opens a new session and sends the call once more; any other failure closes the session and is returned without a retry. Tool and JSON-RPC errors keep the session. Expired and evicted sessions are dropped; one found expired by its own context is closed with `DELETE`. Servers that return no session ID keep working, one session per call. `max_sessions` 1-1024; `idle_seconds` <= `max_age_seconds` <= 3600. Metrics: `tool_orchestrator_mcp_sessions_total{target,event}` and `tool_orchestrator_mcp_sessions_idle{target}`. |
| `forward_runtime_authorization` | `toolorchestrator` targets only. Forwards the already verified runtime bearer so the downstream component authenticates the same user and agent. Tools routed this way must not set `secret_ref`. |

## Tool credentials: `credentials`

`http` calls your secret broker (`/credential`) for the exact subject, tool,
version, and `secret_ref`. `env` maps `tenant/actor/tool_id/secret_ref` keys to
environment variable names for local use. Credentials reach only the headers
named by the target's `credential_headers` (default `Authorization`).

## CLI sessions: `cli` (mode `cli-controller`)

```json
"cli": {
  "namespace": "tool-orchestrator-sessions",
  "service_account": "tool-orchestrator-session-sa",
  "seccomp_profile": "tool-orchestrator-session.json",
  "max_pods_per_user": 2,
  "skills": {
    "report-cli": {
      "image": "registry.example.com/report-cli@sha256:<digest>",
      "commands": ["summarize", "convert"],
      "timeout_seconds": 30, "memory_mi": 128, "cpu_milli": 250, "disk_mi": 16,
      "warm": {"min_idle": 1, "max": 2, "idle_seconds": 120, "fallback": "cold"}
    }
  }
}
```

| Field | Description |
| --- | --- |
| `namespace`, `service_account` | Session namespace and its token-less service account. |
| `seccomp_profile` | Localhost profile file installed on session nodes. |
| `image_pull_policy` | `IfNotPresent` (default) or `Never` for images already present on the nodes (pre-pulled). `Always` is rejected: skill images are pinned by digest. |
| `runtime_class` | Optional sandbox RuntimeClass (required for `user_code` skills). |
| `execution_backend` | `pod` (default), `job` (see [Job execution](../features/job-execution.md)), or `workspace` with a `workspace` block (see [workspaces](../features/workspaces.md)). |
| `max_pods_per_user` | Concurrent sessions per tenant+actor across all replicas (1–8). |
| `skills` | Up to 64 skills. |
| `skills.<name>.image` | Reviewed image pinned by digest. |
| `skills.<name>.commands` | 1–64 allowed `argv[0]` values. No shell is ever used. |
| `skills.<name>.timeout_seconds`, `memory_mi`, `cpu_milli`, `disk_mi` | Per-session bounds: 1–120 s, 32–512 MiB, 10–2000 m, 1–64 MiB (up to 2048 MiB with `workspace.storage: "disk"`). |
| `skills.<name>.background_seconds` | Workspace backend only: lets `start` run a command in the background for up to this long (1–900, within `workspace.lifetime_seconds`). See [background commands](../features/workspaces.md#background-commands). |
| `skills.<name>.warm` | Optional warm pool; see [warm sessions](../features/warm-sessions.md). |

The CLI tool definition uses `"target": "cli"` and `remote_name` equal to the
skill name. Its input schema is `{"argv": [...]}`.

## Operational health: `pulse` (all modes)

```json
"pulse": {
  "enabled": true,
  "auto_targets": true,
  "resources": [
    {"id": "chat-primary", "kind": "llm", "accept_reports": true,
     "probe": {"type": "http", "url": "https://llm.example.com/v1/models",
               "headers": {"Authorization": {"file": "/var/run/secrets/llm/api-key", "prefix": "Bearer "}}}},
    {"id": "chat-fallback", "kind": "llm", "accept_reports": true}
  ],
  "groups": [{"id": "chat", "members": ["chat-primary", "chat-fallback"]}]
}
```

| Field | Description |
| --- | --- |
| `enabled` | Turns Pulse on; off by default. |
| `window_seconds` | Default sample window, 30–3600 (default 300). |
| `auto_targets` | One resource `target:<alias>` per target; tool executions record samples for it. |
| `probe_mcp_targets`, `mcp_probe_interval_seconds` | MCP probe for automatic MCP target resources (default every 60 seconds). |
| `targets` | Binds a target alias to a configured resource instead. |
| `resources` | Up to 64 resources: `id`, `kind`, `name`, `groups`, `accept_reports`, optional `accept_reports_from` (tenant allow-list), `thresholds`, optional `probe` (`http`, `inference`, `tcp`, or `mcp`; MCP probes take `max_page_bytes`, `max_total_bytes`, `max_pages`, `max_tools`). |
| `groups` | Fallback groups with `members` in preference order. |
| `report_limits` | `per_actor_samples_per_second` (default 32, 1–128) and `per_actor_burst` (default 128, 32–512) for passive reports. |

Probe credentials come only from mounted files. All fields, limits, and presets
are in [Pulse](../features/pulse.md).

## Other modes

- `internet-tools`: `internet` and `internet_policy`; see [Internet tools](../features/internet-tools.md).
- `durable-coordinator`: `durable_inbox`; see [durable invocations](../features/durable-invocations.md).
- Task plans (`/v1/tasks/execute`) need a private `task_policy` provider; see [task plans](../reference/task-plans.md).
