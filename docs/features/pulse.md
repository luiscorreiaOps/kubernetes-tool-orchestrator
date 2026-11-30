# Pulse: operational health of models and tools

<sub>🛠️ Model tool · <code>tool_orchestrator_pulse</code> · native, on when <code>pulse</code> is enabled</sub>

A multi-agent runtime usually depends on several LLM providers, MCP servers, and
HTTP tools. When one of them is slow, rate-limited, or down, the runtime finds
out only after a call fails, often after a long timeout. Pulse gives the runtime
a shared, bounded answer before it makes the call:

- Is this model, provider, MCP server, or tool **operational**, **degraded**,
  **offline**, or **unknown** right now?
- When did it go down, and when did it come back?
- Which member of a fallback group should I use instead?

Pulse reports status and recommends. KTO never calls a model for inference on
behalf of the runtime and never switches models itself; the runtime decides.

Pulse is optional. Without a `pulse` block nothing changes: no routes, no
meta-tool, no metrics, no probes.

## How it works

```mermaid
flowchart LR
  subgraph Runtime[Agent runtime]
    A[Agent] -->|1 recommend?group=chat| K
    A -->|3 model call| L1[Primary model]
    A -->|4 report outcome + latency| K
  end
  K[KTO Pulse] -->|2 recommended member| A
  K -. tool executions .-> T[HTTP / MCP / CLI targets]
  K -. optional probes .-> L1
  K -. optional probes .-> L2[Fallback model]
  K -. optional MCP probe .-> M[MCP server]
  K -->|metrics| P[Prometheus]
```

Every monitored **resource** keeps a fixed ring of its latest 512 samples. A
sample is an outcome (`ok`, `error`, `timeout`, `rate_limited`, `unavailable`, `tool_error`)
and a latency. From the samples inside the resource window (default 300
seconds) Pulse computes the state, p50/p95 latency, error and rate-limit rates,
consecutive failures, last success, last failure, and the time of the last state
change. The last 32 transitions are kept with a fixed reason code. Every
transition is also an audit event.

## Signals and their cost

| Signal | Source | Cost |
| --- | --- | --- |
| Passive reports | The runtime posts the outcome of its own model or provider calls to `POST /v1/pulse/report`. | None beyond a small HTTP request. Best signal for models: it is real traffic. |
| Tool executions | Every call KTO dispatches to a target records a sample for the target's resource. | None. Automatic once the target is bound. |
| Orchestrator | The built-in `orchestrator` resource reflects KTO's own slots and queue. | None. Evaluated when read. |
| HTTP probe | `GET`, `HEAD`, or `POST` without a body to a fixed URL, for example a model list. | One small request per interval per replica. Model-list endpoints are normally free. |
| Inference probe | `POST` with a tiny fixed JSON body, for example one output token. | **Billed by the provider** on every probe and every replica. Minimum interval 300 seconds. Use only when nothing cheaper proves the model answers. |
| TCP probe | Connects to `host:port` and closes. | Negligible. Proves reachability only. |
| MCP probe | `initialize`, `notifications/initialized`, and up to `max_pages` (default 8) `tools/list` pages, then closes the session. Never `tools/call`. | A few small requests per interval per replica. |

### State rules

Thresholds are per resource. Zero values select the defaults.

| Threshold | Default | Range |
| --- | --- | --- |
| `degraded_latency_ms` | 5000 | 1–600000 |
| `offline_after_failures` | 3 | 1–100 |
| `error_rate_degraded` | 0.2 | (0, 1] |
| `functional_error_rate_degraded` | 0 (off: rate reported only) | [0, 1] |
| `window_seconds` | `pulse.window_seconds` (300) | 30–3600 |

A `tool_error` sample is a functional failure answered by a reachable target:
an MCP `isError` result, a JSON-RPC `error`, or a report with that outcome. It
resets `consecutive_failures` (the target answered) and is not part of
`error_rate`; it appears as `functional_error_rate`. Because a caller can cause
tool errors with bad input, it only changes the state when
`functional_error_rate_degraded` is set (reason `functional_errors`); enable it
only for resources whose callers are trusted, since otherwise one user's bad
calls could mark a tool degraded for everyone.

The state is decided in this order:

1. `offline` (reason `consecutive_failures`) when the last
   `offline_after_failures` samples are `error`, `timeout`, or `unavailable`. It
   stays offline until a success, even if the window empties.
2. `unknown` (`no_recent_samples`) when the window holds no sample.
3. `degraded` with reason `missing_tools` (MCP probe found expected tools
   missing), `tools_list_too_large` (the MCP tool list exceeded a probe
   limit), `error_rate` (failure share ≥ `error_rate_degraded`), `rate_limited`
   (`rate_limited` share ≥ `error_rate_degraded`), `functional_errors`
   (`tool_error` share ≥ `functional_error_rate_degraded`, when set), or
   `latency` (p95 ≥ `degraded_latency_ms`), checked in that order.
4. Otherwise `operational` (`healthy`).

`rate_limited` samples neither count as nor reset consecutive failures: a
rate-limited provider is degraded, not down. The `orchestrator` resource is
`offline` (`closed`) when the core is shutting down, `degraded` when 90% of the
queue is admitted (`queue_pressure`) or every slot is busy (`saturated`), and
`operational` (`capacity_available`) otherwise.

Tool executions map outcomes as follows: success → `ok`; deadline → `timeout`;
target capacity reached or HTTP 429 → `rate_limited`; dependency unavailable or
HTTP 502/503/504 → `unavailable`; any other downstream failure → `error`.
Failures a caller can cause on purpose are not health signals and record
nothing: policy denials, envelope violations, missing runtime credentials, a
cancelled request, an HTTP 4xx answer other than 408 and 429 (for example a
rejected argument or credential). A tool-level error inside a successful answer
(a JSON-RPC error or an `isError` result) is recorded as `tool_error`, above. A
timeout that fires before the resource's `degraded_latency_ms` is
also ignored, because the deadline came from the caller (a short task budget,
for example) rather than from a slow target. Lower `degraded_latency_ms` for a
target whose own timeout is shorter than that threshold.

## Configuration

```json
"pulse": {
  "enabled": true,
  "auto_targets": true,
  "probe_mcp_targets": true,
  "mcp_probe_interval_seconds": 60,
  "window_seconds": 300,
  "targets": {"crm": "crm-api"},
  "resources": [
    {"id": "chat-primary", "kind": "llm", "name": "Primary chat model", "accept_reports": true,
     "thresholds": {"degraded_latency_ms": 8000, "offline_after_failures": 3, "error_rate_degraded": 0.2},
     "probe": {"type": "http", "url": "https://llm.example.com/v1/models", "interval_seconds": 60,
               "headers": {"Authorization": {"file": "/var/run/secrets/llm/api-key", "prefix": "Bearer "}}}},
    {"id": "chat-fallback", "kind": "llm", "accept_reports": true},
    {"id": "crm-api", "kind": "http", "groups": ["business-tools"]}
  ],
  "groups": [{"id": "chat", "members": ["chat-primary", "chat-fallback"]}]
}
```

| Field | Default | Description |
| --- | --- | --- |
| `enabled` | `false` | Turns Pulse on. |
| `window_seconds` | 300 | Default window for every resource (30–3600). |
| `auto_targets` | `false` | Creates one resource `target:<alias>` per configured target (kind `http`, `mcp`, `cli`, `internet`, or `tool`). In `cli-controller` and `internet-tools` mode the target is `cli` or `internet`. An alias must make a valid id (lowercase); otherwise map it in `targets`. |
| `targets` | none | Binds a target alias to a configured resource instead of an automatic one. |
| `probe_mcp_targets` | `false` | Adds an MCP probe to every automatic resource of an `mcp` target. It sends no credential: for a server that requires one, configure an explicit resource with an MCP probe and header files and bind the target to it in `targets`. |
| `mcp_probe_interval_seconds` | 60 | Interval of those automatic MCP probes (15–3600). |
| `resources` | none | Monitored resources; at most 64 together with automatic ones. |
| `groups` | none | Fallback groups, at most 32, each 1–16 members in preference order. |
| `report_limits` | see below | `per_actor_samples_per_second` (default 32, 1–128) and `per_actor_burst` (default 128, 32–512): passive report samples one tenant+actor may send per replica. |

A resource:

| Field | Description |
| --- | --- |
| `id` | 1–64 characters `[a-z0-9._:-]`, starting with a letter or digit. `orchestrator` and the `target:` prefix are reserved. Ids become metric labels: never put user data in them. |
| `kind` | `llm`, `provider`, `mcp`, `http`, `tool`, `cli`, `internet`, `orchestrator`, or `custom`. |
| `name` | Optional display name (up to 128 bytes). |
| `groups` | Optional group memberships (up to 8); the resource joins each group after its listed members. |
| `accept_reports` | Lets an authenticated runtime report samples for it. Default `false`. |
| `accept_reports_from` | Optional list of up to 128 tenant IDs allowed to report for it (requires `accept_reports`). Reports from any other tenant get 403. Without it every authenticated tenant may report. |
| `thresholds` | See [state rules](#state-rules). |
| `probe` | Optional active probe, below. |

A probe:

| Field | Description |
| --- | --- |
| `type` | `http`, `inference`, `tcp`, or `mcp`. |
| `url` | `http`, `inference`, `mcp`: absolute URL without user info or fragment. HTTPS is required unless `allow_http` is `true`. Query strings are allowed (for example `api-version`). |
| `address` | `tcp` only: `host:port`. |
| `method` | `http` only: `GET` (default), `HEAD`, or `POST` without a body. `inference` always uses `POST`. |
| `body` | `inference` only and required: a JSON body up to 4 KiB, sent with `Content-Type: application/json`. |
| `expected_status` | `http` and `inference`: accepted status codes (default any 2xx). Otherwise 429 → `rate_limited`, 502/503/504 → `unavailable`, others → `error`. |
| `expected_tools` | `mcp` only: tool names that must be listed (up to 64). Any missing → `degraded` (`missing_tools`). |
| `headers` | Up to 8. Each is `{"file": "/path"}` (read on every probe, so rotated Secrets apply), optionally with `"prefix": "Bearer "`, `{"value": "..."}` for non-secret values, or `{"oauth2": {"token_url", "client_id", "client_secret_file", "scope"}}` for an application token (see below). Names that look like credentials (containing `auth`, `key`, `token`, `secret`, `cookie`, `pass`, `credential`, `signature`, `session`, `jwt`, or `bearer`) must use `file`. A header file must be a regular file of at most 4 KiB whose trimmed content has no control characters. Framing and protocol headers (`Host`, `Content-Type`, `Accept`, `Mcp-Session-Id`, and similar) are reserved. |
| `interval_seconds` | 15–3600 (default 60); `inference` 300–3600 (default 300). A random jitter of up to 10% spreads probes. The first run is delayed by a random time of up to 15 seconds, or up to the whole interval for `inference`, so restarts and crash loops do not add billed calls. |
| `timeout_seconds` | 1–10 (default 5). |
| `allow_http` | Permits a plaintext `http://` URL, for in-cluster or local endpoints. |
| `max_page_bytes` | `mcp` only: bytes read per `tools/list` page, default 1 MiB (1 B–8 MiB). |
| `max_total_bytes` | `mcp` only: bytes read over all pages of one probe, default 4 MiB (up to 16 MiB). |
| `max_pages` | `mcp` only: `tools/list` pages per probe, default 8 (1–16). |
| `max_tools` | `mcp` only: tools counted per probe, default 4096 (1–8192). |

Probes run in a background loop started with the service; at most 4 run at a
time and a probe never overlaps itself. HTTP, inference, and MCP probes go
through the [outbound policy](../deployment/corporate-proxy.md): with a
corporate proxy, plaintext targets must be listed in `bypass_hosts`. Redirects
are never followed, at most 64 KiB of an HTTP response is read and discarded,
and no response body is stored. TCP probes connect directly; use them for
private endpoints. A missing or invalid header file records an `error` sample.
Invalid configuration stops startup with an error that names the field.

## Presets

These are configuration examples, not built-in vendors. Check the provider's
current documentation for paths and versions.

**Local OpenAI-compatible server** (vLLM, llama.cpp server, LM Studio, and
similar):

```json
{"id": "local-llm", "kind": "llm", "accept_reports": true,
 "probe": {"type": "http", "url": "http://llm.models.svc:8000/v1/models", "allow_http": true, "interval_seconds": 30}}
```

**Ollama**:

```json
{"id": "ollama", "kind": "llm", "accept_reports": true,
 "probe": {"type": "http", "url": "http://ollama.models.svc:11434/api/tags", "allow_http": true, "interval_seconds": 30}}
```

**Anthropic API** (the model list is not billed):

```json
{"id": "anthropic", "kind": "provider", "accept_reports": true,
 "probe": {"type": "http", "url": "https://api.anthropic.com/v1/models", "interval_seconds": 60,
           "headers": {"x-api-key": {"file": "/var/run/secrets/anthropic/api-key"}, "anthropic-version": {"value": "2023-06-01"}}}}
```

**Azure OpenAI** (lists the models available to the resource):

```json
{"id": "azure-openai", "kind": "provider", "accept_reports": true,
 "probe": {"type": "http", "url": "https://<resource>.openai.azure.com/openai/models?api-version=2024-10-21", "interval_seconds": 60,
           "headers": {"api-key": {"file": "/var/run/secrets/azure-openai/api-key"}}}}
```

**Any MCP server** (Streamable HTTP):

```json
{"id": "docs-mcp", "kind": "mcp",
 "probe": {"type": "mcp", "url": "https://docs-mcp.example.com/mcp", "interval_seconds": 60, "expected_tools": ["search", "fetch"],
           "headers": {"Authorization": {"file": "/var/run/secrets/docs-mcp/token", "prefix": "Bearer "}}}}
```

**Opt-in inference probe** (billed on every run and replica):

```json
{"id": "chat-primary", "kind": "llm", "accept_reports": true,
 "probe": {"type": "inference", "url": "https://llm.example.com/v1/chat/completions", "interval_seconds": 900,
           "body": {"model": "<model>", "max_tokens": 1, "messages": [{"role": "user", "content": "ping"}]},
           "headers": {"Authorization": {"file": "/var/run/secrets/llm/api-key", "prefix": "Bearer "}}}}
```

**Model gateway with an application token**: when the runtime calls the model
through a gateway with its own application token (OAuth 2.0 client
credentials, for example from Okta or Entra ID), the probe can get the same
kind of token and call the same URL the runtime uses, for example a Bedrock
Converse stream behind the gateway. The client secret stays in a mounted file;
the token is requested with the client credentials grant (HTTP Basic client
authentication) through the outbound policy and cached until a minute before
it expires:

```json
{"id": "chat-gateway", "kind": "llm", "accept_reports": true,
 "probe": {"type": "inference", "url": "https://<gateway>/v2/model/<model-id>/converse-stream", "interval_seconds": 900,
           "body": {"messages": [{"role": "user", "content": [{"text": "ping"}]}], "inferenceConfig": {"maxTokens": 1}},
           "headers": {"Authorization": {"prefix": "Bearer ",
                                         "oauth2": {"token_url": "https://<identity-provider>/oauth2/v1/token",
                                                    "client_id": "<client-id>",
                                                    "client_secret_file": "/var/run/secrets/gateway/client-secret",
                                                    "scope": "<scope>"}},
                       "user-id": {"value": "kto-probe"}}}}
```

Only the status code is checked; the streamed answer is read up to 64 KiB and
discarded. The probe makes one billed call per interval and replica, so keep
the interval long and `max_tokens`/`maxTokens` at 1. A token the identity
provider refuses, or an invalid answer from it, fails the probe with cause
`credential_token`; an unreadable secret file with `credential_file`. Use this
only when the gateway accepts an application token for this call: a gateway
that requires the end user's token cannot be probed this way.

**Amazon Bedrock**: Pulse probes are not signed (only execution targets
support `aws_sigv4`), so Pulse does not probe Bedrock directly. Configure the model as a resource with `accept_reports: true`
and report the outcome of every Converse or InvokeModel call from the runtime
(throttling as `rate_limited`, service errors as `unavailable`). That passive
signal reflects the real quota and Region of your calls. If you also need an
independent check, run it outside KTO (for example a scheduled job with AWS
credentials that calls a Bedrock control-plane read API) and post its result as
a report.

## MCP server status

The `mcp` probe talks to a server the way the executor does: it sends
`initialize` and negotiates protocol `2025-11-25`, `2025-06-18`, or
`2025-03-26`; accepts JSON or event-stream answers; sends
`notifications/initialized`; reads `tools/list` pages within the probe limits
(`max_page_bytes`, `max_total_bytes`, `max_pages`, `max_tools`; by default 8
pages, 1 MiB each, 4 MiB and 4096 tools in total); and closes the session with
`DELETE` when the server returned a session id. It never sends `tools/call`. The
resource then shows `tools_available` and, with `expected_tools`,
`missing_tools`.

A server that returns all its tools in one large page is accepted up to
`max_page_bytes`. When a page is larger than the remaining byte budget, more
tools are listed than `max_tools`, or a cursor remains after `max_pages`, the
list is truncated, not failed: the sample is recorded as `ok` with its latency,
the resource becomes `degraded` with reason `tools_list_too_large`, and the
status shows `"list_truncated": true` with the number of tools actually read.
Expected tools that were not seen in a truncated list are not reported as
missing, because they may be past the limit. Raise the limits for that resource
when its catalog is legitimately large.

With `auto_targets`, an MCP target gets both signals: passive samples from real
tool calls and, with `probe_mcp_targets`, this probe. `GET /v1/pulse` and the
meta-tool summarize all MCP resources, for example
`"mcp": {"available": 4, "total": 4, "summary": "4/4 MCP servers available"}`,
and every group, for example `"summary": "1/2 models available"`. Available
means `operational` or `degraded`.

The probe sends only the headers configured for the resource: it does not sign
with `aws_sigv4` nor add an `azure_entra` token. Do not enable
`probe_mcp_targets` for targets that require either; their passive samples from
real calls still apply.

## API

All routes require the normal runtime authentication. With Pulse disabled they
return 404 `not_found`.

| Method/path | Request | Result |
| --- | --- | --- |
| `GET /v1/pulse` | optional `?group=<id>` | `resources` with state, metrics, last change and history; `groups`; `mcp`; `replicas`; `partial` |
| `GET /v1/pulse/recommend` | `?group=<id>` | `recommended` (id or `null`), `reason`, `members` |
| `POST /v1/pulse/report` | `{"samples": [{"resource_id", "outcome", "latency_ms", "observed_at"?, "input_tokens"?, "output_tokens"?, "cost_micros"?}]}` | `{"accepted": n}` |

Views never include URLs, headers, file paths, or report contents. A report
holds 1–32 samples and is all-or-nothing. `outcome` is `ok`, `error`,
`timeout`, `rate_limited`, `unavailable`, or `tool_error`. Optional usage:
`input_tokens` and `output_tokens` 0–10,000,000 and `cost_micros` (millionths
of the deployment's currency unit) 0–1,000,000,000; KTO sums them per resource
(`usage` in the view) and never reads a provider account. `latency_ms` is 0–600000;
`observed_at` (RFC 3339, optional) must lie inside the resource window and at
most 30 seconds in the future. Each tenant+actor may report 32 samples per
second with bursts of 128 per replica (`report_limits`), and every caller
together at most 128 samples per second with bursts of 512 per replica, so one
actor cannot use up the shared rate alone. At most 1024 reporting actors are
tracked per replica. Errors: 400 `invalid_arguments` (bad JSON, unknown field,
unknown resource, bad outcome, latency, or time), 403 `forbidden` (the resource
does not accept reports, or not from the caller's tenant), 404 `not_found`
(unknown group or Pulse disabled), 429 `overloaded` with `Retry-After` (report
rate exceeded). Reports also count against the caller's request rate
(`rate_limits`).

### Recommendation

`recommend` is deterministic:

1. The first `operational` member in preference order (`reason: operational`).
2. Else the `degraded` member with the lowest error rate, then the lowest p95
   latency, then preference order (`best_degraded`).
3. Else the first `unknown` member, which has no recent data
   (`unverified`). A fallback that is rarely used stays unknown; treat it as
   untested rather than down.
4. Else none: `recommended` is `null` and `reason` is `no_available_member`.

### Meta-tool

When Pulse is enabled the MCP facade also lists `tool_orchestrator_pulse` with
the optional arguments `group` and `resource_id`. It returns a compact summary:
state, since, error rate, and p95 per resource, the group and MCP aggregates,
and, with `group`, the recommendation. Agents can use it to explain a fallback
or to avoid a tool that is offline.

## Runtime integration

Report every model call and ask before choosing a model:

```python
import time
from kto_client import KTOClient  # examples/agent-runtimes/kto_client.py

kto = KTOClient("http://tool-orchestrator-api.tool-orchestrator-system.svc:8080", user_token)
MODELS = {"chat-primary": call_primary, "chat-fallback": call_fallback}  # your model clients

def chat(messages):
    choice = kto.recommend("chat")["recommended"] or "chat-primary"
    started = time.monotonic()
    try:
        answer = MODELS[choice](messages)
        outcome = "ok"
        return answer
    except RateLimitError:
        outcome = "rate_limited"
        raise
    except ServiceUnavailableError:
        outcome = "unavailable"
        raise
    except TimeoutError:
        outcome = "timeout"
        raise
    except Exception:
        outcome = "error"
        raise
    finally:
        kto.report(choice, outcome, (time.monotonic() - started) * 1000)
```

Cache the recommendation for a few seconds if your call rate is high, and batch
reports (up to 32 samples) when convenient. Reporting is best effort: a failed
report must never fail the user's turn.

## Multiple replicas

Each replica keeps its own samples and runs its own probes, so N replicas probe
N times. A passive report lands on the replica that receives it. When
[`large_results.peer_service`](large-results.md) is configured, `GET /v1/pulse`,
`recommend`, and the meta-tool also fetch the local view of every current
replica resolved by that headless Service (at most 16, 2-second timeout, with
the caller's credentials and a forwarding header that prevents loops) and merge
them: the state is the most severe known state of any replica (`unknown` only
when every replica is unknown), rates are weighted by samples, p50/p95 come from
the summed `latency_buckets` histograms of all replicas (the upper bound of the
bucket holding the percentile; bounds 10 ms to 600 s), and history is the newest
transitions across replicas. A peer that sends no histogram falls back to the
worst replica's value. A peer that does
not answer marks the view `"partial": true`. Peer answers are validated: only
resources the local configuration defines are merged, each once per peer, names
and kinds always come from the local configuration, unknown states and reason
codes are dropped, numbers are clamped, and missing tools are kept only when
they are configured `expected_tools`. The forwarding header only selects the
local view; a client that sends it receives an unmerged answer and gains
nothing. Without a peer service each replica
answers from its own view.

## Metrics and alerts

| Metric | Description |
| --- | --- |
| `tool_orchestrator_pulse_state{resource,state}` | 1 for the current state of each resource, 0 for the other three states |
| `tool_orchestrator_pulse_latency_p95_seconds{resource}` | p95 latency over the resource window |
| `tool_orchestrator_pulse_transitions_total{resource}` | State changes since the process started |
| `tool_orchestrator_pulse_functional_error_rate{resource}` | Share of `tool_error` samples in the window |
| `tool_orchestrator_pulse_reported_tokens_total{resource,direction}` | Reported `input` and `output` tokens since the process started |
| `tool_orchestrator_pulse_reported_cost_micros_total{resource}` | Reported cost since the process started |

A failed probe also sets `last_failure_cause` in the view: `timeout`,
`connection`, `tls`, `proxy`, `egress_denied`, `credential_file`,
`credential_token`, `request_invalid`, or `http_<status>`. The cause is a fixed code, never error
text, so an offline alert can say whether the proxy, a 403, or a timeout failed.

Resource labels are operator-configured ids, at most 64 plus `orchestrator`, so
cardinality is bounded. The reference rules in
[`prometheus-rules.yaml`](../../deploy/observability/prometheus-rules.yaml) add
`ToolOrchestratorPulseResourceOffline` (offline for 2 minutes),
`ToolOrchestratorPulseResourceDegraded` (degraded for 10 minutes), and
`ToolOrchestratorPulseResourceFlapping` (more than 6 changes in 30 minutes).

Each transition emits an audit event with `component: "pulse"`,
`outcome: "pulse_state_changed"`, `resource`, `from_state`, `to_state`, and
`reason`.

## Security

- Probe URLs, addresses, and headers are fixed in the service configuration.
  Nothing a runtime or model sends can change where KTO connects.
- Secrets come only from mounted files, are read per probe, and never appear in
  views, events, metrics, or logs. Probe failures keep only an outcome, never
  the response or error text.
- Only resources with `accept_reports: true` take reports, from authenticated
  runtimes, with a per-actor bound and a per-replica bound shared by every
  caller. Samples are not scoped to a tenant: a runtime that can report can
  steer recommendations for those resources for everyone. Limit reporters with
  `accept_reports_from` and enable reports only for runtimes you trust with
  that.
- Tool executions record only failures a caller cannot choose (see
  [state rules](#state-rules)), so calling a tool with bad arguments, a bad
  credential, a tiny deadline, or a cancelled request cannot mark it offline.
- Every structure is bounded: resources, groups, samples, history, report size
  and rate (per actor and per replica), tracked reporters, probe concurrency,
  headers, bodies, response reads, and MCP tool lists.
