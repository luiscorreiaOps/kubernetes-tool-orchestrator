# Bounded capacity

These are application ceilings, not throughput promises. `pkg/orchestrator/limits.go` is the
authoritative executable contract. Configuration may set lower execution limits.

| Resource | Hard ceiling |
| --- | --- |
| Tools in a local snapshot | 4,096 total; 2,048 per tenant |
| Optional organization groups | 128 per tenant; 8 per tool; 64 bytes per group ID |
| Product agents | 1,024 total; 128 per tenant |
| Tenants | 128 |
| Authorized actors per agent | 64 |
| Tool bindings | 128 per agent; 8,192 per snapshot |
| Snapshot/configuration envelope | 4 MiB; the first applicable ceiling wins |
| Auth fixture identities | 1,024 |
| Fixed execution targets | 32 |
| Active HTTP requests | 32 per API replica |
| TCP connections | 128 per API replica |
| Core execution concurrency | 64 maximum; default 8 |
| Admitted core work, including active calls | 256 maximum; default 64 |
| Core execution concurrency per tenant actor | 16 maximum and never above core concurrency; default max(1, concurrency/4) |
| Admitted core work per tenant actor | max(per-actor concurrency, queue size x per-actor concurrency / concurrency) |
| Queue wait | 2 seconds maximum; default 500 ms |
| Execution deadline | 120 seconds maximum; default 5 seconds |
| Search results | 5; serialized response budget 48 KiB |
| Selected input schema | 16 KiB; depth 16; 2,048 nodes; 128 items per collection |
| Arguments/result | 64 KiB; depth 32; 4,096 nodes; 512 items per collection |
| Batch/task plan combined arguments | 256 KiB |
| HTTP request body | 320 KiB: combined arguments plus 64 KiB for envelope fields; larger bodies return 413 `limit_exceeded` |
| Resolved credential | 8 KiB |
| Runtime authorization header | 8 KiB; private integration service credential 2 KiB |
| Service Go memory target | 96 MiB default; configured between 32 and 8,192 MiB |
| Service OS threads | 128; configure a cgroup PID ceiling independently |
| CLI argv | 32 items; 16 KiB combined argument text |
| CLI per-user pods | 8 maximum; operator sets the actual lower limit |
| CLI command time | 120 seconds maximum |
| Skill memory/CPU/workspace | 512 MiB / 2 CPU / 64 MiB maximum |
| Reference process hard limit | 32; also configure the kubelet pod PID limit |
| Reference stdout/stderr | 1 KiB each after masking; total encoded result below 3,500 bytes |

The HTTP request ceiling can be lower than core-library execution concurrency.
Admission, LimitRange, namespace quotas, and available nodes can impose stricter
limits than a configured skill. A declaration at one layer does not reserve
capacity at another. Resource denial rejects execution; it must not trigger an
unrestricted fallback path.

## Per-actor admission

Each replica bounds how much core execution capacity one user can hold. The key
is the verified tenant ID plus actor ID; every product agent, session, batch item,
and delegated task-plan call of that actor counts against the same share.
`per_actor_concurrency` in the service configuration (`PerActorConcurrency` in
the library options) sets how many calls of one actor can run at the same time.
Zero selects `max(1, concurrency/4)`: the default configuration (`concurrency` 8)
allows 2 running calls per actor, so at least four actors can run at saturation
and one actor never holds more than a quarter of the slots. The value must be
between 1 and both `concurrency` and the hard ceiling of 16.

An actor can also hold queued plus running core work only in the same proportion
of `queue_size` as its share of `concurrency` (16 of 64 by default). Work beyond
that share is rejected immediately. Work within the share waits for one of the
actor's running calls to finish, sharing the queue wait budget with the global
slot wait; if none finishes in time, the call is rejected. Both rejections return
`overloaded` (HTTP 429). A batch or task plan whose parallelism exceeds the
per-actor share therefore runs its items in smaller waves, and items still
waiting when the queue wait expires fail with `overloaded` without being retried.

The tracking state holds one entry per actor with admitted work. Entries are
removed when the actor's count returns to zero, and the number of entries cannot
exceed the configured queue size.

This is a per-replica fairness bound, not a distributed quota. With N replicas an
actor can run up to N times the per-actor share in aggregate. Cross-replica
per-user rate or concurrency limits require a platform-level admission policy.

## Resource planning

Estimate total session capacity as the minimum of namespace pod quota, CPU budget
divided by per-pod CPU, memory budget divided by per-pod memory including runtime
overhead, disk budget, runtime sandbox slots, and any platform-wide concurrency
policy. A user quota is shared across controller replicas because its reservation
is a Kubernetes pod name, rather than an in-process counter.

Memory-backed workspace pages consume the pod's memory allowance. Do not add
workspace capacity on top of the available memory as if it were free. Account
for Go heap, goroutine stacks, JSON decoding, schema validation, buffered HTTP
requests, connection buffers, and copy overhead. Serialized catalog size does not
equal resident memory. A Go memory target does not replace a cgroup hard limit.
The service executable sets the Go target from `memory_target_mib`, overriding a
generic runtime default; leave substantial headroom below the container limit
for stacks, mappings, network buffers, and sidecars. The embedded Go library does
not change its host application's process settings. A live working set may exceed
the Go soft target; cgroup limits remain the hard boundary. Observe the exported
heap/goal/target/goroutine metrics together with collector-provided RSS/CPU data.

The reference namespace manifest permits 16 pods, 2 CPU, and 1 GiB memory, with
stricter per-container limits than the library maxima. These are conservative
example budgets, not a recommendation for every workload. A sandbox runtime may
add pod overhead, and scheduling must account for it.

## Measurement and overload

Measure complete tool cycles and record registered tools, actual bindings,
concurrent agents, API/controller replicas, workload latency, errors, resource
usage, and exact Kubernetes/runtime/image versions. Separate model latency from
dispatch latency. Serialized schema bytes are not equivalent to billed tokens.

Exercise success, saturation, limit rejection, cancellation, failed dependencies,
revocation while queued, replica loss, and recovery. A scale-out test must retain
authorization and quota checks. Do not claim linear scalability from a single
local-node experiment or reuse evidence from a different prototype.

The process bounds are per replica. Increasing replicas intentionally increases
HTTP and core aggregate capacity; operator-set replica/node/budget ceilings must
bound the deployment. Session namespace quotas remain shared. The request-rate
limits below are also per replica: with N replicas an actor can send up to N
times the configured rate in aggregate. Cross-replica rate limits require a
platform-level admission policy (for example at the ingress or mesh).

Private HTTP adapter transports cap active connections at 32 per host and idle
connections at 32 total per transport. One host may reuse that idle budget rather
than repeatedly reopening connections after concurrent bursts. Idle connections
expire after 30 seconds. These pools belong to individual adapter instances;
budget their aggregate sockets across configured providers and replicas. This
reuse never shares runtime authorization, tool credentials, or MCP session IDs
between calls: each request supplies its own authorized headers.

## Limits and abuse protection

Every entry point and every resource that grows with traffic has a finite
bound. Values without a configuration field are fixed in code; configurable
values select the default when omitted and stop startup when they are outside
the stated range. "Per replica" bounds multiply with the replica count.

### Entry points

| Entry point | Protection |
| --- | --- |
| TCP listener (all modes) | 128 connections per replica; excess connections are closed at accept. |
| HTTP server (all modes) | Header read 2 s, request read 5 s, response write 125 s, idle keep-alive 30 s, request headers 16 KiB. |
| `GET /healthz`, `GET /readyz` | Unauthenticated, no body, constant answer; exempt from rate limits. |
| `GET /metrics` | Collector bearer (24–256 bytes) plus a global rate limit; a wrong bearer counts as a failed authentication of its source. |
| `/v1/*`, `/mcp`, durable `/v1/invocations` | Failed-authentication limit per source, identity concurrency limit, then the per-actor request rate; 320 KiB body (80 KiB for invocation submissions). |
| Internet worker (`internet-tools` mode) | Same server limits, plus the worker's own concurrency and per-actor request rate. |
| CLI controller (`cli-controller` mode) | Same server limits, plus per-user session pods. Requests forwarded by the API carry the caller's bearer and count against the same actor here. |
| Peer forwarding (large results, Pulse views) | Authenticated as the original caller and counted by the peer; 4 connections per peer, 1 s dial, 2–3 s timeouts, bounded response reads. |
| Private HTTP providers (identity, registry, credentials, policies) | 2 s timeout, 256 KiB answers, 32 connections per host per adapter. |
| OIDC JWKS | Scheduled refresh (60–86,400 s), at most one forced refresh per 30 s for unknown key IDs, retry backoff 30 s, 3 s fetch timeout, 64 KiB and 32 keys. Invalid tokens cannot cause additional fetches. |

### Limits

| Item | Default | Maximum | Scope | When exceeded |
| --- | --- | --- | --- | --- |
| Concurrent HTTP requests | 32 | 32 | per replica | 429 `overloaded`, `Retry-After: 1` |
| Request rate (`rate_limits.requests_per_second` / `burst`) | 20/s, burst 60 | 500/s, burst 1,000 | per tenant+actor, per replica | 429 `overloaded` with `Retry-After` |
| Tracked actors for the request rate | 4,096 | 4,096 | per replica | Fully refilled (idle) buckets are evicted first, then the fullest |
| Failed authentications (`rate_limits.failed_auth_per_minute`) | 10/min, burst 10 | 600/min | per source address, per replica | 429 `overloaded` with `Retry-After` until a token refills; the identity provider is not called |
| Tracked sources | 4,096 | 4,096 | per replica | Idle sources evicted first, then the fullest |
| Concurrent identity verifications (`rate_limits.identity_concurrency`) | 8 | 32 | per replica | 429 `overloaded`, `Retry-After: 1`; no queue |
| `/metrics` rate (`rate_limits.metrics_requests_per_second`) | 2/s, burst 4 | 20/s | per replica, all collectors | 429 `overloaded` |
| Trusted proxy CIDRs (`rate_limits.trusted_proxies`) | none | 32 | per replica | Startup error; at most 16 `X-Forwarded-For` hops are examined |
| Request body | 320 KiB | 320 KiB | per request | 413 `limit_exceeded` |
| Runtime authorization header | 8 KiB | 8 KiB | per request | 401; counted as a failed authentication |
| Core executions (`concurrency`) | 8 | 64 | per replica | Waits in the queue |
| Admitted executions (`queue_size`) | 64 | 256 | per replica | 429 `overloaded` |
| Queue wait | 500 ms | 2 s | per call | 429 `overloaded` |
| Execution deadline (`timeout_seconds`) | 5 s | 120 s | per call | 504 `timeout` |
| Executions per actor (`per_actor_concurrency`) | max(1, concurrency/4) | 16 | per tenant+actor, per replica | 429 `overloaded` |
| Batch calls / parallelism | 16 / min(`concurrency`, 8) | 16 / 8 | per request | 413 / startup error |
| Task plan | — | 32 tasks, depth 4, 64 calls, 256 KiB arguments, 120 s | per request | 413 `limit_exceeded` |
| Target concurrency (`targets.<id>.concurrency`) | 4 | 16 | per target, per replica | 429 `overloaded` |
| Targets | — | 32 | per replica | Startup error |
| Downstream response read | 64 KiB | 16 MiB with `large_results` | per call | 502 (`response_too_large` in audit) |
| Result cache (`result_cache`) | 128 entries, 1 MiB, 5 s | 1,024 entries, 8 MiB, 30 s | per replica | Least recently used entries evicted |
| Large results: stored result / page | 4 MiB / 16 KiB | 16 MiB / 32 KiB | per result | Rejected as too large |
| Large results: total / per actor / entries / TTL | 256 MiB / 32 MiB / 1,024 / 10 min | 1 GiB / total / 4,096 / 30 min | per replica / per actor | Oldest evicted; an actor over its share is rejected |
| Large results: concurrent masking | 4 | fixed | per replica | Waits; `timeout` when the call deadline passes |
| Workspace file transfer: one file / listing | 16 MiB / 256 entries, 8 levels | 64 MiB / fixed | per transfer | 413 over the declared limit; 400 on size mismatch, existing file or link (unless `replace=true`) |
| Workspace background commands | off | 900 s per command, 2 running / 8 kept per workspace | `skills.<name>.background_seconds` | `error_code: background_limit` over 2 running; `exit_code` 124 at the deadline |
| Workspace volume (`disk_mi`) | memory medium, up to 64 MiB | 2048 MiB with `workspace.storage: "disk"` | per skill | kubelet eviction over `sizeLimit`; LimitRange must allow `disk_mi` + 32 MiB |
| Audit queue | 256 events (fixed in the service) | 1,024 (library) | per replica | Events dropped and counted |
| Go memory target (`memory_target_mib`) | 96 MiB | 8,192 MiB | per process | Soft limit; GC works harder |
| OS threads | 128 | 128 | per process | Process aborts; keep a cgroup PID limit |
| CLI sessions per user (`max_pods_per_user`) | required | 8 | per tenant+actor, all replicas | 429 `overloaded` |
| CLI skills / commands per skill | — | 64 / 64 | per controller | Startup error |
| CLI session time, memory, CPU, workspace | per skill | 120 s, 512 MiB, 2 CPU, 64 MiB | per pod | Pod terminated |
| Warm pools | per skill | 8 pods in total; idle 30–300 s | per controller | Startup error; extra demand uses the pool fallback |
| CLI pods in the namespace | — | namespace `ResourceQuota` | per namespace | Pod creation rejected |
| Kubernetes API calls | 3 s timeout, 256 KiB answers | 16 pages of 16 objects per reconcile round | per call / per round | Call fails; next round retries |
| Catalog operator | refresh 2–30 s | 32 items and 8 MiB per page; 2,048 definitions and 128 policies; ~40 MiB of decoded specs (metadata dropped) | per replica | An invalid or oversized definition is quarantined; a failed or malformed list, or a snapshot over the budget, makes the catalog unavailable (tools fail closed) until the next successful round |
| Durable inbox (`durable_inbox`) | capacity required | 4,096 records; retention 10–3,600 s; journal 16 MiB | per replica | 429 |
| Durable inbox per actor | 128 records, 8 pending | same | per actor, per replica | 429 |
| Internet worker concurrency | required | 32 | per replica | 429 `overloaded` |
| Internet requests per actor (`requests_per_minute`) | required in the policy (lowest across the delegation chain) | 60/min; 1,024 tracked actors | per actor, per replica; counted before the guardrail call, and cached reads and a Brave fallback each count | 429 `overloaded` |
| Internet page read / text / cache | 512 KiB / 32 KiB / 128 entries, 1 MiB | same | per request / per replica | Truncated / evicted |
| Pulse resources / groups / samples / history | — | 64 / 32 / 512 / 32 | per replica | Startup error / ring overwrites oldest |
| Pulse reports per actor (`pulse.report_limits`) | 32 samples/s, burst 128 | 128/s, burst 512 | per tenant+actor, per replica | 429 `overloaded` with `Retry-After` |
| Pulse reports, all callers | 128 samples/s, burst 512 | 128/s, burst 512 | per replica | 429 `overloaded` with `Retry-After` |
| Pulse report actors tracked | 1,024 | 1,024 | per replica | Idle actors evicted first |
| Pulse tenants per resource (`accept_reports_from`) | all | 128 | per resource | 403 `forbidden` for other tenants |
| Pulse probes | 4 at once | 4 | per replica | Probe waits for the next tick |
| Pulse inference probe | first run at a random point of its interval | interval 300–3,600 s | per resource, per replica | — |
| Pulse MCP probe: page / total / pages / tools | 1 MiB / 4 MiB / 8 / 4,096 | 8 MiB / 16 MiB / 16 / 8,192 | per probe | Resource `degraded` with `tools_list_too_large`, never offline |
| Pulse peer views | 16 peers, 1 MiB each, 2 s | same | per read | View marked `partial` |

### Notes

- Source addresses are the TCP peer. Behind an L7 proxy or ingress every client
  shares the proxy's address, so one client that fails authentication can
  delay others from the same address; configure `rate_limits.trusted_proxies`
  with the proxy CIDRs so the nearest untrusted `X-Forwarded-For` entry is used.
  IPv6 sources are grouped by /64.
- Only failed authentications count against a source. Valid requests never use
  the source budget.
- The rate-limited counter `tool_orchestrator_rate_limited_requests_total{limit}`
  has the labels `actor`, `source`, `identity_concurrency`, `metrics`, and
  `pulse_report`, never an identity or an address.
- Size `memory_target_mib` and the container memory limit for the stored large
  results (`large_results.total_bytes`) plus the result cache: both live in the
  Go heap.
- Pulse MCP probes read up to `max_page_bytes` at a time; with 4 probes at once
  that is up to 32 MiB of transient memory at the ceiling.
