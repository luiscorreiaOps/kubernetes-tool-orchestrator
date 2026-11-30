# Observability

Expose one small set of aggregate metrics and structured audit events. Avoid
prompt/result collection and request identifiers in metric labels; optional
span export (below) carries one span per execution, never payloads.
The metrics endpoint requires a separate bearer credential read from an
operator-mounted token file. A normal runtime bearer is not automatically a
telemetry credential. Restrict endpoint access through networking and collector
identity; do not expose it on a public ingress.

| Metric | Purpose |
| --- | --- |
| `tool_orchestrator_execution_attempts_total{outcome}` | Attempts split by a fixed set of 12 outcomes |
| `tool_orchestrator_execution_duration_seconds` | Aggregate execution-duration histogram |
| `tool_orchestrator_tool_executions_total{tool,target,version,outcome}` | Executions per authorized tool, target alias and version. Only tools that passed authorization become labels; beyond 256 tools the rest share `tool="other"`, and beyond 4 versions of a tool the rest share `version="other"` |
| `tool_orchestrator_tool_execution_duration_seconds{tool,target,version}` | Duration histogram per authorized tool and version, same bounds |
| `tool_orchestrator_catalog_tools{state}`, `tool_orchestrator_catalog_ready`, `tool_orchestrator_catalog_revision_changes_total`, `tool_orchestrator_catalog_unavailable_total` | Kubernetes catalog: served and quarantined definitions, readiness, revision changes and failed reconciliations |
| `tool_orchestrator_workspace_sessions_total{event}`, `tool_orchestrator_workspace_cleanup_failures_total`, `tool_orchestrator_workspace_transfer_bytes_total{direction}` | CLI controller workspaces: sessions `created`, `reused`, `reclaimed`, `discarded`; cleanup failures; uploaded and downloaded bytes |
| `tool_orchestrator_workspace_snapshots_total{event}` | Durable workspaces: snapshots `saved`, `save_failed`, `restored`, `handoff`, `restore_failed` |
| `tool_orchestrator_mcp_sessions_total{target,event}`, `tool_orchestrator_mcp_sessions_idle{target}` | MCP targets with `session_pool`: sessions `opened`, `reused`, `expired`, `evicted`, `not_found` (server forgot the session; reopened once); idle sessions kept |
| `tool_orchestrator_otlp_spans_total{result}`, `tool_orchestrator_otlp_export_retries_total` | With `otlp`: spans `exported`, `dropped`, `failed`, and batch resends after a transient export failure. See [span export](#span-export-otlp) |
| `tool_orchestrator_tool_flag_checks_total{outcome}` | Fixed `allowed`, `denied`, `unavailable` checks; no tool/cohort labels. See [tool flags](../features/tool-flags.md). |
| `tool_orchestrator_schema_cache_*` | Ten unlabelled series for hits, misses, compilation, eviction, expiry, bypass and resident occupancy; enabled only with [schema cache](../features/schema-compilation.md#aggregate-cache-metrics) |
| `tool_orchestrator_active_executions` | Currently occupied execution slots |
| `tool_orchestrator_admitted_executions` | Active plus queued work |
| `tool_orchestrator_execution_capacity` | Configured slot capacity |
| `tool_orchestrator_audit_events_dropped_total` | Explicitly discarded events from the bounded audit queue. At shutdown, KTO first lets in-flight requests finish and delivers queued events for up to 2 seconds; only events a blocked sink cannot take are counted here. |
| `tool_orchestrator_rate_limited_requests_total{limit}` | Requests rejected with 429 by a rate limit: `actor`, `source`, `identity_concurrency`, `metrics`, or `pulse_report` (no identity labels) |
| `tool_orchestrator_large_results_total{event}` | Large results `stored`, `evicted`, `read`, and `not_found` (only when `large_results` is enabled) |
| `tool_orchestrator_large_results_stored` | Large results currently kept on this replica |
| `tool_orchestrator_large_results_stored_bytes` | Bytes of large results currently kept on this replica |
| `tool_orchestrator_pulse_state{resource,state}` | 1 for the current state (`operational`, `degraded`, `offline`, `unknown`) of each Pulse resource (only when `pulse` is enabled) |
| `tool_orchestrator_pulse_latency_p95_seconds{resource}` | p95 latency of each Pulse resource over its window |
| `tool_orchestrator_pulse_transitions_total{resource}` | Pulse state changes since the process started |
| `tool_orchestrator_process_heap_objects_bytes` | Heap object allocation, separate from RSS |
| `tool_orchestrator_process_heap_goal_bytes` | Current Go GC heap goal |
| `tool_orchestrator_process_memory_target_bytes` | Finite service memory target |
| `tool_orchestrator_process_goroutines` | Current goroutine count |
| `tool_orchestrator_process_gomaxprocs` | Current Go CPU execution parallelism |
| `tool_orchestrator_inbox_records{state}` | Durable coordinator records split by seven fixed states |
| `tool_orchestrator_inbox_retained_records` | Records retained, including payload-free expiry tombstones |
| `tool_orchestrator_inbox_record_capacity` | Configured retained-record ceiling |
| `tool_orchestrator_inbox_reserved_bytes` | Encrypted-record admission budget, including reserved result and metadata headroom |
| `tool_orchestrator_inbox_byte_capacity` | Hard admission byte ceiling |
| `tool_orchestrator_inbox_capacity_denials_total` | Admission denials caused by record, actor, pending-work, or completion-byte limits |
| `tool_orchestrator_inbox_storage_failures_total` | Failed journal writes or deletes observed by the active service |
| `tool_orchestrator_inbox_indeterminate_total` | Receipts this process moved into uncertainty; receipts recovered at startup, including running receipts reclassified as indeterminate, appear only in the state gauge |

The inbox series exist only in `durable-coordinator` mode and use the same
separate telemetry credential. State labels are exactly `pending`, `leased`,
`running`, `completed`, `rejected`, `indeterminate`, and `expired`. There are 14
inbox samples regardless of tenant or tool count. State accounting is updated
incrementally; scraping performs atomic reads without scanning receipt payloads,
reading the volume, or waiting for the service lock held during journal I/O.
Individual gauges may change between reads during a concurrent transition.

The reserved-byte gauge is an admission reservation, not disk utilization, RSS,
or actual billed storage. It includes future completion headroom and can exceed
currently written record bytes. A failed completion commit retains its
conservative reservation until cleanup. Use node/volume metrics for actual disk
capacity and filesystem failures. Counters are process-local and reset on
restart; recovered current-state gauges reflect the journal. An indeterminate
receipt requires reconciliation, never an automatic repeat because a counter
increased. Alert on sustained storage failures, capacity pressure, and uncertain
outcomes using workload-appropriate thresholds.

The 13 duration buckets and bounded outcome labels prevent cardinality growth
with user count, agent count, or conversations. Do not add user, tenant, URL, or
chat labels. A few labels hold catalog or operator identifiers, each bounded:
`tool` (at most 256 tool IDs, then `other`), `version` (at most 4 per tool),
`target` (operator target aliases) and the Pulse `resource` (operator-configured
ids, at most 64 plus `orchestrator`). They never hold request data, so keep user
data out of tool IDs, target aliases and resource ids. See
[Pulse](../features/pulse.md). These metrics cover core execution attempts;
HTTP rejection and node resource telemetry need ingress/cluster metrics as well.

Every audit line carries a `level`: `INFO` for successes, `WARN` for correct
refusals and caller errors, `ERROR` for failures of KTO or a dependency.
`datadog_logs` (`{"service": "kto", "version": "1.4.0"}`) adds `dd.service`,
`dd.env`, `dd.version`, `dd.trace_id` and `dd.span_id` (the low 64 bits of the
trace and span ids, in decimal) so Datadog links logs and traces. With an agent
on each node, `otlp.endpoint_host_env` (for example `DD_AGENT_HOST`, set from
`status.hostIP`) replaces the endpoint's host at startup.

Every endpoint is measured: `tool_orchestrator_http_requests_total{route,code}`
(code is the status class `2xx`…`5xx`) and
`tool_orchestrator_http_request_duration_seconds{route}`. `route` is one of
the fixed KTO paths, or `other`, so request paths never become labels.
Storage gauges report how full each store is:
`tool_orchestrator_schedule_storage_bytes` and `_capacity_bytes`,
`tool_orchestrator_schedule_records` and `_record_capacity`,
`tool_orchestrator_schedules_held`, `tool_orchestrator_schedule_storage_failures_total`,
`tool_orchestrator_large_results_capacity_bytes` next to the inbox gauges.
`tool_orchestrator_pulse_resource_info{resource,kind}` gives the kind of each
Pulse resource, so models (`llm`, `provider`) can be shown apart.

Ready-made dashboards for Datadog and Grafana, the values that collect metrics,
logs and traces, and the [SLOs](slo.md) are in [dashboards](dashboards.md). Native
Datadog/Prometheus Kubernetes collection should supply pod CPU, memory, restarts,
node pressure, throttling, and pending-pod metrics instead of duplicating those
collectors inside this application.

Use a modest scrape interval, such as 30 seconds, and alerts for sustained
overload, dependency failures, timeouts, unavailable capacity, resource pressure,
and failed session cleanup. Establish thresholds from actual workloads. Avoid
alerts on every isolated tool failure. Performance claims require full-turn
measurements as well as these dispatch metrics.
See [Alerts and image verification](alerts.md) for reference alert rules.

Audit records contain opaque context identifiers, controlled outcome fields,
target kind and alias, queue and execution time, result size, cache and large
result flags, controlled error stage and reason, exit status, and duration. See
[Execution reports](reporting.md) for the full event schema and ready-made usage,
latency, error, and availability queries. Identifiers are bounded and masked for known sensitive
patterns. Audit events omit argv, environments, prompts, workspaces, credentials,
and full results. Session stdout/stderr enter the bounded termination result,
not the container log. Configure cluster audit policy so pod status response
bodies do not copy those results into another log store.

The reference audit queue is best effort: one sink worker, bounded entries/bytes,
non-blocking producer admission, and an observable drop count. A blocked sink does
not stall tool execution. It is not an immutable or durable compliance store.
Use an independently secured collector/sink when durable audit is required.
Internet worker events add controlled failure stages and reasons while omitting
queries, URLs, source references, credentials, and extracted text. Invocation IDs
correlate them with the outer tool call. Cache behavior never creates new metric
labels from user input.

Log access, purpose, retention, and deletion remain operator responsibilities.
Redaction is conservative defense in depth; it does not prove that arbitrary
free text has no PII or that a target applied record-level authorization.

## Span export (OTLP)

With `"otlp": {"endpoint": "https://<collector>/v1/traces"}` (for example a
Datadog Agent with OTLP ingestion on port 4318; `allow_http: true` for a
node-local agent), KTO sends one span per tool execution (`kto.tool.execute`),
workspace transfer (`kto.workspace.<operation>`), GetSchedule call
(`kto.get_schedule.<action>`, with `kto.schedule_id`), GetSchedule delivery
(`kto.get_schedule.delivery`, with `kto.occurrence`) and GetStandard check or
enforcement (`kto.get_standard.check|enforce`, with `kto.profile` and
`kto.violations`) as OTLP/HTTP JSON through
the outbound policy. The resource carries `service.name` and, with
`environment` configured, `deployment.environment.name`. Spans use the execution's `trace_id`, `span_id` and
`parent_span_id` when [trace context](trace-context.md) is enabled (fresh IDs
otherwise) and carry `kto.tool_id`, `kto.outcome`, `kto.invocation_id`,
`kto.agent_id`, `kto.session_id` (the same bounded, masked values as audit
events), `kto.target`, `kto.target_kind`, `kto.error_stage`, `kto.error_reason`,
`kto.version` and `kto.result_bytes`; never arguments, results, prompts,
credentials, schedule text, plans or checked files. A refused request or a
check that found violations is a correct answer (status OK); failures of KTO
or of a dependency are errors.
`headers_file` holds `Name: value` lines (for example an API key), read on each
export. Spans are batched (up to 64, every 2 seconds) from a 1,024-span queue;
a full queue drops spans instead of slowing executions. A batch whose export
gets no answer, 408, 429 or a 5xx is sent again up to twice (after 250 ms and
1 s) in the exporter's own goroutine, never holding an execution; other
answers and malformed header files fail at once.
`tool_orchestrator_otlp_spans_total{result="exported|dropped|failed"}` counts
spans and `tool_orchestrator_otlp_export_retries_total` counts resends.
