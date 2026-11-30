# Service level objectives

Six SLOs describe whether KTO does its job, for its endpoints and for the work
behind them. Only failures of KTO or of the
systems it calls consume an error budget: a caller's mistake or a correct
refusal (`unauthorized`, `forbidden`, `version_conflict`, `invalid_arguments`,
`limit_exceeded`) is not a failure.

| SLO | Target (30 days) | Good events | Valid events |
| --- | --- | --- | --- |
| API availability (endpoints) | 99% | `tool_orchestrator_http_requests_total` without `code="5xx"` | every request except `/healthz`, `/readyz`, `/metrics` |
| API latency (endpoints) | p95 ≤ 5 s (Grafana: 95% of requests within 5 s; Datadog: p95 at or below 5 s 99% of the time) | `tool_orchestrator_http_request_duration_seconds_bucket{le="5"}` | requests except health, metrics and the batch event stream |
| Execution availability | 99% | `tool_orchestrator_execution_attempts_total{outcome="ok"}` | `ok` plus `overloaded`, `timeout`, `unavailable`, `internal`, `invalid_schema`, `execution_failed` |
| Execution latency | p95 ≤ 5 s (Grafana: 95% of executions within 5 s; Datadog: p95 at or below 5 s 99% of the time) | `tool_orchestrator_tool_execution_duration_seconds_bucket{le="5"}` | `tool_orchestrator_tool_execution_duration_seconds_count` |
| GetSchedule deliveries | 99% | `tool_orchestrator_schedule_deliveries_total{outcome="delivered"}` | `delivered`, `missed`, `rejected` (a `retry` is not final) |
| GetStandard availability | 99% | `tool_orchestrator_standard_checks_total` without `result="error"` | every check and enforcement |

Both [dashboards](dashboards.md) show each SLI and the error budget left over
the selected time range; select the last 30 days to compare with the targets.
Budget left is `(SLI − target) / (1 − target)`: 100% means no failure, 0% means
the budget is spent.

## Alerts

[`prometheus-rules.yaml`](../../deploy/observability/prometheus-rules.yaml)
(group `tool-orchestrator.slo`) alerts on the speed the 99% budgets are spent,
over two windows so that a short spike does not page and a slow leak is still
caught:

| Alert | Severity | Error ratio above | Windows |
| --- | --- | --- | --- |
| `ToolOrchestratorSLO<API\|Execution\|ScheduleDelivery\|Standard>BudgetBurnFast` | critical | 14.4% (14.4× the budget: 2% of the month's budget per hour) | 1 h and 5 min |
| `ToolOrchestratorSLO<API\|Execution\|ScheduleDelivery\|Standard>BudgetBurnSlow` | warning | 6% (6×: 5% of the month's budget in 6 hours) | 6 h and 30 min |

Datadog keeps the SLOs as objects
([`slos.json`](../../deploy/observability/datadog/slos.json)); add burn-rate
alerts to them in Datadog (SLO → New Alert → Burn Rate) with the same factors.

Targets are starting points: change them in both dashboards, in `slos.json`
and in the rule thresholds together, after measuring real traffic.
