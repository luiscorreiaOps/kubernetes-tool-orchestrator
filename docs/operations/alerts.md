# Alerts and image verification

## Alert rules

[`deploy/observability/prometheus-rules.yaml`](../../deploy/observability/prometheus-rules.yaml)
is a `PrometheusRule` (`monitoring.coreos.com/v1`) for the Prometheus Operator.
It uses only the series listed in [Observability](observability.md) and
[Pulse](../features/pulse.md#metrics-and-alerts), plus
`kube_deployment_status_replicas_available` from kube-state-metrics.
Thresholds are starting points; tune them from measured workloads.

| Alert | Severity | Fires when |
| --- | --- | --- |
| `ToolOrchestratorHighOverloadRate` | warning | Over 5% of attempts end `overloaded` for 10 minutes: slots and queue are full |
| `ToolOrchestratorHighTimeoutRate` | warning | Over 5% of attempts end `timeout` for 15 minutes: slow dependencies, session startup, or node pressure |
| `ToolOrchestratorHighExecutionFailedRate` | warning | Over 20% of attempts end `execution_failed` for 15 minutes; isolated tool failures do not fire it |
| `ToolOrchestratorExecutionSaturation` | warning | `active_executions / execution_capacity` stays above 90% for 15 minutes |
| `ToolOrchestratorAuditEventsDropped` | warning | The bounded audit queue discarded events; check the audit sink |
| `ToolOrchestratorLargeResultEvictionSpike` | info | Over half of stored large results are evicted (and more than 20 in 15 minutes); agents get more `not_found` reads |
| `ToolOrchestratorNoReadyAPIPods` | critical | The `tool-orchestrator-api` Deployment has no available replicas for 5 minutes |
| `ToolOrchestratorPulseResourceOffline` | warning | A Pulse resource is offline on any replica for 2 minutes (`pulse` only) |
| `ToolOrchestratorPulseResourceDegraded` | info | A Pulse resource is degraded on any replica for 10 minutes |
| `ToolOrchestratorPulseResourceFlapping` | info | A Pulse resource changed state more than 6 times in 30 minutes on one replica |
| `ToolOrchestratorToolFunctionalErrors` | info | More than half of a resource's answers are functional tool errors for 15 minutes |
| `ToolOrchestratorCatalogQuarantined` | warning | Kubernetes catalog definitions are quarantined and not served |
| `ToolOrchestratorCatalogUnavailable` | warning | Kubernetes catalog reconciliation failed (tools fail closed) |
| `ToolOrchestratorCatalogChanged` | info | A tool was published, changed or removed (catalog revision changed) |
| `ToolOrchestratorInvalidSchemaServed` | warning | Executions fail with `invalid_schema` |
| `ToolOrchestratorForbiddenSurge` | warning | More than 20% of executions are denied for 10 minutes |
| `ToolOrchestratorVersionConflictSurge` | info | More than 10% of executions use an outdated tool version |
| `ToolOrchestratorToolFlagSourceUnavailable` | warning | Tool flag decisions are unavailable (flag-controlled tools denied) |
| `ToolOrchestratorToolVersionsDiverge` | warning | Two versions of a tool differ by more than 10 points in target failures for 15 minutes (canary comparison) |
| `ToolOrchestratorWorkspaceCleanupFailures` | warning | Workspace locks, pods or slots could not be deleted |
| `ToolOrchestratorWorkspaceSnapshotFailures` | warning | Durable workspace snapshots could not be saved or restored (chats may resume with an older or empty workspace, or without handoff copies) |
| `ToolOrchestratorInboxStorageFailures` | critical | The durable coordinator reports journal write or delete failures (`durable-coordinator` mode only) |
| `ToolOrchestratorScheduleDeliveriesFailing` | critical | The GetSchedule coordinator retries or misses runs and delivers none for 15 minutes |
| `ToolOrchestratorStorageNearlyFull` | warning | The GetSchedule store or records, or the durable inbox, is above 80%, or large results memory above 90% |
| `ToolOrchestratorVolumeNearlyFull` / `ToolOrchestratorVolumeFull` | warning / critical | A volume (PVC) in the namespace is above 80% / 90% |
| `ToolOrchestratorScheduleStorageFailures` | critical | The GetSchedule journal cannot be written (full or broken volume) |
| `ToolOrchestratorModelOffline` / `ToolOrchestratorModelDegraded` | critical / warning | Pulse reports a model (`llm` or `provider` resource) offline, or degraded for 10 minutes |
| `ToolOrchestratorNetworkErrors` | warning | A pod drops packets or has network errors |
| `ToolOrchestratorMemoryNearLimit` / `ToolOrchestratorOOMKilled` | warning / critical | A pod uses more than 90% of its memory limit / was killed for memory |
| `ToolOrchestratorCPUThrottled` | warning | A pod is throttled in more than 25% of CPU periods |
| `ToolOrchestratorAutoscalerAtMaximum` | warning | An autoscaler cannot add replicas |
| `ToolOrchestratorPodsPending` | warning | Pods cannot be scheduled |
| `ToolOrchestratorSLO*BudgetBurnFast` / `…Slow` | critical / warning | The 99% error budget of executions, GetSchedule deliveries or GetStandard is being spent too fast ([SLOs](slo.md)) |
| `ToolOrchestratorStandardValidatorErrors` | warning | GetStandard checks end in errors; guarded tools are refused meanwhile |

Rate-based alerts require a minimum request rate so that idle clusters do not
alert on single failures. Counters are process-local and reset on restart;
`rate` and `increase` handle those resets.

CLI warm-pool maintenance failures are reported only as audit events, not as
metrics, so they have no rule here. Alert on them from the audit sink.

## Scraping

`/metrics` is closed unless `metrics_token_file` is configured, and it accepts
only that collector bearer, not a runtime bearer (see
[Observability](observability.md)). A `ServiceMonitor` or scrape job must send it,
for example:

```yaml
endpoints:
  - port: http
    path: /metrics
    interval: 30s
    authorization:
      type: Bearer
      credentials:
        name: tool-orchestrator-metrics-token
        key: token
```

Keep the secret in the collector namespace scope you allow, and restrict the
endpoint with network policy. Many Prometheus Operator installs load only rules
and monitors whose labels match their selectors (for example
`release: <helm-release>`); add that label to both objects.

## Verifying image signatures

Release and `main` images (`rickdevops/kto`, `rickdevops/kto-session-runtime`)
are pushed with SBOM and `mode=max` provenance attestations and signed by digest
with cosign keyless signing from GitHub Actions. Verify a digest before deploying:

```sh
cosign verify docker.io/rickdevops/kto@<digest> \
  --certificate-identity-regexp 'https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/.github/workflows/.*' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Use the same command for `docker.io/rickdevops/kto-session-runtime@<digest>`.
Inspect the attestations with
`docker buildx imagetools inspect docker.io/rickdevops/kto@<digest> --format '{{ json .SBOM }}'`
(or `.Provenance`). Deploy by digest, not by tag.
