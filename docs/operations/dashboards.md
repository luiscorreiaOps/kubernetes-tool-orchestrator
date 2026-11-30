# Dashboards: Datadog and Grafana

One dashboard shows everything KTO is doing, section by section:

| Section | What it answers |
| --- | --- |
| SLOs | Each [SLO](slo.md), its value and the error budget left (executions, endpoints, GetSchedule, GetStandard) |
| Overview | Executions running now, capacity, queue, outcomes, error rate, latency |
| Endpoints | Requests, 4xx, 5xx and p95 per KTO endpoint |
| Models (LLM) | Which models are online, slow (degraded) or down, and their latency, from runtime reports and free model-list probes: no extra model call is billed (an inference probe exists but is opt-in) |
| Capacity and storage | How full the GetSchedule store, the durable inbox, large results memory and the volumes (PVC) are: yellow at 80%, red at 90%; storage write failures |
| Network | Bytes received and sent, dropped packets and network errors per pod, next to timeouts in KTO (the usual symptom of missing bandwidth) |
| Pods and resources | CPU and memory against limits, CPU throttling, OOMKilled containers, restarts, pending pods, replicas against the autoscaler maximum |
| Tools | Most used, failing and slowest tools; targets; MCP sessions; large results |
| GetSchedule, GetStandard, GetVault | Active schedules and deliveries; checks and refusals; grants and redemptions |
| Pulse, Protections | Health of every dependency; rate limits, paused or denied tools, dropped audit events |
| Audit trail | Failed executions, native tool calls and Pulse changes, from the audit logs |

The same layout exists for Datadog and for Grafana:

| | Datadog | Grafana |
| --- | --- | --- |
| Dashboard | [`deploy/observability/datadog/dashboard.json`](../../deploy/observability/datadog/dashboard.json) | [`deploy/observability/grafana/dashboard.json`](../../deploy/observability/grafana/dashboard.json) |
| Metrics | OpenMetrics check of the Agent | Prometheus (PodMonitor in the chart) |
| Logs (audit trail) | Agent log collection | Loki |
| Traces | Agent OTLP receiver | Tempo or any OTLP backend |
| SLO objects and alerts | [`slos.json`](../../deploy/observability/datadog/slos.json) | [`prometheus-rules.yaml`](../../deploy/observability/prometheus-rules.yaml) |

Nothing here is enabled by default: the chart renders no annotation, monitor
or scrape configuration until you add the values below.

The CPU, memory, restart, scaling, network and volume panels use the
cluster's own metrics, not KTO's: kube-state-metrics, cAdvisor and the kubelet
volume statistics for Prometheus (kube-prometheus-stack collects them), and the
Agent's Kubernetes and kube-state-metrics core checks for Datadog.

What each source carries:

- **Metrics** (`/metrics`, bearer token from `metrics_token_file`): counters,
  gauges and histograms labelled only by operator-defined names (tool ids,
  target aliases, Pulse resources, outcomes). See [observability](observability.md).
- **Logs**: the audit events, one JSON line per event on each pod's standard
  output, with `environment`. They carry ids, outcomes and reason codes, never
  arguments, results, secrets, schedule text or checked files.
- **Traces**: one span per execution and native tool call (OTLP).

## Datadog

1. **Metrics token.** Choose a token of 24 to 256 bytes. Put it in the KTO
   credentials Secret as `metrics-token` and in a Secret the Agent's secret
   backend can read (here `kto-metrics`, key `token`). Enable the Agent's
   `secret_backend_command: /readsecret_multiple_providers.sh` with read access
   to that Secret, so the token never appears in an annotation.
2. **Values.** Merge
   [`values-datadog.yaml`](../../deploy/observability/datadog/values-datadog.yaml)
   into your release (`helm upgrade … -f values.yaml -f values-datadog.yaml`)
   after replacing `<env>`, `<version>`, `<namespace>`, `<datadog-namespace>`
   (where the Agent runs, for example `datadog-operator`) and `<node-cidr>`
   (the nodes' address range). It sets:
   - unified service tagging (`env`, `service`, `version`);
   - the OpenMetrics check on the API and the GetSchedule coordinator
     (`namespace: kto`, `raw_metric_prefix: tool_orchestrator_`, histograms as
     distributions, the Pulse resource kind shared as a tag);
   - log collection; every audit line has a `level` (`INFO`, `WARN`, `ERROR`),
     so Agent filters that keep only leveled lines keep them, and
     `datadog_logs` adds `dd.service`, `dd.env`, `dd.version`, `dd.trace_id`
     and `dd.span_id` to link logs and traces;
   - OTLP traces to the Agent on the pod's node: `DD_AGENT_HOST` comes from
     `status.hostIP` and `otlp.endpoint_host_env` puts it in the endpoint;
   - the NetworkPolicy rules between KTO and the Agent.

   Enable the Agent's OTLP HTTP receiver (port 4318) and log collection. The
   node Agent must run on the nodes that host KTO: a node Agent does not run
   on AWS Fargate, so schedule KTO on EC2 nodes or add the Fargate sidecar
   Agent.
3. **Log facets.** Create facets for `@component`, `@outcome`,
   `@error_reason`, `@tool_id`, `@agent_id`, `@environment`, `@schedule_id`
   and `@resource`.
4. **Dashboard.** Dashboards → New Dashboard → Import dashboard JSON, or
   `POST /api/v1/dashboard` with the file. Use the `env` and `kube_namespace`
   variables to separate environments (dev, hml, prd…).
5. **SLOs.** Create the monitor in `slos.json` (`POST /api/v1/monitor`), put
   its id in the latency SLO, then create each SLO (`POST /api/v1/slo`).

Metric names in Datadog are `kto.<name>`: gauges as they are
(`kto.active_executions`, `kto.schedules_active`), counters with `.count`
(`kto.tool_executions.count`), histograms as distributions
(`p95:kto.tool_execution_duration_seconds`).

## Grafana

1. **Metrics token.** As above: `metrics-token` in the credentials Secret and
   `metrics_token_file: /var/run/tool-orchestrator/metrics-token` in
   `common.config`, plus a Secret with the same token for Prometheus.
2. **Scraping.** With the Prometheus Operator, enable the chart's PodMonitor:

   ```yaml
   metrics:
     podMonitor:
       enabled: true
       tokenSecret: {name: kto-metrics, key: token}
       labels: {release: prometheus}   # what your Prometheus selects
   ```

   It scrapes the API and the KTO components (the GetStandard validator has no
   metrics). Allow Prometheus in `networkPolicy.ingress` (and
   `schedules.networkPolicy.ingress`) on port 8080.
3. **Logs.** Ship the pods' standard output to Loki (Promtail, Grafana Agent
   or Alloy) with a `namespace` label.
4. **Dashboard.** Dashboards → New → Import, upload the JSON, and pick the
   Prometheus and Loki data sources. Use the `namespace` variable to separate
   environments.
5. **Alerts and SLOs.** Apply `prometheus-rules.yaml` (PrometheusRule): it
   includes the [SLO burn-rate alerts](slo.md).
