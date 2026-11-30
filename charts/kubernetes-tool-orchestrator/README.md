# Kubernetes Tool Orchestrator (KTO)

[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/kubernetes-tool-orchestrator)](https://artifacthub.io/packages/search?repo=kubernetes-tool-orchestrator)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/blob/main/LICENSE)

Governed tool execution for AI agents: agents discover and call only the tools
bound to them, with the user's verified identity, schema validation, limits,
audit and optional approval of writes.

The chart installs the tool API and, each behind its own `enabled` switch,
the other KTO components:

| Component | Values | What it adds |
| --- | --- | --- |
| Tool API | always | HTTP and MCP tools; search, execute, large results, Pulse |
| Internet tools | `internet.enabled` | Web search and page reading |
| CLI controller | `cli.enabled` | Approved command-line tools in isolated pods; `cli.backend: workspace` keeps files per chat |
| GetStandard validator | `standards.enabled` | `tool_orchestrator_get_standard`: company standards for generated code, enforced before guarded tools run |
| GetSchedule coordinator | `schedules.enabled` | `tool_orchestrator_get_schedule`: reminders, scheduled instructions and scheduled task plans, delivered to the agent runtime |
| Durable coordinator | `durable.enabled` | Receipts with idempotency keys, so a resent write runs once |

## Install

```bash
kubectl create namespace kto
kubectl label namespace kto pod-security.kubernetes.io/enforce=restricted
kubectl -n kto create secret generic kto-files \
  --from-file=registry-token=./registry-token \
  --from-file=metrics-token=./metrics-token
helm install kto oci://registry-1.docker.io/rickdevops/kubernetes-tool-orchestrator \
  --namespace kto -f my-values.yaml
```

The smallest `my-values.yaml`:

```yaml
credentials:
  existingSecret: kto-files      # its keys are files in /var/run/tool-orchestrator/
common:
  config:
    auth: {kind: oidc, issuer: "https://<idp>/", audience: "<api-audience>", jwks_url: "https://<idp>/keys", tenant: "<tenant>"}
    registry: {kind: http, endpoint: "http://<registry>:8080", token_file: /var/run/tool-orchestrator/registry-token}
    metrics_token_file: /var/run/tool-orchestrator/metrics-token
config:
  targets:
    docs: {kind: mcp, url: "https://<mcp-server>/mcp"}
networkPolicy:
  ingress:
    - from: [{namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: <runtime-namespace>}}}]
      ports: [{protocol: TCP, port: 8080}]
```

[`examples/agent-gateway-values.yaml`](https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/blob/main/charts/kubernetes-tool-orchestrator/examples/agent-gateway-values.yaml)
is a complete example: OIDC identity, a catalog bridge, an MCP gateway with
AWS IAM (SigV4) authorization, a model gateway probed with an application
token, a corporate proxy and the durable coordinator.

## Where each setting goes

| To change | Put it in |
| --- | --- |
| Identity, catalog, credentials broker, metrics token: anything every component uses | `common.config` |
| The tool API: targets, large results, Pulse, flags, budgets, audit | `config` |
| Corporate proxy | `proxy` (below) |
| Cloud identity (IRSA, Azure Workload Identity) | `serviceAccount.annotations` and `podLabels`; per component `<component>.serviceAccount.annotations` |
| Environment variables, for example a provider's `token_env` | `env` (API) and `<component>.env` |
| Turn a component on or off | `<component>.enabled` |
| A rule of one component | `<component>.config` |

Every component's `config.json` is built from, in order: what the chart
derives (mode, namespaces, wiring), then `common.config`, then the component's
own `config`; a later layer wins. Keys are the
[service configuration](https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/blob/main/docs/getting-started/configuration.md).
Secret values never go in values: put them in the Secret and reference the
file by path, or add an environment variable with `env` and
`valueFrom.secretKeyRef`.

`helm upgrade` with a changed configuration restarts the component's pods.
Unknown keys or invalid values stop the new pods from starting while the
previous ones keep serving; `helm upgrade --wait` then fails and
`helm rollback` restores the previous release.

## Proxy

```yaml
proxy:
  url: "https://proxy.example:8443"     # http:// is accepted and sent as plaintext to the proxy
  cidr: "10.0.0.10/32"                  # proxy address, for the network policies
  port: 8443
  caFile: /var/run/tool-orchestrator/proxy-ca.pem              # TLS-inspecting proxy
  authorizationFile: /var/run/tool-orchestrator/proxy-authorization
  bypassHosts: [".svc.cluster.local"]   # reached directly
```

`url`, `caFile`, `authorizationFile` and `bypassHosts` become the `outbound`
setting of every component. With `cidr` and `port`, every component's network
policy allows egress to the proxy. Workspace commands use the same `url`
unless `cli.workspace.proxyURL` is set, and with `cidr` and `port` their
namespace allows only the proxy and DNS.

## Components

**Wiring is automatic.** An enabled `internet` or `cli` becomes the API's
`internet` or `cli` target, and the durable coordinator executes on the same
targets as the API. The API forwards the call with the tool's `remote_name`
as its `tool_id`, and the component authorizes it again in its own catalog,
so a CLI or Internet tool reached through the API needs
`tool_id` equal to `remote_name` (the skill name, or `web_search` /
`web_read`) when every component reads the same catalog. With the CLI
enabled, the API and the coordinator default to a 60-second call deadline
(`timeout_seconds`) instead of 5.

**Internet tools.** `internet.config` carries the `internet` block
(`searxng_endpoint` or `brave_key_file`, and `reference_key_file`, a 32-64 byte
signing key in the Secret) and `internet_policy`, the private policy service
that every search and page read must pass. `internet.blockedDomains` lists
domains no one can search or read, whatever that service answers.
Which sites are allowed, denied domains, blocked terms and blocked content
categories (for example violence) come from that policy service per tenant
and agent; the categories are enforced by its guardrail. Without the service
every Internet call is refused.

**CLI controller.** The chart creates the pods' namespace
(`tool-orchestrator-sessions` for `backend: pod`,
`tool-orchestrator-workspaces` for `backend: workspace`), its service account,
role, quota, limits and deny-all network policy, the approved profile, and
the admission policy (`cli.admission.install`) that admits only pods matching
that profile. These names are fixed, so one release per cluster enables the
CLI. Skills go in `cli.config.cli.skills`.

- `backend: pod` admits only `cli.session.image`, and only on nodes labeled
  `tool-orchestrator.dev/session-profile-ready=true` with the seccomp profile
  `cli.session.seccompProfile` installed. Session pods use user namespaces,
  which need Kubernetes 1.33+ with containerd 2.0+ or CRI-O 1.25+ (see
  [cluster prerequisites](https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/blob/main/docs/deployment/cluster-prerequisites.md)).
- `backend: workspace` needs `cli.workspace.image` and a sandbox
  `cli.workspace.runtimeClass`; skill images must equal that image. With
  `cli.workspace.storage: disk`, set `cli.workspace.diskMi` to the largest
  skill `disk_mi`.

The controller needs egress to the Kubernetes API server: add it to
`cli.networkPolicy.egress`.

**GetStandard validator.** A Deployment of the validator image
(`standards.image`, built from `examples/standards-validator` with your rules)
behind a Service only the API reaches, with no egress, a read-only root
filesystem and `/tmp` in memory. `standards.tokenSecret` holds the `token` both
sides mount; `standards.profiles` becomes the API's `standards.profiles`. See
[GetStandard](../../docs/features/get-standard.md).

**GetSchedule coordinator.** One replica, `Recreate`, with a persistent volume
for its encrypted journal (`schedules.storage`, `ReadWriteOncePod` by default).
The API's config gets `schedules.coordinator_url` and the service token path;
the coordinator gets `hub.url` (required: the agent-runtime endpoint that
receives the signed events). `schedules.keysSecret` (required) is a Secret used
only by GetSchedule, with `token` (shared service token, 32+ bytes),
`journal.key` (exactly 32 bytes) and `hub.key` (the event signing key): the
coordinator mounts all three, the API only `token`, so no API pod can sign an
event. Give the coordinator a narrow `schedules.credentials.existingSecret`
(identity and registry only). Its NetworkPolicy admits only the API; add
egress to the identity provider and to `hub.url` in
`schedules.networkPolicy.egress`. See
[GetSchedule](../../docs/features/get-schedule.md).

**Durable coordinator.** One replica, `Recreate`, with a persistent volume for
its inbox (`durable.storage`) and a Secret with an `inbox.key` entry
(`durable.inboxKeySecret`). The volume defaults to `ReadWriteOncePod`; use
`ReadWriteOnce` only when the storage class does not support it. The volume is
kept on `helm uninstall`. The coordinator is not behind the API: the runtime
calls its Service (`<release>-kubernetes-tool-orchestrator-coordinator:8080`),
which serves `POST /v1/invocations` and search, but not `/mcp` or Pulse.
Pointed at it, the reference client sends executions as receipts on its own.

**Kubernetes catalog.** `catalog.enabled` serves ToolDefinition and
ToolExecutionPolicy resources of `catalog.namespace` as the API's catalog
(install `deploy/operator` first: CRDs, namespace, quota). The chart turns the
API's registry into `{kind: kubernetes, catalog: {namespace, tenant_id,
refresh_seconds}, upstream: <your registry>}`, so put the registry (for
agent bindings) in `common.config` or `config` as usual; the other components
keep it unchanged. A registry you already set to `kind: kubernetes` is kept and
its `catalog.namespace` must equal `catalog.namespace`. Only the API container
gets a projected token of its ServiceAccount (`catalog.tokenExpirationSeconds`,
default one hour) and the cluster CA at
`/var/run/secrets/kubernetes.io/serviceaccount`; the pod keeps
`automountServiceAccountToken: false`. A Role in the catalog namespace allows
only `list` on the two resources. With network policies, set
`catalog.apiServer.cidr` and `port` to the API server endpoints (`kubectl get
endpointslices -n default -l kubernetes.io/service-name=kubernetes`; often port
6443). A catalog near its 2,048-definition quota needs more API memory than the
default 256 MiB limit; see [register a tool](../../docs/getting-started/register-a-tool.md#option-c-kubernetes-crds).

```yaml
catalog:
  enabled: true
  namespace: tool-orchestrator-catalog
  tenantId: acme
  apiServer: {cidr: 10.0.0.1/32, port: 6443}
```

## Network policies

`networkPolicy.enabled` (default true) gives every component a policy that
denies all traffic except: DNS to `kube-dns` (`networkPolicy.dns`), calls
between this release's components, the proxy when `proxy.cidr` is set,
API-to-API traffic on the peer port (`large_results.peer_port`, default 8443,
mTLS) when `config.large_results.peer_service` is set or `existingConfigMap`
is used, and the Kubernetes API server with `catalog.enabled`.
Add the rest per component: the runtime's ingress, identity and catalog
providers, tool targets, the Kubernetes API for the CLI controller. Policies
take effect only when the cluster's network plugin enforces them.

## Values

| Value | Default | Meaning |
| --- | --- | --- |
| `credentials.existingSecret` | `""` | Required. Secret mounted read-only (mode 0440) at `/var/run/tool-orchestrator/` in every component; `<component>.credentials.existingSecret` overrides it. |
| `common.config` | `{}` | Configuration shared by every component. |
| `environment` | `""` | Deployment environment (`dev`, `hml`, `prd`...) for every component: on audit events, spans and `X-KTO-Environment` to integrations. |
| `config` | `{}` | The tool API's configuration. With `common.config`, at least one is required unless `existingConfigMap` is set. |
| `existingConfigMap` | `""` | A ConfigMap with `config.json` for the API instead (no automatic targets). |
| `proxy.*` | empty | Corporate proxy, see above. |
| `image.repository`, `image.tag`, `image.digest` | released image | A published chart pins the image digest it was built with. |
| `serviceAccount.annotations`, `podLabels`, `env` | empty | Workload identity and environment of the API. |
| `autoscaling` | 2-4 replicas at 70% CPU | Needs metrics-server; with it disabled, `replicaCount` applies. |
| `podDisruptionBudget` | `minAvailable: 1` | Keeps one API replica during node drains. |
| `networkPolicy.*` | enabled, DNS allowed | See above. |
| `internet.*` | disabled | `enabled`, `blockedDomains`, `config`, `credentials`, `replicaCount`, `autoscaling` (1-3), `resources`, `env`, `serviceAccount`, `networkPolicy`. |
| `cli.*` | disabled | `enabled`, `backend`, `config`, `session`, `workspace`, `admission.install`, `credentials`, `replicaCount`, `resources`, `env`, `serviceAccount`, `networkPolicy`. |
| `catalog.*` | disabled | `enabled`, `namespace`, `tenantId`, `refreshSeconds`, `fetchTimeoutSeconds` (20, 5–60), `tokenExpirationSeconds`, `apiServer` (`cidr`, `port`); see the Kubernetes catalog above. |
| `metrics.podMonitor.*` | disabled | `enabled`, `tokenSecret` (`name`, `key`), `interval`, `labels`: a Prometheus Operator PodMonitor for `/metrics` of the API and the KTO components. |
| `standards.*` | disabled | `enabled`, `image`, `tokenSecret`, `profiles`, `replicaCount`, `checkSeconds`, `maxInflight`, `tmpSize`, `resources`. |
| `schedules.*` | disabled | `enabled`, `hub` (`url`, `allowHTTP`), `timezone`, `allowedAgents`, `keysSecret`, `storage`, `config`, `credentials`, `resources`, `env`, `networkPolicy`. |
| `durable.*` | disabled | `enabled`, `inboxKeySecret`, `storage` (`size`, `storageClassName`, `accessMode`), `config`, `credentials`, `resources`, `env`, `serviceAccount`, `networkPolicy`. |
| `resources`, `nodeSelector`, `tolerations`, `affinity`, `podAnnotations`, `imagePullSecrets` | | Standard pod settings. |

Every pod runs as non-root with a read-only root filesystem, no capabilities
and the runtime's default seccomp profile, like the kustomize bases in the
repository's `deploy/` directory. Only the CLI controller mounts a
service-account token, for its namespace-scoped role, and the API container
with `catalog.enabled` (a projected, short-lived token).

## Troubleshooting

- **A component's pod does not become ready after an upgrade:** its
  configuration was rejected; `kubectl logs` shows the reason, and the
  previous pods keep serving.
- **CLI calls fail with `forbidden`:** the tool's `tool_id` differs from its
  `remote_name` (see Components), or the agent is not bound to it.
- **Session or workspace pods are denied with "no params found":** the
  approved-profile ConfigMap is missing in the release namespace. In a test
  right after `helm uninstall` and `helm install`, the Kubernetes 1.30 API
  server kept reporting it missing until it was restarted.
