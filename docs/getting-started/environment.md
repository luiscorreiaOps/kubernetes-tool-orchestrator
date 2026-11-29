# What to fill in per environment

A checklist of everything an installation supplies: the configuration file,
the files mounted next to it, the environment variables KTO reads, and the
placeholders in the manifests. Field meanings and limits are in
[configuration](configuration.md); this page only says where each value goes
and when it is needed.

## How configuration reaches the process

Every component runs the same binary with one argument: the path of its JSON
configuration. The manifests mount it from a ConfigMap and the secrets from a
Secret, read-only:

| Component (`mode`) | Manifest | Configuration (ConfigMap) | Secret files |
| --- | --- | --- | --- |
| `tool-api` | `deploy/api` | `tool-orchestrator-api-config` → `/etc/tool-orchestrator/config.json` | `tool-orchestrator-api-credentials` → `/var/run/tool-orchestrator/` |
| `cli-controller` | `deploy/cli-controller` | `tool-orchestrator-cli-controller-config` → `/etc/tool-orchestrator/config.json` | `tool-orchestrator-cli-controller-credentials` → `/var/run/tool-orchestrator/credentials/` |
| `durable-coordinator` | `deploy/durable-coordinator` | `tool-orchestrator-coordinator-config` → `/etc/tool-orchestrator/config.json` | `tool-orchestrator-coordinator-credentials` → `/var/run/tool-orchestrator/credentials/`; inbox key `tool-orchestrator-inbox-key` → `/var/run/tool-orchestrator/inbox/` |
| `internet-tools` | `deploy/internet-worker-pool` | `tool-orchestrator-internet-config` → `/etc/tool-orchestrator/config.json` | `tool-orchestrator-internet-credentials` → `/var/run/tool-orchestrator/credentials/` |

With the Helm chart, the same files come from `credentials.existingSecret`,
mounted at `/var/run/tool-orchestrator/` in every component, and the
configuration from `common.config`, `config` and `<component>.config`; see the
[chart README](../../charts/kubernetes-tool-orchestrator/README.md).

Unknown keys in the configuration stop the start, so a misspelled field never
silently disables a control. Secret files are mounted with mode 0440 and an
`fsGroup`; files readable by everyone are rejected. Start from
`examples/kubernetes/api/config.json` or `examples/quickstart/config.json`.

## Configuration blocks per mode

| Mode | Required | Optional |
| --- | --- | --- |
| `tool-api` | `mode`, `auth`, `registry`, `targets` | `credentials` (any tool with `secret_ref`), `policy` (any `write` tool), `dispatch_guard`, `large_results`, `pulse`, `otlp`, `tool_flags`, `session_budget`, `trace_context`, `schema_cache`, `result_cache`, `outbound`, `metrics_token_file`, `audit_required`/`audit_required_for` |
| `cli-controller` | `mode`, `auth`, `registry`, `cli` | the same optional blocks; `cli.workspace` for chat workspaces |
| `durable-coordinator` | `mode`, `auth`, `registry`, `targets`, `durable_inbox` | `credentials`, `policy` |
| `internet-tools` | `mode`, `auth`, `registry`, `internet`, `internet_policy` | `outbound` |

`auth.kind: "env"` and `credentials.kind: "env"` exist for local development
only; production uses `oidc` or `http` identity and an `http` credential broker.

## Files to mount

Each private HTTP provider (`auth` with `kind: http`, `registry`, `credentials`,
`policy`, `dispatch_guard`, `task_policy`, `tool_flags` source, `internet_policy`)
takes `endpoint` plus exactly one of `token_file` (preferred) or `token_env`.

| Field | Content | Needed when |
| --- | --- | --- |
| `<provider>.token_file` | Service bearer for that private provider | Each `http` provider, unless `token_env` is used |
| `metrics_token_file` | Collector bearer for `/metrics` (24–256 characters) | To scrape metrics; without it `/metrics` is closed |
| `otlp.headers_file` | `Name: value` lines, for example a tracing API key | `otlp` to a collector that needs a key |
| `pulse.resources[].probe.headers.<name>.file` | A header value, for example an API key | Probes that authenticate with a static key |
| `pulse...headers.<name>.oauth2.client_secret_file` | OAuth 2.0 client secret | Probes that get an application token (client credentials) |
| `outbound.ca_file`, `outbound.authorization_file` | Proxy CA bundle; proxy credential | A corporate proxy that inspects TLS or needs authentication |
| `cli.workspace.durable.key_file` | Exactly 32 random bytes, mode 0600 | Durable workspaces |
| `cli.workspace.ca_file` | CA bundle seen by workspace commands | Workspace commands that go through an inspecting proxy |
| `durable_inbox.key_file` | Inbox encryption key | `durable-coordinator` |
| `internet.brave_key_file`, `internet.reference_key_file`, `internet.domain_list_file` | Search API key; reference key; protected domain list | `internet-tools`, per enabled source |
| `tool_flags` native `directory` | Private flags journal (read-only volume for KTO) | Native feature flags |

## Environment variables

KTO reads only these. Names chosen in the configuration (`token_env`,
`capability_token_env`, `variables`) are listed by the field that names them.

| Variable | Set by | Needed when |
| --- | --- | --- |
| `TOOL_ORCHESTRATOR_POD_IP` | The manifests (downward API `status.podIP`) | `large_results` with peers across replicas |
| `KUBERNETES_SERVICE_HOST`, `KUBERNETES_SERVICE_PORT` | Kubernetes, automatically | `cli-controller` and the catalog operator |
| `AWS_CONTAINER_CREDENTIALS_FULL_URI`, `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` | EKS Pod Identity, when the service account has an association | `aws_sigv4` targets or `cli.workspace.durable.s3` |
| `AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE` | IRSA, from the service account's role annotation | The same, when IRSA is used instead of Pod Identity |
| `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_FEDERATED_TOKEN_FILE`, optional `AZURE_AUTHORITY_HOST` | Azure Workload Identity webhook, from the service account's client-id annotation and pod label | `azure_entra` targets |
| The name in `<provider>.token_env` | Your Secret, as an environment variable | A provider configured with `token_env` instead of `token_file` |
| The name in `cli.workspace.durable.capability_token_env` | Your Secret | Durable workspaces through a capability endpoint (not with `durable.s3`) |
| The names in `auth.identities[].token_env` and `credentials.variables` | Local shell | Local development only |

Static cloud keys (`AWS_ACCESS_KEY_ID`, client secrets for Entra) are never
read. Workspace commands receive only `PATH`, `HOME`, `TMPDIR`, the proxy
variables and CA paths derived from `cli.workspace`; nothing from the
controller's own environment.

## Manifest placeholders

Every image is a deliberately unusable `registry.invalid/...@sha256:000...`
reference: replace each with your scanned image by digest in an environment
overlay.

| File | Replace |
| --- | --- |
| `deploy/api/workload.yaml`, `deploy/cli-controller/workload.yaml`, `deploy/durable-coordinator/workload.yaml`, `deploy/internet-worker-pool/workload.yaml` | KTO image digest; ConfigMap and Secret contents above |
| `deploy/workspace-runtime.Dockerfile` | `WORKSPACE_BASE_IMAGE` build argument: the reviewed base by digest |
| `deploy/workspaces/approved-profile.example.yaml` | `image`, `runtimeClass`, `lifetimeSeconds`, `proxyURL`, `caFile`, `userNamespaces`, `workspaceStorage`; created by the cluster administrator, not the controller |
| `deploy/workspaces/egress-proxy.example.yaml` | The proxy's own CIDR and port (only when workspace commands need the network) |
| `deploy/prewarming/image-preparation.yaml` | Session image digest and node selector |
| `deploy/prewarming/workspace-image-cache.yaml` | Workspace and pause image digests; node selector and tolerations of the workspace nodes |
| `deploy/seccomp/tool-orchestrator-session.json` | Install on the session nodes and set `cli.seccomp_profile` to its name |

## Cluster prerequisites outside KTO

These are not KTO settings, but the features above rely on them:

- A network plugin that enforces NetworkPolicy (for the Amazon VPC CNI,
  `enableNetworkPolicy=true`); otherwise the deny-all policies do nothing.
- A sandbox RuntimeClass (gVisor or Kata) for `user_code` skills and
  workspaces, with negative tests on the real nodes. See
  [cluster prerequisites](../deployment/cluster-prerequisites.md).
- The IAM role (Pod Identity association or IRSA annotation) or Entra
  federated credential bound to the KTO service account, scoped to the
  targets' resources only.
- For `workspace.storage: "disk"`, a namespace LimitRange that allows
  `disk_mi` + 32 MiB of ephemeral storage.

## Runtime side

The agent runtime needs the KTO base URL and, on every call, the user's
bearer, `X-Product-Agent-ID` and `X-Chat-Session-ID`. With the reference
client that is `KTOClient(base_url, user_token, agent_id, session_id)`; see
[integration](integration.md).
