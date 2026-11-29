# Kubernetes Tool Orchestrator (KTO) — tool API

[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/kubernetes-tool-orchestrator)](https://artifacthub.io/packages/search?repo=kubernetes-tool-orchestrator)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/blob/main/LICENSE)

Governed tool execution for AI agents: agents discover and call only the tools
bound to them, with the user's verified identity, schema validation, limits,
audit and optional approval of writes. This chart installs the KTO tool API
(`mode: tool-api`). The CLI controller, durable coordinator and Internet
worker keep their kustomize bases in the repository's `deploy/` directory.

## Install

```bash
kubectl create namespace kto
kubectl -n kto create secret generic kto-files \
  --from-file=registry-token=./registry-token \
  --from-file=metrics-token=./metrics-token
helm install kto oci://registry-1.docker.io/rickdevops/kubernetes-tool-orchestrator \
  --namespace kto -f my-values.yaml
```

`my-values.yaml` needs at least the service configuration and the Secret:

```yaml
credentials:
  existingSecret: kto-files     # files appear under /var/run/tool-orchestrator/
config:
  mode: tool-api
  auth: {kind: oidc, issuer: "https://<idp>/", audience: "<api-audience>", jwks_url: "https://<idp>/keys", tenant: "<tenant>"}
  registry: {kind: http, endpoint: "http://<registry-bridge>:8080", token_file: /var/run/tool-orchestrator/registry-token}
  metrics_token_file: /var/run/tool-orchestrator/metrics-token
  targets:
    docs: {kind: mcp, url: "https://<mcp-server>/mcp"}
networkPolicy:
  ingress: []   # add your runtime's namespace
  egress: []    # add DNS, providers, targets, proxy
```

The configuration reference is in
[docs/getting-started/configuration.md](https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/blob/main/docs/getting-started/configuration.md).
Secret values never go in `config`: reference files of the Secret by path, or
environment variables added with `env`.

## Values

| Value | Default | Meaning |
| --- | --- | --- |
| `config` | `{}` | Service configuration, rendered as `config.json`. Required unless `existingConfigMap` is set. Unknown keys stop the start. |
| `existingConfigMap` | `""` | Use a ConfigMap with a `config.json` key instead. |
| `credentials.existingSecret` | `""` | Required. Secret mounted read-only at `/var/run/tool-orchestrator/` with mode 0440. |
| `image.repository`, `image.tag`, `image.digest` | released image | A released chart pins the image digest it was built with. |
| `serviceAccount.annotations` | `{}` | Workload identity: `eks.amazonaws.com/role-arn` (IRSA) or `azure.workload.identity/client-id` (with `podLabels: {azure.workload.identity/use: "true"}`), for `aws_sigv4`, `azure_entra` and S3 snapshots. |
| `env` | `[]` | Extra environment variables, for example a provider's `token_env` from a Secret. |
| `autoscaling` | 2–4 replicas at 70% CPU | Needs metrics-server. With it disabled, `replicaCount` applies. |
| `podDisruptionBudget` | `minAvailable: 1` | Keeps one replica during node drains. |
| `networkPolicy` | enabled, deny-all | Add the reviewed `ingress` and `egress` rules your environment needs; the policy only takes effect when the network plugin enforces NetworkPolicy. |
| `resources`, `nodeSelector`, `tolerations`, `affinity`, `podLabels`, `podAnnotations`, `imagePullSecrets` | | Standard pod settings. |

The pod runs as non-root with a read-only root filesystem, no capabilities and
no service-account token, as in the kustomize base.
