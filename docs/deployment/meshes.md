# Service meshes and execution isolation

The API, private integration ports, and existing HTTP/MCP tools use ordinary HTTP
contracts with bounded connections, explicit destinations, deadlines, and
controlled errors. Istio and Kuma can protect those service-to-service paths.
The deployment operator owns mesh identity, mTLS, policy, DNS, connection pools,
and proxy resource overhead. Do not assume an arbitrary mesh configuration is
safe simply because the application starts.

| Process | Integration rule |
| --- | --- |
| Tool API | A proxy may protect verified runtime ingress and private tool routes; preserve required identity/correlation headers without logging credentials. |
| Optional catalog controller | Give only the namespace-scoped CRD read role; mesh policy must not add Kubernetes or cloud privilege. |
| CLI controller | Its Kubernetes permission applies only to the session namespace; do not forward the controller identity to a session. |
| CLI session | Exclude the namespace from automatic sidecar injection and ambient enrollment; no additional container, Kubernetes token, mesh identity, or network access is permitted. |
| Internet worker | Isolate it from CLI/private data. Do not rewrite a validated public destination to private infrastructure or inject authorization into public requests. |
| Backup administrator | Run separately with its own narrow artifact capabilities; never give tools the backup key or administrative service credential. |

The session admission boundary intentionally rejects extra containers. A mesh
that injects a sidecar into a session must fail admission. Changing this rule to
make the mesh work would weaken the execution boundary. Existing mesh namespaces
and controller proxies can remain enrolled while sessions stay independently
isolated.

## Kuma

Validated with Kuma 3.0.1 on Amazon EKS 1.37. Opt-out is a pod **label**
(`kuma.io/sidecar-injection: disabled`); Kuma 3.x ignores the old annotation.
The CLI controller, Internet workers, durable coordinator, and image preparation
carry that label, and the session namespace is labeled disabled.

To enroll the API in the mesh (label `tool-orchestrator-system` with
`kuma.io/sidecar-injection=enabled`), the reference manifests need these
changes, because Kuma's dataplane and init container do not fit the restricted
defaults:

| Reference setting | Needed for Kuma | Why |
| --- | --- | --- |
| `automountServiceAccountToken: false` on the API | `true` | Kuma 3.x only injects pods with a service account token, which the dataplane uses to authenticate. The API's service account has no Kubernetes permissions, so the token grants nothing. |
| LimitRange minimum memory 32Mi | 16Mi (or set `kuma-init` resources) | `kuma-init` requests 20M. |
| Pod Security `restricted` on the namespace | Install Kuma CNI (recommended), or `privileged` with warn/audit `restricted` | Without CNI, `kuma-init` needs NET_ADMIN/NET_RAW as root. |
| `runAsNonRoot: true` at pod level | Set it on the application container instead | The kubelet otherwise refuses the root `kuma-init`. |

With Kuma CNI installed, only the first two rows apply. Session pods stay out of
the mesh in every case; the session admission policy rejects any injected
container.

## Budgets and retries

Set finite proxy CPU/memory/connection/retry budgets. Automatic retries for tool
writes are prohibited unless the target independently guarantees idempotency for
the original call. Proxy idle timeouts must accommodate the declared finite MCP
session lifecycle; never replace bounded cleanup with unlimited sessions.

Validate startup/readiness, graceful termination, authentication failure,
unavailable upstreams, timeout mapping, header preservation, denial of lateral
movement, and session NetworkPolicy using the actual mesh and CNI configuration.
Runtime compatibility does not certify an unknown network configuration. The
reference transport disables environment proxies; corporate egress needs an
independently reviewed design that preserves destination validation and credential
separation rather than an unrestricted proxy bypass.
