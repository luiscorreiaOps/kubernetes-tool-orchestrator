# Operations

## Deployment boundaries

The optional [API Kustomize base](../deployment/installation.md) supplies a Deployment, private
Service, bounded HPA, disruption budget, and default-deny network policy. It
requires approved image/configuration/credential/network overlays before use.

Deploy the API and CLI controller separately. Use the namespace-scoped RBAC,
Pod Security, quotas, LimitRange, and session NetworkPolicy in `deploy/resources.yaml`.
Install and validate the independent session admission policy before accepting
CLI calls. Never grant the controller cluster-admin, access to Secrets, or
`pods/exec`. The session account must have no Kubernetes or cloud role.

Use immutable approved image digests. Restrict ingress to authenticated runtimes
and observability collectors. Production identity, registry, credential, and
delegation providers must be implemented against the existing platform contracts.
The environment identity provider is a local fixture, not production OIDC/PKCE.
Use private authenticated service networking and restrict egress to necessary
providers and targets. Do not expose configuration, registry-authoring endpoints,
or test-worker services publicly.

File configuration is read at startup. For large catalogs, prefer the remote
registry port: a Kubernetes ConfigMap has its own size limits, and client-side
apply annotations can impose a smaller limit than the data object itself. Do not
equate the application's 4 MiB file ceiling with ConfigMap storage capacity.

## Session nodes

The reference node-seccomp profile requires eligible Linux nodes with user
namespace support, an installed reviewed local seccomp profile, the readiness
label, a compatible OCI runtime, and a finite kubelet pod PID limit. Only the
operator can assign the readiness label. A label is an assertion about prior
node preparation, not an automatic seccomp installer or proof of isolation.

Apply default-deny networking with a working policy implementation, then test
denial against the Kubernetes API and metadata addresses. The reference syscall
filter independently rejects networking. Do not remove either layer to make a
test pass. Image pulling and node credentials must not become session mounts or
environment variables.

Kubernetes minor-version compatibility and vulnerability status are different
claims. Use patched node images, kernels, CRI/OCI runtimes, CNI, admission
components, and control-plane versions. Record exact patches actually tested.
An application image scan does not certify the security of the cluster.

## EKS Auto Mode

The ordinary API service is designed around standard Kubernetes primitives.
However, Auto Mode's managed nodes do not provide the same custom-node surface
as a node pool prepared with a local seccomp profile. Do not claim that labeling
an Auto Mode node installs that profile.

AWS documents Nitro isolated sandboxes for Auto Mode on Kubernetes 1.36 and newer,
with a runtime-specific network-isolation annotation and pod overhead. Its field
requirements differ from the node-seccomp profile, including user namespace
support. This needs a separate reviewed deployment/isolation profile and live
AWS validation; the current node-seccomp manifest must not be reused unchanged.
On 1.35, use a separately supported prepared execution pool or keep CLI disabled.
Never fall back silently to a weaker ordinary-container profile.

Authoritative prerequisites:
[Auto Mode](https://docs.aws.amazon.com/eks/latest/userguide/automode.html),
[isolated sandbox setup](https://docs.aws.amazon.com/eks/latest/userguide/sandboxing-isolated-setup.html),
[sandbox limitations](https://docs.aws.amazon.com/eks/latest/userguide/sandboxing-limitations.html).
This document identifies the integration boundary; it is not evidence of a live
AWS execution or a finished Nitro runtime adapter.

## Scaling and recovery

Set finite replica maxima, per-pod resources, node capacity budgets, and tenant
admission/fairness policies. Scale API and CLI controller deployments according
to their different work. User pod slots and namespace quotas remain shared across
controller replicas. Review autoscaler runtime overhead and sandbox-slot capacity
separately from API CPU.

Registry/identity outages reject execution; do not substitute an empty permissive
configuration. Do not automatically retry arbitrary writes. A runtime can retry
an explicitly idempotent read with a finite attempt budget and backoff.

Cancellation and cleanup use separate contexts. A controller crash can leave a
pod object after its execution deadline. The CLI controller's bounded reconciler
removes expired owned sessions using UID preconditions so slots recover. Each
command also has an absolute execution lease; deletion is not its only timeout.
Downstream MCP servers
must independently cap and expire sessions after unexpected client death.

For rollback, restore a previously scanned image/configuration and compatible
registry versions. Do not roll back a binding revocation merely to restore
throughput. After tests, remove only the explicitly created local resources;
never use a default kubeconfig for automated test cleanup.
