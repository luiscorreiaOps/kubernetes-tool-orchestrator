# API deployment and autoscaling

`deploy/api` is a Kustomize base for the ordinary API. It does not install CLI
execution, Internet workers, an operator, a metrics server, or a service mesh.
Those components have separate trust boundaries and must not share this account.

## Helm

The same API is published as a Helm chart, as an OCI artifact next to the
images and signed with cosign: on each `v*` release tag (chart version = tag)
and on pushes to `main` when `version` in `charts/kubernetes-tool-orchestrator/Chart.yaml`
is not published yet (an existing version is never overwritten):

```bash
helm install kto oci://registry-1.docker.io/rickdevops/kubernetes-tool-orchestrator \
  --version <release> --namespace kto -f my-values.yaml
```

The chart installs the API like `deploy/api` (security context, probes, HPA,
PDB, headless peer Service) and pins the released image by digest. The
Internet worker, the CLI controller (with its session or workspace namespace
and admission policy) and the durable coordinator are optional, each behind
`<component>.enabled`. `common.config` holds the configuration every
component shares, `config` the API's own, `proxy` the corporate proxy, and
`credentials.existingSecret` the Secret with the files they reference; see the
[chart README](../../charts/kubernetes-tool-orchestrator/README.md) and
[a complete example](../../charts/kubernetes-tool-orchestrator/examples/agent-gateway-values.yaml).
The prerequisites below apply to both installation methods.

## Installation prerequisites

1. Review and install `deploy/resources.yaml` in the intended cluster. Session
   resources do not enable CLI by themselves; independent admission is required.
2. Build and scan a release image. In an environment-owned overlay, replace the
   deliberately unusable `registry.invalid` image with its approved digest.
3. Supply `tool-orchestrator-api-config` with a `config.json` key. Use API proxy
   mode, port 8080, remote verified identity/registry/policy providers, and a Go
   memory target of 96 MiB for the reference 256 MiB container limit. Large
   catalogs belong in the remote registry rather than the ConfigMap.
4. Supply `tool-orchestrator-api-credentials` with required mounted credential
   files, including the metrics token. Set configuration paths under
   `/var/run/tool-orchestrator`. This account needs no Secret API permission.
   Private-port adapters currently take their service token through an environment
   variable: if needed, explicitly add only the selected `secretKeyRef` in the
   trusted API overlay. This is never permission to inject a token into CLI pods.
5. Add narrow ingress/egress allow policies for authenticated runtimes, private
   providers, approved targets, DNS, and collectors. The base denies all traffic.
   NetworkPolicy needs an enforcing CNI; see [cluster prerequisites](cluster-prerequisites.md). Add mesh-specific policies/probe handling
   and sidecar resource budgets after reviewing the actual installation.

Render the reviewed overlay with your pinned Kustomize version, then use an
explicit kubeconfig/context for server-side dry-run, diff, and apply. No command
in this base silently chooses a cluster, creates credentials, enables public
exposure, or installs a third-party image. Missing configuration, credentials,
image replacement, or network authorization prevents successful operation.

## Capacity and recovery

The HPA uses `autoscaling/v2` and CPU utilization, with two to four replicas.
It requires a working resource-metrics API. At the default settings, four pods
plus one rolling-update surge have hard container limits totaling 5 CPU and
1,280 MiB; sidecars and runtime overhead require additional explicit capacity.
CPU is a starting signal, not a promise of optimal scaling for waiting on tools.
Use measured active work, rejection rates, downstream budgets, and latency when
deciding whether to change this policy. Do not scale on tenant IDs or tool names.

Scale-up adds at most one pod per 30 seconds after a 15-second stabilization
window. Scale-down retains a 300-second history and removes at most one pod per
60 seconds. No autoscaler may raise execution permissions. Per-process limits
and caches multiply with replicas; shared provider/rate policy must enforce
deployment-wide ceilings. CLI namespace reservations are a separate mechanism.

Startup checks allow 60 seconds, readiness removes unhealthy pods, and liveness
checks the process rather than an external provider. The process cancels active
request contexts on termination and has a three-second HTTP shutdown window
inside a 15-second pod grace period. Interrupted writes are not replayed. The
runtime must handle an indeterminate dispatched side effect according to its
idempotency contract. A disruption budget preserves one replica during eligible
voluntary evictions; it cannot prevent node failures or force readiness.

Spread is best effort so a single-node local cluster can schedule both replicas.
Production overlays may require different failure domains. Preserve digest pins,
token isolation, resource ceilings, and network denial when customizing. Kubelet
PID limits, CNI behavior, admission, mesh drain, HPA timing, and failover need live
cluster validation; static manifest checks do not prove them.
