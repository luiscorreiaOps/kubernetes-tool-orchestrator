# Optional execution prewarming

Status: three optional profiles are implemented: warm CLI sessions (idle,
single-use session pods per skill; see [warm sessions](../features/warm-sessions.md)),
bounded session image preparation, and a native Internet HTTP worker
Deployment/HPA profile. Warm sessions are never reused; image preparation does
not reserve a session.

Prewarming is operator-owned configuration per execution profile. A model cannot
request additional warm capacity, select images, change owners, or broaden a
profile's network/identity permissions.

## Reference image preparation

`deploy/prewarming` is an optional Kustomize base, separate from the ordinary
API install. Replace its deliberately unusable image with the scanned reference
session digest and select the reviewed execution node pool. The Job runs only
the reference binary's fixed `--healthcheck`, with no user arguments, credentials,
volumes, or service-account token. It does not run a registered user skill.

The preparation namespace caps Jobs and pods at two, with a combined 200m CPU,
128 MiB memory, and 16 MiB ephemeral-storage budget. Each Job has one attempt,
one pod, a 60-second active deadline, and 60-second finished-object TTL. The
ready-node label must assert a finite kubelet pod PID limit as well as the
execution prerequisites. Network policy denies all pod traffic; image pulling
uses the kubelet's separately controlled registry access.

This prepares the image cache on the selected node and exercises process startup.
It does not reserve a reusable sandbox, create a user session in advance, cover
every eligible node automatically, or guarantee that image garbage collection
will retain the cache. Repeated preparation and per-node placement are operator
decisions bounded by the namespace budget. A completed Job cannot execute the
next tool call. Validate the rendered manifests and actual node/runtime behavior
before enabling this optional profile in a cluster.

## Workspace image cache on every node

`deploy/prewarming/workspace-image-cache.yaml` is a separate optional DaemonSet
in its own namespace (`tool-orchestrator-image-cache`, Pod Security
`restricted`, deny-all network policy). On each node with the selected labels
it pulls the reviewed workspace image in an init container that only runs
`--healthcheck`, then idles in a pinned pause image (1m CPU, 8 MiB request).
Unlike the Job above, it covers every eligible node, including nodes an
autoscaler adds later, and keeps the image referenced so image garbage
collection keeps it while the pod runs. It holds no workspace, user, chat or
credential and is never used to run a command. It is not part of the
kustomization; apply it on purpose with both digests replaced.

## Supported design boundaries

`deploy/internet-worker-pool` keeps one native Internet HTTP worker ready by
default when explicitly installed, scales to at most three, and budgets one
rollout surge pod. This is a continuously available service pool, not a pool of
assigned user sandboxes. Every request still authenticates its complete context
and checks current policy/guardrails. Shared warm process state never authorizes
a caller. The provider, credentials, reference keys, and strict Internet policy
are operator-owned configuration. This profile does not install SearXNG, enable
Internet access automatically, or grant CLI capabilities.

The namespace permits at most four pods, two CPU cores, 1 GiB RAM, and 128 MiB
ephemeral-storage limits including rollout surge. Each worker is capped at
500m CPU, 256 MiB memory, and 32 MiB ephemeral storage. HPA changes one replica
at a time with a 15-second upscale stabilization window and 300-second downscale
window. Resource metrics require a functioning metrics API; tune request-based
signals in a reviewed overlay for predominantly I/O-bound work. CPU alone does
not establish that another worker improves provider-side latency or quotas.

Startup is bounded by the probe window and deployment progress deadline. HTTP
connections and actor/cache state retain their existing finite idle/expiry
ceilings. A minimum ready replica avoids routine image/process startup per call;
it does not preauthenticate a tenant, promise a hot page cache, or eliminate
dependency latency. Per-worker admission budgets and caches remain local: three
replicas are not a distributed per-actor quota or a shared result cache. Keep
external global quotas at the existing policy/provider boundary when required.

Before installation, supply the scanned image digest, private configuration in
`tool-orchestrator-internet-config`, and mounted credentials/reference key in
`tool-orchestrator-internet-credentials`. Configure `mode: internet-tools` and
explicitly enable its Internet configuration and policy. Point mounted-file
paths under `/var/run/tool-orchestrator/credentials`, using `token_file` for
private providers. All mounts are read-only; there is no token, cloud role,
environment credential, PVC, or controller permission. Configure the reference
key consistently across worker replicas so valid scoped source IDs survive
replica routing; never use the journal encryption key as that signing key.

Default-deny networking requires reviewed allow policies for runtime ingress,
private policy/identity services, the chosen search provider, and explicit
direct/proxy/DNS paths. Add TLS/peer authentication separately. Direct mode and
corporate proxy mode keep the same destination validation; a proxy failure must
not enable direct or paid fallback. A single replica can be temporarily absent
during voluntary maintenance; choose at least two and adjust all aggregate
budgets if availability requires it. Mesh injection is disabled in the reference
base; review sidecar resources, health/drain behavior, identities, and egress in
an environment-specific overlay before enabling it.

- HTTP/MCP tools may keep a bounded worker Deployment ready. A ready process is
  not a preauthenticated user session: open tenant-specific MCP sessions and
  resolve tool credentials only for an authorized call.
- Image/runtime preparation can reduce cold image-pull/startup cost for CLI.
  It does not eliminate pod creation, admission, scheduling, or sandbox startup.
- An unassigned CLI pod must never contain user identity, arguments, credentials,
  a service-account token, or a cloud role. Assignment needs an atomic lease and
  a reviewed input channel. The current network-denied, no-exec reference runtime
  cannot safely become an arbitrary reusable worker by changing its command.
- A completed Kubernetes Job is not reusable. A warm Job pod requires a trusted
  bounded worker protocol; a suspended Job creates no warm execution pod.
- After one CLI/session assignment, destroy the sandbox. Do not recycle its
  workspace, process memory, temporary files, or network session into another
  actor, agent, chat, or tenant.

## Mandatory limits and fallback

Every enabled profile declares a minimum and maximum warm count, idle TTL,
maximum lifetime, aggregate CPU/RAM/disk/PID/pod budget, startup deadline, and
maximum concurrent preparation. Warm resources count against the same cluster
and namespace budgets as active work; scaling cannot bypass user reservations.
Idle preparation never acquires the user's tool permissions.

Report readiness, claimed/idle capacity, expiration, preparation failures, and
latency using bounded metadata. When warm capacity is exhausted, policy chooses
bounded cold execution, bounded waiting, or a controlled rejection. Never fall
back to a weaker runtime or duplicate an already dispatched operation.
