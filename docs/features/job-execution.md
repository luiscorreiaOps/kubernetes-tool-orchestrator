# Optional CLI execution through managed Jobs

The CLI controller supports an opt-in `job` backend on Kubernetes 1.35 and newer.
It creates externally managed Jobs and exactly one constrained execution Pod per
attempt. It retains the same skill registration, argv schema, verified context,
result envelope, deadlines, and shared per-user Pod slots as the default backend.
Tools and model prompts need no changes.

```json
{
  "execution_backend": "job"
}
```

Place this field inside the existing `cli` service configuration. Omit it or use
`pod` to keep direct Pod execution. Registered HTTP/MCP tools remain on their
existing execution paths. This option is a Kubernetes lifecycle integration;
it does not infer whether an arbitrary tool can be split into subtasks, select
resource profiles from model text, or make cold Pod startup faster.

```mermaid
sequenceDiagram
    participant R as Verified runtime
    participant C as CLI controller
    participant K as Kubernetes API
    participant P as Offline session Pod
    R->>C: Existing tool call and verified context
    C->>K: Reserve deterministic suspended Job
    K-->>C: Job UID, resource version, external manager
    C->>K: Compare-and-swap activation
    C->>K: Create one Pod owned by exact Job UID
    C->>K: Record active status
    P->>P: Enforce absolute lease and command allowlist
    C->>K: Read exact Pod UID and Job ownership
    K-->>C: Bounded termination result
    C->>K: Record terminal status and UID-fenced cleanup
    C-->>R: Protected result for originating invocation
```

The Job's immutable manager is
`tool-orchestrator.dev/session-controller`. The built-in Kubernetes Job
controller does not execute or replace its Pod. Creation is initially suspended;
the controller validates the API response before atomic activation. Unsupported,
mutated, denied, or uncertain responses never enable a fallback execution path.
The controller manually creates the same deterministic, offline session Pod.
A missing Pod is not permission to create a replacement for the same attempt.

Kubernetes documents external Job management as stable since 1.35. See the
[official Job delegation contract](https://kubernetes.io/docs/concepts/workloads/controllers/job/#delegation-of-managing-a-job-object-to-external-controller).
Do not downgrade the API server or controller manager while relying on that
contract. The Job template and actual Pod must also pass strict session
admission; unreviewed built-in Job-generated Pod names are rejected there.

## Installation order

1. Prepare the session namespaces, approved-image parameter ConfigMap, syscall
   profile, node/runtime PID ceiling, and existing Pod admission boundary.
   Keep controller workloads and new Job permissions disabled until admission
   and its independently managed parameters are installed and verified.
2. Render and install `deploy/job-execution`: this adds Job admission and the
   16-object Job quota only. It intentionally grants no controller access.
3. Verify both admission policies and bindings, including rejection of missing
   parameters, an ordinary built-in Job, altered ownership, and a privileged
   template on the actual cluster. Applying several resources is not atomic;
   a successful apply command alone does not prove a policy was enforced.
4. Install `deploy/job-execution/controller-access` only after those checks. It
   grants create/get/list/patch/delete Jobs and patch Job status only in the
   session namespace. It grants no Secret, exec, cloud, or cluster-wide rights.
5. Supply private controller configuration with `mode: cli-controller` and the
   chosen backend, a scanned image digest, identity integration, mounted service
   credentials, and reviewed network allow rules. The optional
   `deploy/cli-controller` base provides its Deployment, private Service, probes,
   HPA, and network denial; it assumes the common boundaries already exist.

The controller needs its Kubernetes API token. Execution Pods never receive
that token, a cloud role, secret mounts, environment credentials, a network
channel, or a reused workspace. The controller profile requires explicit
network permission to the actual Kubernetes API and private integrations. Do
not broaden the execution namespace network policy to make the controller work.

The reference controller scales from one to three replicas plus one rollout
surge, sharing the existing namespace budget with the ordinary API. Reservations
remain atomic across replicas. Budget their combined peak resources, not each
Deployment independently. One controller replica may be absent during voluntary
maintenance; raise the minimum and adjust budgets if availability requires it.
HPA operation requires the cluster metrics API and separate live validation.

## Failure and recovery

Only the returned Pod UID and matching controller Job UID can produce a result.
Cleanup uses UID preconditions, deletes the Pod explicitly, then deletes the Job
with background propagation. It never adopts an unrelated Pod occupying a
deterministic name. Job objects are not reusable warm Pods or durable receipts.

The controller publishes active status with a start time. Terminal status is
published only after a terminated container has been observed, with the required
success/failure target condition and start/completion times. A transport error
cannot be treated as proof that a running container terminated.

Independent cleanup and bounded stale-object reconciliation reclaim expired
Pod/Job reservations after the maximum execution lease. Inventory is limited to
16 pages of 16 objects per kind, under a five-second reconciliation budget.
An empty inventory page (`items: null`) is valid. An object whose name or owner
cannot be verified is never deleted; it is reported as an inventory failure
without stopping reclamation of the verified objects. Reclaiming an expired
slot deletes both its expired Job and its expired Pod, each with a UID
precondition, before the single creation retry; a Pod name that is still
occupied moves the reservation to the next per-user slot.
Job creation and activation do not retry an uncertain dispatch. Status/cleanup
failures are controlled errors; failed orphan cleanup emits a fixed maintenance
outcome without API bodies, argv, identities, or credentials.

Separate authenticated runtime requests are separate execution intents. Use the
durable coordinator and stable idempotency keys when retrying after a lost
response. External effect reconciliation remains target-specific; this wrapper
does not promise exactly-once effects or automatic replay after node failure.

Local HTTP fixtures, fault injection, schema checks, and CEL evaluation do not
replace live Job, API defaulting, CSI, node-failure, mesh, or conformance tests.
The reference remains unavailable for production approval until the supported
cluster matrix and environment-specific boundaries have passed.
