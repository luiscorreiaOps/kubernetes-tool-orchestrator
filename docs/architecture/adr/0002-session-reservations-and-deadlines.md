# ADR 0002: UID-fenced reservations and absolute execution leases

Release requires exact-revision and live cluster validation.
Later change: with warm pools and workspaces, user slots are coordination
Leases instead of pod names, and the controller Role also patches pods and
manages Leases (`deploy/resources.yaml`).

## Problem

Pod names reserve user slots across replicas, but a name can be reused after
deletion. An old request must not read the replacement pod's result or delete its
pod during delayed cleanup. Controller death can also leave terminal/pending pod
objects occupying namespace quota. A pod deadline alone does not prevent a job
that waits in the scheduler from starting after its caller has expired.

## Decision

Record the API-assigned UID returned by creation. Match that UID while reading
status and include it as a DeleteOptions precondition. A replacement UID rejects
the old operation. Neither a model-supplied ID nor a pod name establishes ownership.

The controller supplies an absolute lease capped by both the caller's deadline
and the skill timeout. The reference executable validates the lease before
starting, bounds argv independently, stops reporting late work as successful,
and exits when the lease timer expires. It accepts no lease duration above 120
seconds. The pod's Kubernetes deadline provides a separate execution bound.
Nodes and controllers require synchronized clocks.

The controller independently applies the skill timeout to its own context, even
when a library caller has no deadline. A shorter caller deadline takes precedence.
Waiting for a Pending pod cannot continue past that deadline; a response arriving
after cancellation cannot become a successful result. UID-fenced deletion uses a
separate five-second cleanup context. Cleanup failure remains an explicit error
and the bounded reconciler handles abandoned reservations.

Reservations become reclaimable only after 130 seconds, beyond the maximum
healthy execution plus cleanup allowance. Do not reclaim a recently terminated
pod immediately: its original request may still need to read the result.
Reclamation checks server metadata, session ownership labels, creation time, and
the UID deletion precondition. Another replica winning a recreated slot is a
normal bounded race, not permission to exceed the quota.

A controller background reconciler scans metadata-only pages every 10 seconds,
with a five-second work budget, 16 items per page, at most 16 pages, and bounded
continuation tokens. It deletes only expired recognized session reservations.
The service starts and stops the reconciler with its own lifecycle. It needs
namespace-scoped `list` in addition to create/get/delete; it has no Secret,
exec, log, or cross-namespace privileges. Maintenance logs contain controlled
outcomes and counts, without command arguments or workspace contents.

## Consequences

Controller restarts can recover shared quota without a permanent per-user cache.
The reconciler must be validated against real Kubernetes metadata projection,
pagination, admission, and delete preconditions. More than the supported inventory
ceiling is an explicit operational failure. It must not trigger an unrestricted
cluster-wide cleanup. Admission requires reconcilable names/ownership metadata.

A timeout cannot undo an already committed external side effect. External tools
still need target-side authorization, cancellation, and idempotency. Downstream
MCP session expiration remains the downstream server's responsibility.
