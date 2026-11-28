# Optional session Job admission

Status: namespace-scoped extension for the optional externally managed CLI Job
backend. Live cluster validation remains a separate release requirement.

## Installation boundary

The ordinary installation grants no Job permissions to the CLI controller.
Enabling this extension requires two explicit stages: install admission and Job
quota first, then grant the separate controller-access profile only after
server-side validation. Applying a group of manifests is not an atomic security
transaction. Never grant Job creation while its admission boundary is absent.

Keep the existing session namespace's Pod admission, deny-all networking, resource
quota, LimitRange, prepared node requirements, and token-free session account.
The extension must not create a second execution namespace or bypass the shared
Pod-name reservations. It caps retained Jobs at 16 independently of the existing
16-Pod ceiling.

## Required envelope

- Job names and owner labels use the same deterministic session slots as Pods.
  The template retains the exact owner and slot labels.
- `managedBy` is exactly `tool-orchestrator.dev/session-controller`. Never allow
  the built-in Job controller or an absent custom manager as fallback.
- Creation is suspended. Activation can only change the original Job from
  suspended to active, preserving ownership, template, selector, and deadline.
  The runtime controller separately verifies API UID, manager, and resource
  version before its conditional activation patch.
- One completion, one parallel task, zero retries, a positive deadline at most
  120 seconds, and a 60-second finished-object TTL are mandatory. The selector
  is manual and matches only the deterministic slot label.
- No arbitrary Job owner references or finalizers. The controller deletes Jobs
  with UID preconditions and background propagation after Pod cleanup.
- The template retains independently approved images and seccomp profiles,
  fixed argv entry point, non-root user namespaces, no elevated capabilities,
  token/environment/secret/host isolation, prepared nodes, and memory-only
  workspace/result mounts. Actual Pods still pass the existing Pod policy.
- Controller privileges are namespace-scoped create/get/list/patch/delete for
  Jobs and patch for Job status. No new Secret, exec, log, cross-namespace,
  generic update, or cluster-wide permission is granted.

An externally managed Job records lifecycle; Kubernetes does not provide an
exactly-once external-effect contract. Dispatch uses the backend's one-Pod
reservation and UID fencing. Target-specific effect reconciliation remains
required after an uncertain failure.
