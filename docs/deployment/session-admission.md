# Session admission

`deploy/session-admission.yaml` is the node-seccomp reference profile. It uses
Kubernetes ValidatingAdmissionPolicy with `failurePolicy: Fail`, `Deny`, and
`parameterNotFoundAction: Deny`. See the official
[admission policy documentation](https://kubernetes.io/docs/reference/access-authn-authz/validating-admission-policy/).

Before enabling the binding, a trusted deployment administrator creates
`tool-orchestrator-approved-session-image` in `tool-orchestrator-system`. Its `data.image` is the
reviewed full image reference ending in `@sha256:<64 lowercase hex digits>`.
Its `data.seccompProfile` is `tool-orchestrator-session.json` or the independently reviewed
replacement installed on eligible nodes. The controller has no permission to
modify these parameters or the admission policy.

The policy applies to all pod creates and updates in `tool-orchestrator-sessions`, selected
using Kubernetes' namespace-name label. It permits exactly one container with the
approved image and executable; requires the session service account, user
namespace, local seccomp profile, non-root UID/GID, dropped capabilities, read-only
root, and no privilege escalation; and rejects credential environments, additional
containers, credential volumes, executable probes, and lifecycle hooks.

Two session shapes are admitted. A cold session
(`tool-orchestrator-session-<owner>-<slot>`) is created with its owner label and
argv. A warm session (`tool-orchestrator-warm-<pool>-<index>`) is created idle,
without an owner or argv, with one extra read-only downward API volume that
projects only the `tool-orchestrator.dev/assignment` annotation. Its only
permitted metadata change is one `idle` to `assigned` update that adds the owner
and the assignment. Updates that keep labels and annotations unchanged stay
allowed, because the garbage collector removes the `foregroundDeletion`
finalizer with an update; blocking it would leave deleted pods stuck.

Only memory-backed work/result volumes (plus the warm assignment volume) are permitted. Their configured size limits
are set by the controller; namespace LimitRange and ResourceQuota independently
bound container memory, including memory-backed volumes. CEL type exposure of
resource quantities varies: do not assume that an admission expression inspects
every quantity field unless it is checked against the target API schema.

Restrict mutation of the session service account and injection webhooks. A cloud
identity injector must not grant a role or add credential projections to session
pods. Injection that changes required image/container/volume/environment fields
is rejected. Review provider-specific workload-identity mechanisms separately.

Do not reuse this admission profile unchanged for an incompatible VM runtime.
Such a profile needs its own specification, policies, and live negative tests.
The policy does not protect against an administrator who can remove it or change
its approval parameters, nor does it replace kernel/runtime patch management.

## Rotating the approved image

Update the parameter ConfigMap in place (`kubectl apply` or `patch`). Do not
delete and recreate it under the same name: on Kubernetes 1.37 (Amazon EKS) the
API server kept evaluating the deleted object's old values after the ConfigMap
was recreated with the same name, which keeps a revoked image approved. If the
parameter must be recreated (for example after deleting the namespace), create
it under a new name and update `paramRef.name` in the binding.

When the parameter is missing, `parameterNotFoundAction: Deny` rejects every
session pod update as well, including the garbage collector's finalizer removal.
Keep the parameter in place while session pods exist.
