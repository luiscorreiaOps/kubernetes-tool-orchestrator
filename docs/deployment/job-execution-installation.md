# Optional session Job installation

This extension supports the CLI controller's explicitly selected Job backend.
The default Pod backend does not require these permissions. It reuses the same
session namespace, isolated runtime, resource budgets, user slots, and Pod
admission; it does not install an unrestricted Kubernetes batch executor.

## Enable in two stages

1. Install the common security base, independently managed approved-image
   ConfigMap, and reviewed session node/runtime prerequisites. Keep the Job
   backend disabled while installing the boundary. If replacing an installation
   that already grants Job creation, revoke that grant before changing policy.
2. Apply `deploy/job-execution`. This installs only the Job admission policy,
   binding, and 16-Job quota; it grants no controller permissions.
3. In the cluster, verify that the admission policy has observed its
   current generation with no expression/type-checking warnings. Check that the
   approved-image parameter exists and the binding uses `Deny`, `Fail`, and
   `parameterNotFoundAction: Deny`. Run server-side dry runs as an administrator
   in the session namespace: the reviewed suspended custom-managed Job must
   pass; ordinary built-in Jobs, unsuspended creation, wrong images, elevated
   templates, and template changes during activation must fail. Offline schema
   and CEL tests do not substitute for this step.
4. Only after those checks pass, apply
   `deploy/job-execution/controller-access`. It grants the existing CLI
   controller account access to Jobs in the session namespace only. Configure
   its Job backend using the execution configuration contract, then restart
   that controller with the same approved release image.

```sh
kubectl apply -k deploy/job-execution
# Validate admission and parameters before granting controller access.
kubectl apply -k deploy/job-execution/controller-access
```

Do not combine these stages into an unchecked bulk apply: Kubernetes application
of multiple resources is not atomic and RBAC could otherwise become active
before admission is enforced. Restrict policy/parameter/RBAC changes to separate
trusted administrators. A namespace-scoped runner must not be able to rewrite
its own guardrails.

## Lifecycle and removal

The controller creates a suspended Job with the fixed custom `managedBy` value,
checks its API identity, conditionally activates it, and creates exactly one
deterministically named Pod. The built-in Job controller must never manage this
object. The session Pod has the actual Job UID as its owner reference; a label
alone does not prove ownership. Result reads and deletion keep their UID fences.

Foreground finalizers are intentionally absent. Normal cleanup deletes the
owned Pod using its UID and then deletes the Job with its own UID precondition
and background propagation. This avoids requiring metadata updates that could
be blocked by later policy changes. Reconciliation bounds abandoned objects;
it must never reinterpret another Job UID's Pod as an old attempt.

To disable the extension, stop new Job admission in the controller, drain or
reconcile active calls, and revoke the controller-access RoleBinding. Retain
admission and the Job quota until all session Jobs are gone. Removing admission
while a controller still has Job privileges creates an unsafe permission gap.
Keep the ordinary Pod boundary installed for the default backend.

The custom Job manager field is supported by the project's declared Kubernetes
API matrix, but actual admission/defaulting, runtime isolation, cleanup, and
recovery still require validation on each target cluster. The optional profile
does not claim managed-cloud, CSI, or mesh validation from offline tests.
