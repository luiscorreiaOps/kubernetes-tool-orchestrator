# ADR 0004: Optional Kubernetes catalog controller

Status: implemented (`registry.kind: kubernetes`, `deploy/operator`); cluster
validation required. Status updates on the resources are not implemented.

The default service must work without CRDs, Kubernetes API credentials, or an
Operator. An explicitly enabled Kubernetes registry provider reconciles
namespaced ToolDefinition and ToolExecutionPolicy resources into a bounded,
validated catalog. This optional mode follows the Kubernetes Operator pattern.
Installing CRD YAML alone is not an implemented Operator.

The first controller scope is one configured namespace and one configured
tenant. Kubernetes RBAC cannot constrain a field inside a custom resource, so
tenant identity must come from trusted namespace configuration, not a writable
spec. Agent membership and per-call identity stay in the existing registry and
identity provider. Cross-tenant deployment requires separate scoped instances
or a separately reviewed namespace-to-tenant mapping.

Tool definitions contain schema and routing/credential references, never secret
values. Policies restrict enabled definitions, target aliases, and effects.
They do not grant database record permissions or approve arbitrary writes.
Execution still uses the Core's authorization, resource policy, and credentials.

The controller uses bounded snapshot reconciliation with a fixed interval,
request deadline, item/page/byte ceilings, and an expiration on serving cached
state. Unavailable or structurally invalid snapshots fail closed without a
fallback registry. Invalid individual resources are quarantined so healthy tools
remain usable; duplicate IDs quarantine every conflicting definition. This
includes a resource whose spec does not decode or exceeds the catalog's
per-definition size. Ceilings are derived from the CRD maximums and the quota
(2,048 definitions): pages are sized for objects carrying the kubectl
last-applied annotation and managedFields, unused metadata is dropped while
decoding, and the total is budgeted by the decoded specs the catalog keeps,
not by raw response bytes. Missing or
disabled policies prevent their dependent definitions from being served. Definition deletion and
policy restriction must change the effective binding revision. Namespace-scoped
permissions are limited to listing these resources (no status updates); the
chart (`catalog.enabled`) and `deploy/api-catalog` give only the API container a
projected, short-lived token for it. The controller must not gain Secret, pod, Job, or cloud privileges.

This catalog controller is separate from isolated execution and Job management.
Automatic Job selection requires an operator-declared execution profile,
idempotency rules, resource admission, and an independently tested lifecycle.
A tool is never partitioned or retried merely because a model suggests doing so.
