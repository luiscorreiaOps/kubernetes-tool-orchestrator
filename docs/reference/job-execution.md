# Optional externally managed CLI Jobs

Status: native CLI backend implemented; validation in progress. Live cluster validation is separate from
local protocol, concurrency, fault-injection, schema, and admission checks.

## Execution contract

The operator may select the CLI execution backend in trusted configuration.
The default remains direct Pod execution. A tool call or model cannot choose
the backend, namespace, image, service account, resource limits, owner, or lease.
The optional Job backend uses Kubernetes 1.35 or newer and the immutable
`spec.managedBy: tool-orchestrator.dev/session-controller` delegation field.
The native controller creates one existing constrained CLI Pod itself; the
built-in Job controller must never launch or replace its execution Pod.

This is a one-attempt execution policy. A node failure, missing Pod, interrupted
response, or uncertain result cannot authorize a replacement execution. It is
not a generic retrying batch scheduler or a reusable warm sandbox.

## Ordered safety boundary

1. Authenticate the full tenant, actor, agent, and chat context and validate the
   current agent/tool binding, selected skill, bounded argv, and deadline.
2. Reserve a deterministic tenant/actor slot using a Job initially suspended.
   Require its actual API-assigned UID, resource version, and unchanged external
   `managedBy` value before proceeding. A conflict is not a dispatch grant.
3. Unsuspend only with atomic UID/resource-version/managedBy/suspend
   preconditions. Unsupported, denied, malformed, or uncertain API responses
   fail closed. Never fall back to an ordinary built-in Job.
4. Create exactly one deterministic Pod with an owner reference to that Job UID.
   Retain the existing absolute execution lease, Pod UID fence, per-user shared
   slot ceiling, namespace quota, no-token/no-cloud-identity isolation, syscall
   restrictions, empty workspace, read-only image, and bounded termination result.
5. Read only the expected Pod UID and controller ownership. Return its bounded,
   protected result to the originating invocation. Update Job lifecycle status
   consistently without enabling a new execution or reusing a completed Pod.
6. Cleanup uses independent bounded contexts and UID preconditions. A process
   restart reclaims only recognized stale objects after their execution leases
   have expired; it never recreates the missing work. Inventory, pagination,
   retries, API response sizes, and reconciliation time remain bounded.

## Deployment and authorization

Enable Job-specific RBAC, admission, and object quotas only through an explicit
optional profile. The controller can manage Jobs and their statuses in its
execution namespace; it receives no new Secret, exec, cloud, or cross-namespace
rights. Session Pods receive none of the controller's permissions. Fail closed
if admission configuration or the independently approved image parameter is
missing. Admission must require external management, deterministic ownership,
one completion, one parallel execution, zero retries, bounded deadlines, and
the same strict Pod template boundary.

Keep execution namespaces private. Both Pod and Job specifications can contain
bounded user arguments, so Kubernetes audit policies must omit their request and
response bodies and operational logs must avoid those bodies. Credentials never
belong in argv. Restrict read access and enforce platform storage encryption and
retention independently of application result masking.

## Relationship to other modes

The Job wrapper prevents replacement by the built-in controller. It does not
deduplicate separate authenticated runtime requests or promise exactly-once
external effects. Use durable invocation receipts and stable runtime idempotency
keys when transport retries need deduplication. HTTP/MCP tool workers remain
independent services. The `jobdispatch` claim library remains a separate optional
foundation for a future independently attested network worker; the offline CLI
does not gain a token or network channel merely to consume that library.
