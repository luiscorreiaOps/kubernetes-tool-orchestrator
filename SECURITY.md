# Security

## Trust boundaries and responsibilities

KTO enforces tool authorization, bounded discovery, and controlled execution.
The integrating runtime verifies the original identity and agent selection. Each
target service authorizes access to its actual records, documents, objects, and
operations. The operator secures nodes, Kubernetes APIs, networking, ingress,
identity systems, storage, and the software supply chain. Prompts do not replace
any of these boundaries.

Treat the model, its messages, and all tool results as untrusted. Model-generated
arguments cannot grant bindings, ownership, roles, credentials, or approvals.
Credential references and execution routes originate in protected registries.

```mermaid
flowchart LR
  U[Untrusted model input] --> A[Server-side authentication]
  A --> B[Tenant, actor, agent, and session authorization]
  B --> C[Schema, version, and size checks]
  C --> D[Post-queue authorization recheck]
  D --> E[Isolated execution]
  E --> F[Bounded, redacted result]
  F --> R[Runtime treats result as data]
```

## Memory safety

Product code uses Go without `unsafe` or CGO. Automatic memory management and
bounds checking reduce memory-corruption risks.

Registry snapshots use locks; counters use atomics. Queues and collections are
bounded, and schema references (`$ref`, `$defs`, `$id`) are rejected. Core does not cache resolved
credentials. Go strings and internal runtime copies prevent a promise of perfect
credential zeroization immediately after a call.

## CLI session security

See the [CLI image security contract](docs/deployment/cli-image-security.md) for image
contents, command escape risks, admission requirements, and release evidence.

The controller authorizes the agent-bound skill and creates a pod with:

- Server-selected identity and a user namespace (`hostUsers: false`).
- Digest-pinned image and a skill/image executable allowlist.
- Unprivileged session service account without a mounted token.
- No cloud identity, cloud keys, secrets in environment variables, or credential volumes.
- Non-root execution, read-only root filesystem, and all capabilities dropped.
- A restrictive local seccomp profile that denies networking syscalls.
- Default-deny NetworkPolicy and Pod Security admission.
- Equal CPU/memory requests and limits, plus size-limited memory-backed workspace.
- Controller timeout, pod deadline, RLIMIT_NPROC, and a kubelet PID ceiling.
- Atomic per-user pod slots that remain effective across runner replicas.

Eligible nodes must have the seccomp profile installed. Only the operator may
assign the readiness label. Arbitrary hostile code requires a suitable sandbox
kernel or VM boundary; ordinary containers are not advertised as sufficient
protection against unknown container escapes.

The pod writes one bounded, redacted termination result. The controller does not
need `pods/exec` or access to Secrets. Session container logs receive neither tool
output nor environment contents. Cluster audit policy should avoid recording
session-pod status response bodies.

## Secrets and personal information

Redaction uses conservative field names and patterns for credentials, identifiers,
email addresses, phone numbers, and payment-card-like values. Credentials resolved
for a call are also masked literally before returning its result. Detectors can
produce false positives and cannot identify every personal detail, free-form name,
or encoded secret.

PII redaction does not prove tenant ownership. A target querying a database without
row/document authorization remains a defect in that target. Highly sensitive
tools need classification policies and, when appropriate, result denial.

Use opaque identifiers in audit events. Protect logs with access control,
retention, and a defined purpose. Never log arguments, workspaces, environment
dumps, prompts, complete results, or bearer tokens.

## Scaling, failure, and revocation

A new replica must not expand access when a cache is empty. Failed identity or
registry lookups reject execution. Bindings and versions are checked again after
queueing. Work already dispatched to a target is cancelled on revocation only
when `revocation_check_seconds` is set; cancellation does not undo effects the
target already made. Write operations require platform approval and appropriate idempotency.

CLI user quotas are not local counters. Namespace quotas and requests/limits bound
cluster impact. Cancellation triggers cleanup using an independent context. Pod
deadlines bound execution if a controller dies. The controller's reconciler
removes orphaned session pods, warm pods, Jobs, and per-user slot Leases after
their maximum lifetime, using UID preconditions.

## Release process

Each release keeps 100% Go statement coverage, passes the race detector, has no
unresolved static-analysis issues, and has no known vulnerabilities in its
dependencies or images. Kubernetes behavior is validated on a real cluster
(admission, isolation, quotas, deadlines, recovery) before a version is tagged.
Report the exact Kubernetes versions and node runtime used.

See the [threat model](docs/security/threat-model.md) and the
[OWASP assessment](docs/security/owasp.md). These checks are not OWASP
certification or a guarantee of absolute security.

## Reporting vulnerabilities

Report vulnerabilities privately through GitHub private vulnerability reporting
([Security tab](https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/security), **Report a vulnerability**). Include a
minimal reproduction, the affected version, the impact, and the environment.
Do not open public issues for vulnerabilities, and do not publish tokens,
personal data, or exploits that target someone else's installation.
