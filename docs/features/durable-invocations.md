# Optional durable invocation coordinator

The `durable-coordinator` mode records an invocation before dispatch and returns
a scoped receipt. It is separate from the ordinary horizontally scaled API.
The native file profile has one active writer and does not require a database.
It is a durable inbox with runtime-driven resumption, not a distributed broker
or an autonomous background workflow engine.

```mermaid
sequenceDiagram
    participant R as Authenticated runtime
    participant C as Durable coordinator
    participant J as Private encrypted journal
    participant P as Current platform policy
    participant T as Selected tool worker
    R->>C: Call + stable Idempotency-Key
    C->>P: Check binding, version, schema, and resource policy
    C->>J: Commit pending receipt
    C->>J: Commit exclusive attempt
    C->>P: Recheck current execution authorization
    C->>J: Commit dispatch checkpoint
    C->>T: Execute selected operation
    T-->>C: Protected result
    C->>J: Commit completion
    C-->>R: Receipt and result
    Note over C,J: After a crash, possibly dispatched work becomes indeterminate
```

## Configuration and deployment

Add this to an otherwise normal private HTTP/MCP tool configuration:

```json
{
  "mode": "durable-coordinator",
  "durable_inbox": {
    "directory": "/var/lib/tool-orchestrator/inbox",
    "key_file": "/var/run/tool-orchestrator/inbox.key",
    "capacity": 1024,
    "retention_seconds": 300
  }
}
```

The directory must already exist, be owned by the non-root process, and have
0700 permissions. Records use 0600 permissions. Mount a dedicated persistent
volume and a separately managed random 32-byte key file; mount configuration
and the key read-only. Do not mount this volume or key in any tool/session pod.
Never regenerate the key while retaining records: integrity failures stop startup
instead of silently resetting receipt history.

Use a separate Deployment with one replica, `Recreate` updates, no HPA, a
dedicated service account without Kubernetes/cloud privileges, no automatic
service-account token, and a private Service. Enforce network policy and private
authenticated identity/registry/policy/credential integrations. The file lock
refuses a second writer even if another process is accidentally pointed at the
same directory. Prefer a CSI volume with `ReadWriteOncePod` and an independently
validated local POSIX filesystem with working file locks, rename, and fsync.
Do not assume NFS/object mounts provide those guarantees.

The optional `deploy/durable-coordinator` Kustomize base supplies that separate
namespace, Deployment, ClusterIP Service, default-deny policy, limits, and a
64 MiB `ReadWriteOncePod` PVC. It is not included in the ordinary API install.
It deliberately contains an unusable image and no generated credentials. Before
applying it, configure these operator-owned prerequisites:

1. Set both container images to the same scanned release digest. Provide a
   reviewed CSI StorageClass supporting `ReadWriteOncePod`, filesystem volume
   ownership, locks, rename, and fsync. Select it explicitly in your overlay.
2. Create `tool-orchestrator-coordinator-config` with `config.json`, using
   `durable-coordinator` mode and the directory/key paths shown above. For this
   base, set `key_file` to `/var/run/tool-orchestrator/inbox/inbox.key`.
3. Provision `tool-orchestrator-inbox-key` containing an independently generated
   32-byte `inbox.key`. Mount private integration credentials separately through
   `tool-orchestrator-coordinator-credentials`; reference their mounted paths
   under `/var/run/tool-orchestrator/credentials` in configuration. Do not commit
   keys or place them in environment variables. Do not rotate the journal key
   independently of a controlled journal migration.
4. Add reviewed allow policies for authenticated runtime ingress and the actual
   private identity, registry, policy, credential, and worker destinations.
   NetworkPolicy does not provide TLS or replace peer authentication. No DNS,
   Internet, mesh control plane, or collector is implicitly permitted.
5. Render your overlay with `kubectl kustomize`, validate admission and CSI
   behavior, then apply it. The reference disables automatic mesh sidecars;
   enabling a mesh requires a reviewed overlay, startup/termination behavior,
   identity, resource budget, and network rules for that mesh.

An init container runs the same minimal image with the fixed
`--initialize-inbox` command. It receives only the PVC, creates a 0700 child
directory, rejects a child symlink, file, or permissive existing directory, and
synchronizes the parent. It receives no configuration, encryption key, service
token, or user invocation. It never changes existing permissions or clears
records. `fsGroup` grants access to the volume root and mounted 0440 key files;
`OnRootMismatch` avoids unnecessary recursive permission changes. If a CSI
driver changes the private child's permissions, startup rejects them; fix the
driver/ownership configuration rather than weakening the directory check.

The namespace caps active pods at one, Deployments at one, retained ReplicaSets
at three, PVCs at one, requested storage at 64 MiB, CPU at one core, and memory
at 256 MiB. HPA and Job objects are denied by quota. Init resources and application
resources fit the same budget. The provider may allocate a larger underlying
volume; the 16 MiB application journal ceiling remains independent of that size.
Pod PID ceilings still require node/runtime configuration. Default-deny rules
require a NetworkPolicy-capable CNI and do not cover node-side CSI traffic.

This is single-writer durability, not continuous availability. A node loss,
rollout, or storage interruption can temporarily prevent acceptance; the runtime
retains stable invocation keys and uses bounded retries. Do not force-delete a
stuck pod or detach its disk until the old writer has been fenced. File locking,
one-pod quota, and `ReadWriteOncePod` are complementary controls; none justifies
running an old and new coordinator against divergent copies of the journal.

The coordinator can call independent HTTP/MCP tool workers that scale separately.
The ordinary `tool-api` Deployment and existing synchronous/batch/task APIs keep
their current behavior. The coordinator exposes receipt routes and discovery;
direct synchronous/batch/task/MCP execution routes are rejected there, so a caller
cannot accidentally bypass its persistence boundary.

## Runtime protocol

The reference client (`examples/agent-runtimes/kto_client.py`) does this by
default: its first `tool_orchestrator_execute_tool` call to a durable
coordinator is answered `inbox_request_unavailable` (the coordinator does not
serve `/v1/execute`, so nothing ran), and from then on every execution goes
through `POST /v1/invocations` with a fresh key. A lost connection is resent
with the same key at most twice, so the tool never runs twice; a `pending`
receipt is resumed once; a completed call returns `{"result": ...}` as
`/v1/execute` does, and any other state returns `{"receipt": ...}` for the
runtime to poll or reconcile. Against an ordinary `tool-api` server nothing
changes. `KTOClient(..., durable=True)` skips the detection and
`durable=False` turns it off; `invoke_durable`, `invocation` and
`resume_invocation` are available for runtimes that manage keys themselves.

1. Generate one key for each product tool call and retain it with that call.
   Format: `<UTC Unix seconds>.<22–64 base64url characters>`. Use cryptographic
   randomness; do not let model text generate keys or owners. Reuse the exact
   key and arguments after a network failure, rather than generating a new key.
2. `POST /v1/invocations` with that `Idempotency-Key`, the ordinary verified bearer
   and context headers, and the usual `{tool_id, version, arguments}` body.
3. Read `id`, `state`, `expires_at`, optional generated `invocation_id`, `result`,
   and controlled `error_code`. A completed repeated call returns its recorded
   result without repeating the tool. Reusing a key with changed arguments fails.
4. `GET /v1/invocations/{id}` retrieves only a receipt owned by the same verified
   tenant, actor, agent, and chat. Current resource authorization is checked before
   returning a completed result. Another owner receives no receipt information.
5. For `pending`, refresh authentication through the existing application if
   necessary, then use `POST /v1/invocations/{id}/resume` with an empty body or
   `{}`. Use finite attempts, a deadline within `expires_at`, and bounded backoff.
   HTTP 202/429 supplies `Retry-After: 1`; the runtime decides whether to wait.

Calls still execute synchronously while the request is active. Core admission
controls their concurrency and bounded waiting. A pending receipt survives an
overload or pre-dispatch interruption, but it needs authenticated resumption;
there is no daemon silently replaying calls with an old bearer. The runtime may
submit independent tool calls concurrently, with a distinct stable key per call.
There is no batch-wide transaction or strict FIFO/fairness guarantee.

## Crash and failure semantics

| State | Meaning | Safe next action |
| --- | --- | --- |
| `pending` | Committed, with no successful dispatch checkpoint | Resume with current authentication and policy |
| `leased` | One request reserved the attempt, before dispatch | Poll; restart recovery makes it pending |
| `running` | Dispatch checkpoint committed; an external effect is possible | Poll; restart recovery makes it indeterminate |
| `completed` | Result committed | Read the receipt; never execute again for this key |
| `rejected` | Execution rejected before dispatch | Inspect policy/version/input; no automatic replay |
| `indeterminate` | Dispatch may have happened, but completion is not confirmed | Reconcile with the target or a tool-specific idempotency contract |
| `expired` | Receipt lifetime ended | No execution or result; payloads are removed |

A process can fail between dispatch and result commitment. Exactly-once effects
cannot be promised for an arbitrary remote tool. The coordinator conservatively
refuses to replay an indeterminate operation, including one registered as a read.
It does not infer idempotency from a developer-supplied label.

An acceptance/lease/checkpoint write must succeed before progressing. A full
journal returns a controlled rejection. Final result commitment uses a separate
three-second context so client cancellation does not itself discard a completed
result. If completion cannot be committed, the live receipt immediately becomes
indeterminate instead of leaving clients waiting for an attempt that has ended.
The durable dispatch checkpoint still prevents automatic replay after restart.
Underlying kernel/filesystem stalls still require platform storage and
process-recovery controls; a context cannot force a blocked kernel fsync to stop.

## Bounds, privacy, and operations

Hard ceilings are 4,096 retained records, 16 MiB of encrypted record contents,
approximately 136 KiB per record, 128 retained records and eight pending/leased/
running records per tenant/actor, and the existing HTTP/core execution limits.
The configured capacity may be lower. The first applicable limit wins; namespace
volume capacity must also budget filesystem metadata and one temporary record.
Admission also reserves the maximum result size and metadata headroom for each
pending/leased/running invocation. A queue cannot accept all remaining storage as
arguments and then discover that it has no space for authorized results. This
reservation can impose a lower effective record count than the configured limit.

Receipt lifetime is configured between 10 and 3,600 seconds. Timestamp checks
allow at most 30 seconds of positive clock skew. Expiration removes arguments and
results, retaining a payload-free tombstone for at most another minute; cleanup
runs every second. Idempotency is bounded by the receipt lifetime. After that,
an old timestamped key cannot create a new execution.

Journal contents include potentially sensitive tool arguments, so they use
AES-256-GCM with a fresh nonce and record-bound authenticated data. Runtime
bearers and resolved tool credentials are never serialized. File publication
synchronizes the record and parent directory before success. Encryption does
not remove the need for least privilege, volume encryption, key management,
retention/erasure procedures, and target-side record authorization.

File persistence has fsync and single-coordinator throughput costs. The ordinary
fast API benchmark is not a durable-throughput promise. Distributed high-rate
queueing requires an adapter with atomic distributed claims and explicit replay
semantics, not another replica sharing this in-memory index. Backups of catalog
metadata do not include these arguments/results. Never restore an old invocation
journal into active traffic without reconciling external effects and fencing old
receipt history; a stale backup is not proof that an operation never ran.
