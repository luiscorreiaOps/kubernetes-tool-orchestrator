# Durable invocation control

Status: native single-writer file profile implemented. The ordinary in-memory
execution admission queue remains separate and does not survive process loss.
The durable profile is a scoped inbox with explicit authenticated resumption;
automatic distributed queue draining is not implemented.

## Required contract

- Durability is optional and explicitly enabled. An accepted receipt must be
  committed before dispatch; a full/unavailable journal must not acknowledge it.
- Derive tenant, actor, agent, and chat from the existing authenticated request.
  Bind a runtime-generated idempotency key to that complete scope and canonical
  arguments. A changed payload with the same key is a conflict, never new work.
- Bound active work, pending work, per-actor work, retained records/bytes,
  execution time, receipt lifetime, retries, and recovery scans.
- Separate acceptance, waiting, dispatch, completion, rejection, expiration,
  and an indeterminate external effect. Never retry a dispatched write merely
  because its response or worker was lost. A dispatch checkpoint must be
  persisted immediately before invoking the selected executor.
- Store payloads/results encrypted, with a separate mounted key and private
  storage. Never persist the runtime bearer, tool credential, workspace, or
  environment. Audit metadata and controlled outcomes only.
- Recheck current bindings, versions, resource policy, and credentials before
  execution. Result access must use current authentication and authorization.
- Recover waiting work without forgetting its receipt. Work needing a fresh
  identity proof waits for authenticated resumption; queue persistence must not
  silently turn an expired login into a reusable execution capability.
- Preserve the current synchronous/batch APIs. Durable calls use an explicit
  receipt contract; they must not claim batch-wide transactions or exactly-once
  external side effects.

## File-backed profile

A native file-backed inbox may use a dedicated persistent volume, atomic
publication, file and parent-directory synchronization, authenticated encryption,
and an exclusive writer lock. It is a single active coordinator, with replaceable
execution workers. It must fail startup on a second writer, corrupted journal,
missing key, or unsupported storage behavior. Do not attach its directory to
ordinary autoscaled API replicas or tools. High-throughput distributed admission
needs a broker/store with atomic distributed claims; a local mutex is not one.

Crash recovery must distinguish a reserved attempt that never reached its
dispatch checkpoint from a possibly executed effect. Receipt expiry is explicit;
idempotency promises have a bounded, documented lifetime.

## Optional Kubernetes installation

Provide a separate namespace and one-replica Recreate Deployment, with no HPA or
controller permissions. Use a dedicated ReadWriteOncePod PVC, bounded namespace
resources, deny-all networking, read-only configuration and key mounts, and
non-root execution. A fixed initialization command may create only the private
`inbox` directory beneath the mounted volume; it must not change existing
permissions, follow a child symlink, regenerate a key, or erase records. It must
synchronize the parent directory before success. Initialization receives no key.

Installation must fail closed until the operator supplies a scanned image,
matching durable configuration, separate key, and environment-specific network
permissions. Manifest rendering and structural checks are distinct from CSI,
admission, scheduling, mesh, and failover validation on a real cluster.

## Aggregate telemetry

The authenticated metrics endpoint must expose the seven fixed receipt-state
counts, retained-record capacity, reserved admission bytes including completion
headroom, and controlled capacity/storage/indeterminate counters. Never label
metrics with owners, tool IDs, receipts, URLs, arguments, or credentials. Update
accounting with state changes; scraping must not scan receipts, perform journal
I/O, or wait for a journal mutex held across filesystem operations. Counters are
process-local and reset on restart; recovered current-state gauges reflect the
journal. Telemetry credentials remain separate from runtime authorization.
