# Job dispatch safety foundation

The optional Go `jobdispatch` package coordinates a single durable claim before
an attested worker may execute. It does not create a Kubernetes Job, choose
placement, authenticate an HTTP caller, or replace the existing CLI executor.
Installing the project does not enable registered-tool Job execution.

```mermaid
sequenceDiagram
    participant C as Trusted execution controller
    participant D as Dispatch coordinator
    participant J as Dedicated encrypted journal
    participant A as Authorization and Pod attestation
    participant W as Attested worker
    C->>D: Register scope, tool, argument digest, profile, Job UID, deadline
    D->>A: Recheck current authorization
    D->>J: Commit immutable registration
    W->>D: Claim with matching Pod UID, scope, profile, argument digest
    D->>A: Verify actual workload and current permission
    D->>J: Commit first running claim
    D-->>W: Permission to dispatch once
    W->>W: Execute approved operation
    W->>D: Complete with matching ownership and result digest
    D->>J: Commit completion metadata
    Note over D,J: Running claims become indeterminate after recovery
```

The trusted controller generates one timestamped random invocation identifier:
`<UTC Unix seconds>.<22–64 base64url characters>`. Registration binds verified
tenant, actor, agent, chat, exact tool/version, SHA-256 canonical argument digest,
immutable profile revision, actual API-assigned Job UID, and absolute deadline.
Changing any field when registering the same invocation is a conflict.

Implement `Authority` against current platform authorization and independently
authenticated worker identity. `Attest` must verify the current Pod UID and
controller Job UID against the actual approved workload, including profile,
scope, and payload binding. Never accept arbitrary labels, a shared bearer,
or a runtime lease extending the registered deadline. The worker must enforce
that absolute deadline before dispatch; a successful claim cannot force a
delayed or compromised remote process to obey its lease. Never trust
claimed ownership, or an unverified caller-supplied UID. The interface is an
explicit platform trust boundary; no permissive production adapter or public
listener is provided by this package.

Open a dedicated private encrypted `inbox.FileJournal` with its own directory
and key, then pass it and the authority to `jobdispatch.New`. Do not share the
journal with runtime invocation receipts. Construction validates bounded records;
a recovered running claim becomes indeterminate before construction succeeds.
If construction fails, the caller must close its journal. On success,
`Coordinator.Close` owns journal shutdown.

`Register` commits metadata, `Claim` grants first dispatch, and `Complete` records
a SHA-256 result digest without raw output. Execute only after a nil `Claim`
error. A second claim is denied even for the original Pod UID: losing a successful
response does not authorize execution again. An uncertain write also denies
dispatch. This can sacrifice an operation to preserve the no-replay boundary.
External effects still require target-side idempotency/fencing.

Only the same attested Pod UID may complete a running, unexpired claim. Repeating
an identical completion is harmless; a changed digest or replacement Pod is
rejected. A recovered indeterminate claim cannot complete or dispatch
automatically. Reconcile external effects through a separate reviewed procedure.

Call `Prune` on a finite maintenance schedule. It scans at most 1,024 records and
removes only metadata past its deadline plus 60 seconds. Each tenant/actor retains
at most 32 records across agents/chats; 32 control operations enter concurrently.
A full journal or actor budget rejects registration. Failed cleanup never frees
capacity optimistically. Nodes/controllers require synchronized clocks. These
are single-writer bounds, not distributed coordination or a cluster-wide quota.

Job launching, the attested worker protocol, bounded result delivery, replacement
pod accounting, admission, and live cluster lifecycle validation remain required.
The offline CLI retains its deny-all network, no-token, no-secret, deterministic
Pod reservation behavior.
