# Durable Job dispatch claims

Status: a native dispatch-claim library is implemented as a safety foundation.
It is not wired to a Job launcher, worker image, HTTP endpoint, or CLI backend.

A Kubernetes Job may start duplicate pods. Before a worker performs any tool
operation, a trusted control plane must attest the current Pod UID and its
controller Job UID and recheck current tool/profile authorization. A label or
worker-supplied identity is insufficient. Only a successfully persisted first
claim permits dispatch; a repeated claim is denied even for the same Pod UID.
The worker presents the profile revision and canonical arguments digest; both
must match registration. Attestation must bind those values to the actual
approved workload and payload, rather than trusting their presence in a request.

Bind each record to the verified tenant, actor, agent, chat, invocation, tool
version, canonical argument SHA-256 digest, immutable profile revision, Job UID,
and absolute deadline. The runtime
must generate a timestamped random invocation identifier once and retain it.
Changing any immutable registration field is a conflict. After process recovery,
a claimed operation becomes indeterminate and cannot be claimed or completed
automatically. External effects still require target-side idempotency/fencing.

Use a dedicated single-writer encrypted journal, separate from runtime receipts.
At most 1,024 records, 32 retained records per tenant/actor, 32 concurrent control
operations, 8 KiB per record, and 120 seconds per invocation are supported.
Keep payload-free metadata for at most 60 additional seconds before bounded
cleanup. A timestamped identifier cannot register again after its deadline.
No arguments, results, runtime bearer, or tool credentials belong in these
records. Completion records contain only a SHA-256 result digest.

An uncertain registration write is also denied conservatively. Its indeterminate
metadata can have no Pod UID because no worker has claimed it. A failed Claim
never authorizes execution, regardless of whether its journal publication later
becomes visible. The worker must treat every non-success response as denial.

The caller supplies trusted authorization and worker-attestation adapters; the
library exposes no unauthenticated transport. Those adapters must honor request
deadlines and authenticate the control-plane caller independently. Its local
mutex and single-writer journal do not provide distributed coordination. Never
share the journal with another coordinator or restore divergent journal copies
into active traffic. Storage stalls still require platform recovery/fencing.
