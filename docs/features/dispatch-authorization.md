# Final dispatch authorization

An optional `dispatch_guard` connects KTO to a trusted service that authorizes
one exact invocation immediately before dispatch. It can require an atomically
consumed human approval for writes and a durably committed audit intent before
an effect. The ordinary `policy` still checks resource access and preflight;
this guard is a separate step and does not replace grants or target permissions.

```json
{
  "dispatch_guard": {
    "kind": "http",
    "endpoint": "https://policy.example.test",
    "token_file": "/var/run/integrations/policy-token",
    "require_write_approval": true,
    "require_durable_audit": true
  }
}
```

Without this block, existing execution behavior is preserved. Both requirement
flags default to false; explicitly enable them where those guarantees are
mandatory. Unknown or duplicate fields in this block are rejected before
outbound configuration inheritance, so a misspelled requirement cannot be
silently discarded. Even with both false, a configured guard requires a valid, current,
invocation-bound receipt. Deployment policy must protect this configuration
against callers and agents. The reference registry bridge does not implement
this new endpoint: enabling it against that bridge fails closed.

## Ordering and failure behavior

1. Check current bindings, definition version and arguments, including after the
   queue wait; run the ordinary resource policy for the delegation chain.
2. Resolve the tool-bound credential, when needed. This guard is not a policy
   boundary for the credential service itself; that service must independently
   authorize the resolution using runtime proof and current grants.
3. Call the guard once for the invocation and require a receipt bound to its
   scope. A credential provider configured as `http_invocation` receives
   the finalized arguments and invocation ID only after this step succeeds.
4. Commit any existing durable-coordinator dispatch checkpoint.
5. Check cancellation and receipt expiry again, then invoke the executor.

Preflight (`CheckInvocation`) never calls the guard or consumes an approval.
A cache hit also calls the guard before returning the answer, so the cache
cannot bypass its current decision. Batch and task calls have separate generated
invocation IDs. The guard receives the entire ordered delegation chain and must
check the permission intersection, not just the leaf agent.

Any denial, malformed response, missing approval/audit acknowledgment, expired
receipt or service failure prevents execution. No fallback or automatic retry
is performed. Guard failure is an authorization-stage event, not a failed health
sample for the tool target. The final checkpoint can fail after approval was
consumed; do not automatically return that approval to the pool or reuse it.
If a coordinator checkpoint was committed and the receipt subsequently expires,
the operation can require reconciliation even though KTO did not call the
executor. Conservative uncertainty must not trigger a retry of a write.

## Private service contract

`POST /dispatch-authorize` uses the integration service credential in
`Authorization` and the separately verified user/runtime proof in
`X-Runtime-Authorization`. It inherits the configured outbound TLS/proxy policy;
no redirects are followed. Plain HTTP is suitable only for an independently
protected local/mesh boundary. The service must verify both credentials and
must not trust the asserted Subject or requirement flags alone. Its deployment
policy can require stronger rules than the client requests, never weaker ones.

The request contains:

- `subject`: authenticated tenant, actor, agent and chat session.
- `definition`: exact versioned definition, including schema, target, remote
  name, credential reference and effect; this is private control-plane data.
- `delegation`: ordered ancestor Subjects, or null for a non-task invocation.
- `arguments`: bounded parsed JSON, not prompt or model-owned identity.
- `invocation_id`: KTO-generated correlation, not an inbound idempotency key.
- `scope_sha256`: hash of the canonical `DispatchScope` below.
- `require_write_approval` and `require_durable_audit`: configured requirements.

The response is a strict JSON object, at most 4 KiB, with no unknown or duplicate
members:

```json
{
  "allowed": true,
  "invocation_id": "generated-invocation-id",
  "scope_sha256": "64-lowercase-hex-characters",
  "authorization_revision": "current-policy-revision",
  "expires_at": "2026-11-28T18:00:20Z",
  "approval_consumed": true,
  "audit_committed": true
}
```

Both echoed bindings must match. Expiry must be strictly in the future and no
more than 30 seconds ahead of KTO's clock; the clocks require synchronization.
A revision is mandatory. `approval_consumed` must be true for a write when
required; `audit_committed` must be true for every guarded operation when
required. A read does not require human confirmation solely because write
approval is enabled. An `allowed: true` response by itself is insufficient.

### Scope hashing and approval consumption

The reference wire encoding is Go `encoding/json.Marshal` of the exported
`adapters.DispatchScope`, with fields in this order: `subject`, `definition`,
`delegation`, `arguments`. Arguments use the existing bounded JSON parser and
`json.Number`, map keys are sorted by the Go encoder and HTML escaping is
retained. This is **not RFC 8785**. Numeric spelling remains significant (`1`
and `1.0` have different hashes); argument member order and whitespace do not.
Definition schema encoding is part of the binding. Integrators should use the
exported type or validate against the reference encoder with shared test vectors.
Never authorize a supplied digest without independently checking its content.

The invocation ID is outside this hash. An approval can be issued for the exact
operation before KTO generates an invocation ID. The service then atomically
consumes that approval for this scope and invocation, checking its owner,
expiry, current policy/revision, resources, version and delegation. A change of
arguments, target, credential reference, schema, actor, chat or ancestor requires
a distinct decision. The backend must prevent concurrent double consumption
across replicas and reject replay; a matching receipt is not evidence that an
arbitrary backend implemented those guarantees.

## Attributes, resource filters and audit responsibility

Business attributes such as department/team must be fetched from an
authoritative source by the policy service, or derived from independently
verified claims according to its configuration. Never accept role, department,
filter ownership or approval assertions from model arguments. The service must
check every requested resource. A data/RAG target must enforce its authorized
filters before retrieval, including direct-ID access, pagination and follow-up
requests. KTO does not add tenant filters to arbitrary third-party schemas.

`audit_committed` acknowledges a durable **intent**, not durable completion.
The service must persist it before acknowledging and deny when its required
store is unavailable. The existing KTO completion event queue remains best
effort; a durable completion sink and crash reconciliation must be supplied and
validated separately if required. Keep all argument bodies, credentials,
secrets and full results out of audit logs; even the operation fingerprint
belongs to this private protocol, not a public metric or chat timeline.

The receipt adapter and its checks are implemented in KTO. The approval issuer,
atomic consumption store, policy/attribute source and durable audit service are
external integrations, not included production services. HTTP fixtures test
success, modified/expired/malformed receipts, concurrent consumption, revocation
on cached delivery and failures before dispatch. Production certification still
requires the real service, persistence failures and restart/recovery tests.
