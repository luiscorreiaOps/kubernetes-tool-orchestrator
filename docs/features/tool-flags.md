# Tool availability flags

Flags restrict a tool's availability for verified users. They never create a
binding, approval, delegation, credential permission or target grant. Existing
catalog pauses and negative resource policies still win over an enabled flag.
This works independently of a memory, HTTP or Kubernetes registry, through the
shared Core used by API/MCP, CLI controllers, tasks and durable dispatch.

Flags neither retrieve secrets nor make credentials visible to models.

## Configure a source

```json
{
  "tool_flags": {
    "kind": "file",
    "environment": "development",
    "directory": "/var/lib/kto-tool-flags",
    "refresh_ms": 250,
    "required_tools": ["document_read"]
  }
}
```

Omitting `tool_flags` preserves existing tools. In an embedded Core,
`RequiredFlagTools` without a source denies those IDs. With a source configured,
`required_tools` makes missing/unmanaged flags deny by default. Use it before
publishing a new controlled capability. A missing rule or empty rules list on a
managed flag never enables it. A valid absent flag preserves legacy tools that
are not required; source failure is different and fails closed for the lookup.

The native file source only reads. Its directory must already exist, have
private Unix permissions (0700) and be owned/access-controlled for the service
UID. The journal is a private regular file (0600). Mount the **whole directory**
read-only into every KTO component and preserve coherent atomic rename semantics;
a file/subPath mount pins an old inode and is unsupported. The operator's
separate administrative process receives the writable mount. Do not mount this
directory into agent workspaces or make catalog-admin an agent tool.

Use a consistent POSIX filesystem with proven visibility across the participating
readers. The local two-reader tests establish the library contract, not the
coherence of an arbitrary network filesystem. Independent per-replica copies,
stale filesystem caches and unsupported mounts do not provide a global kill
switch. Validate the actual storage profile before relying on propagation across
nodes. Align the container UID with the private directory owner; do not relax
private permissions to make a mismatched UID work.

`refresh_ms` defaults to 250, accepts 10–1000, and limits local snapshot reuse.
Each eligible lookup re-reads/validates the authoritative journal after expiry.
A failed refresh does not reuse an expired enable. A decision retains the
snapshot's original expiry; hits cannot extend it. There is no maintenance
thread or unbounded cache per user. Limits cover 128 tenant+tool flags, eight
rules per flag, 32 values per selector and 128 KiB per policy. Measure journal
refresh CPU/heap for the actual history and schema workload before sizing pods.

An existing trusted control plane can instead implement the generic HTTP port:

```json
{
  "tool_flags": {
    "kind": "http",
    "environment": "development",
    "endpoint": "https://flags.internal.example",
    "token_file": "/var/run/integrations/tool-flags-token",
    "required_tools": ["document_read"]
  }
}
```

Choose exactly one service credential reference (`token_file` or `token_env`).
The configured corporate outbound policy applies; redirects are not followed.
KTO sends `POST /tool-flags/evaluate` with verified `subject`, `tool_id`,
`tool_version` and the operator-configured `environment`. The original runtime
proof is forwarded privately as `X-Runtime-Authorization`; it never enters model
input. The trusted service must verify that proof/context and enforce scope. It
returns only:

```json
{"managed":true,"allowed":false,"revision":"release-42","expires_at":"2026-11-28T23:59:59Z"}
```

That timestamp is illustrative: a real response must expire in the future and
within two seconds of receipt. Invalid/expired leases or revisions, timeout,
partition, unknown fields and denied integration requests fail closed. No HTTP
decision cache is added by KTO. A check of the delegation chain has at most a
two-second context budget; discovery as a whole uses the configured Core timeout. The HTTP service's own administration and storage
remain its responsibility; the native filesystem administration below is already
available without any vendor SDK or hosted flag service.

## Publish a policy

Run administration outside the agent/runtime identity. Authorization is the
private filesystem and writable-volume boundary, not a value supplied by a model.
Each change records the authenticated OS effective UID, UTC timestamp, reason,
parent revision, monotonic sequence, operation and complete policy. Never put
credentials or personal details in administrative reasons. There is no agent
HTTP/MCP mutation endpoint.

Create private operator configuration and change files (0600):

```json
{"directory":"/var/lib/kto-tool-flags","change_file":"/operator/change.json"}
```

```json
{
  "expected_revision": "initial",
  "reason": "reviewed staged release",
  "policy": {
    "emergency_disabled": false,
    "flags": [{
      "tenant_id": "tenant-a",
      "tool_id": "document_read",
      "enabled": true,
      "emergency_disabled": false,
      "rules": [{
        "environments": ["development"],
        "versions": ["1"],
        "agents": ["assistant"],
        "actors": ["user-a"],
        "rollout_basis_points": 10000,
        "seed": "release-1"
      }]
    }]
  }
}
```

```bash
catalog-admin flags apply /operator/flags-admin.json
```

Use `initial` only for an absent journal; subsequent changes require the exact
revision returned by the previous commit/history. A concurrent writer fails
rather than overwriting another operator. The writer uses a nonblocking exclusive
lock, private temporary file, file fsync, atomic rename and directory fsync.
Current policy and its audit record are one commit; a failed pre-publication write
does not publish a policy without its history. A directory-sync or receipt-output
failure can be indeterminate: inspect history before retrying, never assume the
old revision is still current.

All rules are ORed; within one rule all nonempty selectors and the rollout must
match. Selectors support environment, tool version, agent, actor and session.
Empty selectors match any verified value. Tenant and tool ID are mandatory on
every flag. `enabled:false`, per-tool emergency disable and global emergency
disable override all allow rules. The global switch affects every tool evaluated
through that journal, including legacy tools with no individual flag.

Rollout uses 0–10000 basis points and SHA256 of an unambiguous tuple of configured
environment, verified tenant, tool ID, operator seed and verified actor. An actor
stays in the same cohort across chats; session/agent restrictions remain separate
selectors. Changing the seed changes the cohort intentionally. Versions are only
availability selectors: flags do not rewrite a discovered version, schema or
route and do not provide multi-version registry routing or functional ranking.

To disable a tool, publish it disabled or set its emergency switch. Removing it
from a policy retains a disabled tombstone. This prevents deletion, including a
rollback to before the tool existed, from silently turning it into a legacy
unmanaged tool. Tombstones count toward the bounded policy capacity.

## Pause a native tool for maintenance

The same flags pause native tools at runtime, without a restart or a deploy:
a flag whose `tool_id` is the tool's name. `tool_orchestrator_get_vault`,
`tool_orchestrator_read_result`, `tool_orchestrator_pulse`,
`tool_orchestrator_get_schedule` and `tool_orchestrator_get_standard` can be
paused; discovery and execution (`tool_orchestrator_search_tools`,
`tool_orchestrator_execute_tool`) cannot, since catalog tools have their own
flags.

```json
{
  "expected_revision": "release-7",
  "reason": "validator upgrade",
  "policy": {
    "emergency_disabled": false,
    "flags": [{"tenant_id": "tenant-a", "tool_id": "tool_orchestrator_get_standard", "enabled": false, "rules": []}]
  }
}
```

While paused, the tool is not listed to the agents the flag selects, and a
call answers `unavailable` with "paused by the operator for maintenance; try
again later", so the model tells the user instead of failing silently. Rules
select agents, users and environments as for any flag (for example pause only
for one agent), and the change is recorded in the flag history. Publish the
tool enabled again (or remove the flag) to resume. Without a `tool_flags`
source a native tool is turned off only by removing its configuration block,
which needs a restart.

What a pause does not stop:

- **GetSchedule:** the coordinator keeps delivering runs that are due; only
  new requests (create, update, list, cancel, explain) are paused. To stop
  deliveries, stop the coordinator: runs due while it is down are delivered
  when it returns within `grace_minutes`, and otherwise reported to the user as
  missed (`scheduler_unavailable`), never executed late.
- **GetStandard:** tools guarded by an enforced profile keep requiring a
  passing check, so they are refused while the validator is down. To let them
  run unchecked during a maintenance, change the profile to `mode: advise`
  (configuration) before stopping the validator.
- **GetVault:** handles already granted can still be redeemed until they
  expire (at most their TTL); new grants are paused.

The global `emergency_disabled` switch also pauses every native tool above.

## History and rollback

Use a separate private configuration containing only `directory` for history:

```bash
catalog-admin flags history /operator/flags-history.json
```

Operator stdout contains private policy/history; do not collect it as a model
result or public log. The journal retains up to 32 complete revisions, with an
additional 2 MiB total bound. Oldest records are pruned as needed with an explicit
hash-chain anchor. Export retained history to the operator's audit system before
it leaves retention if longer retention is required. Hash chaining detects
corruption; it is not a signature against a privileged filesystem administrator.
An operator with write access to that volume belongs to the trust boundary.

Rollback is another `flags apply` with a new reason and expected current revision:

```json
{
  "expected_revision": "current-revision-from-history",
  "reason": "reviewed rollback",
  "rollback_revision": "retained-revision-from-history"
}
```

Supply `rollback_revision` or `policy`, never both. Rollback commits a new
sequence/revision; it does not rewind the journal or replay tool calls. A pruned
or unknown revision is rejected. Malformed/duplicate fields, invalid policy,
corrupted history, public files, stale writers, unavailable storage and missing
bootstrap fail closed. The runtime cannot repair or overwrite a corrupt journal.

## Enforcement and propagation

Discovery filters disabled catalog entries and rechecks a selected schema. Direct
execution checks availability after verifying its binding/definition and after admission, before consuming final dispatch approval and again
immediately before target dispatch. The final check happens after queue waiting,
credential resolution and final dispatch approval/checkpoint. Cached results are
also checked immediately before delivery. HTTP/MCP, ordered/event batches and
task/durable execution share those checks. Each delegated owner must pass, under
the same flag revision with a still-valid lease; a child cannot borrow an enabled
cohort to bypass its parent's restriction.

Configure the same source/environment/required IDs on **every independently
reachable KTO component**, including private CLI/downstream services. A public
front end cannot enforce a flag on a separately reachable unconfigured service.
This feature gates registered tool invocations; it does not retroactively erase
already delivered results or historical durable receipts. Transport meta-methods,
health probes, administrative operations and collector authentication retain
their own controls. This is not a replacement for those controls.

For the native source on a coherent shared directory, a publication becomes
visible to new checks within configured refresh time (at most one second), plus
the bounded scheduling/I/O time of the lookup. For HTTP, require the authority's
publication/replication bound in addition to the decision lease (at most two
seconds); KTO cannot invent that external guarantee. A queued call must pass a
current final check. A check racing with a publication can still use its valid
old lease: there is no claim of an instantaneous distributed kill or transaction
across flags, approvals and the external effect.

The explicit in-flight policy is **finish already-dispatched work**. Flags block
future dispatch/delivery checks; they do not interrupt an executor that has
already started. Use the existing runtime/job/session cancellation contract when
an operator needs cancellation, and reconcile uncertain external effects. Never
repeat effects or fall back to another path merely because a flag was disabled.

Execution audit adds `feature_flag_revision`, with controlled reasons
`feature_flag_denied` and `feature_flag_unavailable`. Metrics export only the
three fixed outcomes of `tool_orchestrator_tool_flag_checks_total`; they count
checks rather than calls, without tenant/user/tool/cohort/rule labels. Denials
before dispatch do not report a target failure to Pulse.

## Canary rollout with version comparison

A canary pairs a cohort flag with two versions of a tool served by your
registry:

1. Publish the new version to the registry for the canary cohort only (for
   example a cohort rule with `rollout_basis_points` on the new tool ID or, with one tool ID, a
   registry that serves the new definition to that cohort).
2. Watch `tool_orchestrator_tool_executions_total` by `version`. The reference
   alert `ToolOrchestratorToolVersionsDiverge` fires when two versions of a
   tool differ by more than 10 points in target failures for 15 minutes.
3. Promote by widening the cohort (new flag revision) or roll back with
   `catalog-admin flags apply` / the registry. Rollback creates a new revision
   and never repeats calls; calls already dispatched finish.

Promotion stays an operator decision: KTO compares and alerts but has no write
path from the serving API to flags or the registry.
