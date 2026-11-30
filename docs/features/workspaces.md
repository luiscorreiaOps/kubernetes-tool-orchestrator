# Optional persistent command workspaces

The workspace backend is separate from the restricted, single-use CLI. It runs
external executables inside an operator-approved sandbox RuntimeClass and image.
It does not make ordinary containers safe for hostile code. Do not enable this
profile until independent admission, runtime isolation and network enforcement
have passed live negative tests on the target environment.

## Controller configuration

Use `cli-controller` mode with a separate workspace namespace and account:

```json
{
  "execution_backend": "workspace",
  "namespace": "tool-orchestrator-workspaces",
  "service_account": "tool-orchestrator-workspace-sa",
  "runtime_class": "reviewed-sandbox",
  "max_pods_per_user": 2,
  "workspace": {
    "idle_seconds": 900,
    "lifetime_seconds": 3600,
    "allow_files": true,
    "max_file_bytes": 16777216,
    "proxy_url": "http://proxy.internal.example:8080",
    "ca_file": "/etc/ssl/certs/ca-certificates.crt",
    "user_namespaces": false
  },
  "skills": {
    "command-workspace": {
      "image": "registry.example.com/workspace@sha256:<reviewed-digest>",
      "commands": ["python3", "git", "bash"],
      "user_code": true,
      "timeout_seconds": 30,
      "memory_mi": 256,
      "cpu_milli": 250,
      "disk_mi": 64
    }
  }
}
```

This is the `cli` portion of the service configuration, not a complete service
file. Identity, policy, catalog, telemetry and runtime bearer forwarding use the
existing contracts. Register a CLI definition with the matching skill name and
a schema limited to the operations you intend to expose. File operations need
`allow_files` in addition to a current binding and policy authorization.

The workspace identity includes tenant, actor, product agent, chat, skill,
tool version, image and execution-profile configuration. Commands are serialized across controller replicas using an exclusive
Lease. Per-user slot Leases enforce the configured bound across chats/replicas;
a chat whose pod is still running reuses it without taking another slot.
A separate lifetime bounds pods and stale leases. The reconciler reclaims idle
pods under the same command Lease, rechecks their current deadlines, and uses
UID and resourceVersion preconditions on deletion. A renewal or changed pod
cancels that reclaim attempt. An explicit API rejection of pod creation (4xx)
releases the user slot; an uncertain response keeps it until the lifetime
expires. No command is replayed after a lost response. A stream failure discards the session; a remote side effect still
requires target reconciliation. A pod that ended on its own (evicted, out of
memory) is discarded the same way: the call fails with `workspace session
expired`, its slot is freed and the next call starts a new pod (with
`durable`, restored from the last snapshot; the ended pod is not archived).
A new pod always takes a fresh slot Lease, never one left by an earlier pod.

Each command has its own deadline, at most the skill's 120-second ceiling;
longer work (a clone, an install, a report) runs as a background command (see
below). Successful commands preserve files in the same pod's `/workspace`; they
do not preserve a shell's environment or working-directory changes. Pass the
directory with each call instead (`cwd`, below). The result returns
when the command exits, with the command's own exit code; background children in
its process group are killed at that point (or on cancellation) and do not delay
or change the result. A process that left the group (for example with `setsid`)
can delay the result by at most one second while output is drained.
Independent sandbox validation must also cover detached processes and PID
limits; process-group cleanup alone is not a hostile-code confinement boundary.
Without `workspace.durable`, files disappear with the pod; with it, they
survive idle or lifetime eviction (see below). Neither mode recovers files after node loss
or a pod killed before reclaim.

## Command and file protocol

```json
{"argv":["python3","-c","print('ready')"],"cwd":"repo/src"}
```

`cwd` is optional and relative to `/workspace` (at most 256 bytes, no `..`);
the directory must exist. Expose it in the tool schema so the model sends the
directory it wants on every call, for example:

```json
{
  "type": "object",
  "properties": {
    "argv": {"type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 32},
    "cwd": {"type": "string", "maxLength": 256},
    "operation": {"enum": ["run", "start", "status"]},
    "job": {"type": "string", "pattern": "^[a-f0-9]{16}$"}
  },
  "additionalProperties": false
}
```

The controller replaces any submitted deadline with the trusted request
deadline. It checks the executable against the configured allowlist. A general
interpreter is still general code execution; its flags cannot be made safe by
checking only the executable name.

File imports use `{"operation":"import","files":{"input.txt":"aGVsbG8="}}`;
exports use `{"operation":"export","paths":["output.txt"]}`. Values are
base64-encoded bytes. Limits are 16 files and 32 KiB of transferred file content
per call, 64 KiB encoded request, and 8 KiB per output stream. Paths are relative
and confined with root-relative filesystem operations. Existing import targets
are never overwritten. A multi-file import can partially succeed before an I/O
failure; inspect the workspace instead of blindly replaying the import. Export
rejects symlinks, special files and oversized output. Use these operations for
small text the model itself writes or reads; chat attachments and generated
documents use the file transfer API below.

A controlled file or directory rejection returns `exit_code: 1` and
`error_code: workspace_rejected`, without filesystem paths or exception text.
The workspace is retained. A lost/malformed control response is different:
completion is uncertain and the controller discards that session.

## Background commands

With `skills.<name>.background_seconds` (1–900, and within the workspace
`lifetime_seconds`), a command can run longer than the synchronous ceiling
without holding the model turn or the HTTP request:

```json
{"operation":"start","argv":["git","clone","https://git.example/repo.git"],"cwd":"."}
{"operation":"status","job":"3f2a9c0d1e4b5a67"}
```

`start` checks the allowlist like `run`, launches the command under a detached
supervisor and returns `{"job":"<id>","running":true}` at once. `status` returns
`{"job":"<id>","running":true}` while it runs and then the ordinary result
(`exit_code`, `stdout`, `stderr`, `truncated`), which can be read again. The
command is killed with its process group at its deadline (`exit_code` 124).
At most 2 background commands run per workspace (`error_code:
background_limit` beyond that) and the last 8 records are kept; an unknown job
returns `error_code: unknown_job`, and a job whose supervisor disappeared
(pod restart) returns `exit_code` 125 with `error_code: background_lost`. While
a job may run, the pod's idle deadline covers its deadline plus
`idle_seconds`, and later calls never move it earlier, so idle reclaim does not
cut it short; pod `lifetime_seconds` still bounds it. Commands and transfers
may run in the same workspace meanwhile, like a person working while a job
runs: the model must not write files the job is writing. Without
`background_seconds`, `start` returns 403. The controller and the workspace
image must both be at this version.

The runner receives its request through authenticated Kubernetes exec using
`v5.channel.k8s.io` and stdin half-close. It has no control listener and needs no
service-account token or user bearer. Command stdout travels over the exec
stream, never the pod's main-process log. The API still applies normal result
protection; the runtime must present artifact bytes only to their authorized
owner, not insert all exported base64 content into the model prompt.

## File transfer API (attachments and generated files)

The runtime, never the model, moves chat files in and out of the workspace with
the same user token and context headers it uses for `/v1/execute`. The routes
are served by the CLI controller, which owns the workspace backend; allow the
runtime to reach the controller Service in the network policy.

| Request | Effect |
| --- | --- |
| `PUT /v1/workspace/files?tool_id=<id>&version=<v>&path=<relative path>` | Store the request body as a new file: `201` with `{"path","bytes"}`. `Content-Length` is required (411 otherwise) and must not exceed `workspace.max_file_bytes` (413). Parent directories are created. |
| `PUT ...&path=<relative path>&replace=true` | Store the body in place of the chat's existing file (or as a new one), atomically: the new bytes go to a temporary file in the same directory and replace the old one in one rename, so a reader sees the old or the new file, never part of it. A failed or short upload leaves the old file. A directory and the read-only `.handoff/` copies are never replaced. `replace` accepts only `true`, once, on a PUT. |
| `GET /v1/workspace/files?tool_id=<id>&version=<v>&path=<relative path>` | Return the file bytes (`application/octet-stream`, exact `Content-Length`). |
| `GET /v1/workspace/files?tool_id=<id>&version=<v>` | List regular files: `{"entries":[{"path":"out/report.pptx","bytes":48213}],"truncated":false}` (at most 256 entries, 8 directory levels). |

`path` is relative, at most 256 bytes. Without `workspace.allow_files`, or for
a tool that is not a workspace skill, every route returns `403 forbidden`.
`tool_id` and `version` name the bound workspace tool, as in an execution; the
transfer reaches the same pod as that chat's commands and waits for its
command lock. Every transfer checks the current binding, tool version, feature
flags, the effect policy and the configured dispatch guard, as an execution
does. They receive the tool's declared effect and, as arguments,
`{"operation":"upload|replace|download|list","path":...}` plus `size_bytes` for
uploads, so a policy or guard can treat uploads differently from downloads.
Upload and replacement count as writes for audit: with `audit_required`
(including `audit_required_for: "write"`), the server reserves audit capacity
before the transfer and refuses it when the audit queue is full.

An upload may send `X-Workspace-Content-SHA256` with the lowercase SHA-256 of
the content. The policy and guard then also receive it as `content_sha256`,
and the server verifies the content before the workspace commits the file; a
mismatch stores nothing. A guard that must approve the exact bytes can deny
uploads without `content_sha256`.

Bytes are raw. They are not re-encoded, not placed in a tool result or the
model context, and not changed by result redaction, so binary documents
(PPTX, DOCX, PDF, images) arrive intact. An upload is kept only when exactly
`Content-Length` bytes arrive: an interrupted upload is removed, never stored
as a shorter file. Without `replace=true`, existing files and links are never replaced; reads accept
regular files only and links that stay inside the workspace. A download is
buffered up to the file limit so a failure returns an error status instead of a
truncated body. Rejections use `invalid_arguments` (400); storage failures,
including a full workspace volume, `unavailable` (503).

Size `disk_mi` and `memory_mi` for the files a chat keeps. By default
`/workspace` is a memory-backed volume, so stored files count toward the pod
memory limit (`disk_mi` up to 64). With `workspace.storage: "disk"` it is a
node-disk `emptyDir` with `sizeLimit: <disk_mi>Mi` (`disk_mi` up to 2048), the
pod requests `disk_mi` of ephemeral storage and is limited to `disk_mi` + 32
MiB, and files no longer use memory. The approved profile must then set
`workspaceStorage: disk` and the namespace LimitRange must allow that
ephemeral-storage limit; `/tmp` stays in memory. Durable snapshots still keep
at most 64 MiB.
`max_file_bytes` defaults to 16 MiB (at most 64 MiB). Each transfer is a
`workspace-file` audit event with `operation` and `result_bytes`, never the
path or content.

## Durable workspaces (optional)

`workspace.durable` keeps a chat's files when its pod is reclaimed (idle or
lifetime expiry). The reconciler takes the command Lease (so no command is
running), archives `/workspace` (regular files and directories only, at most
4096 entries; links, devices, `.handoff/` and anything 16 or more directories
deep are skipped), encrypts the archive with AES-256-GCM and stores it in
private object storage. The next session of the same tenant, user, agent, chat
and skill restores it into the new pod before the first command. Each skill of
a chat has its own snapshot, so two skills used in one chat never replace each
other's files; a new version or configuration of the same skill restores the
files its earlier version saved. When a skill has no snapshot of its own yet,
the chat-wide snapshot saved by releases before per-skill snapshots is
restored, and the next reclaim saves it under the skill's name.

Snapshots go to object storage in one of two ways. With `s3`, the controller
signs each request to the bucket itself (SigV4) with its own workload identity
(EKS Pod Identity or IRSA), and no capability service is needed:

```json
"durable": {
  "key_file": "/var/run/kto/workspace-key",
  "s3": {"bucket": "<bucket>", "region": "<region>", "prefix": "workspaces"},
  "handoff": true
}
```

Grant the controller's role only `s3:GetObject` and `s3:PutObject` on
`arn:aws:s3:::<bucket>/<prefix>/*`, plus `s3:ListBucket` on the bucket limited
to that prefix: without it a missing snapshot reads as 403 and is counted as
`restore_failed` instead of an empty new workspace. The bucket name must have
no dots; `prefix` is one to four lowercase segments. Default bucket
encryption, versioning and lifecycle stay on the bucket. Otherwise, the
controller requests each object capability from
`POST <capability_endpoint>/workspace-snapshot-capability` with its service
credential only (`capability_token_env`), since saves run in the background
without a user. The request carries `scope`, `key`, `method` (`GET` or `PUT`)
and `maximum_bytes`; the answer is the capability described in
[storage](storage.md). Grant this service identity only `GET` and `PUT` of
`ws-*` and `wsx-*` keys in the configured scope.

```json
"workspace": {
  "durable": {
    "key_file": "/var/run/kto/workspace-key",
    "provider": "s3",
    "scope": "workspaces",
    "allowed_hosts": ["<bucket-host>"],
    "capability_endpoint": "https://storage-capability.internal.example",
    "capability_token_env": "KTO_STORAGE_TOKEN",
    "max_snapshot_bytes": 16777216,
    "handoff": true
  }
}
```

| Field | Meaning |
|---|---|
| `key_file` | Exactly 32 bytes, readable only by its owner (mode 0600 or stricter). The controller does not start with a missing, short or group/world-readable key. |
| `s3` | `bucket`, `region`, `prefix`: sign requests with the workload identity; use instead of the capability fields below (exactly one of the two). |
| `provider`, `scope`, `allowed_hosts`, `capability_endpoint`, `capability_token_env`, `outbound` | Object storage as in [storage](storage.md): provider `s3`, `azure` or `gcs`, at most eight HTTPS hosts; `outbound` applies the proxy and CA policy (also to `s3` and its identity calls). |
| `max_snapshot_bytes` | Uncompressed content limit per workspace, default 16 MiB, at most 64 MiB. A larger workspace, or one with more than 4096 entries, is not saved (`save_failed`). |
| `handoff` | A new session of another agent of the same user in the same chat also receives read-only copies (mode 0400) of up to 3 earlier agents' snapshots under `.handoff/<agent-tag>/`. Copies are never archived again. |

Object names are derived digests (`ws-<hash>`), never tenant, user, chat or
file names. A snapshot is written as chunks under a fresh generation and then a
manifest with the SHA-256 of the archive, so an interrupted save never mixes
with the previous snapshot; a manifest or chunk that fails decryption or the
integrity check is not restored (`restore_failed`) and the session starts empty. The encryption binds
each object to its name, so objects cannot be swapped between workspaces.

Storage failures never block a call: a failed save still reclaims the pod (the
next session gets the previous snapshot, if any), and a failed restore leaves
the workspace empty or without a handoff copy. The restore result is recorded
on the pod before the first command runs; if it cannot be recorded, the call
fails and the next call restores again (files the first attempt restored
completely are kept, so the retry does not count as a failed restore). A pod whose restore failed keeps
serving, but its reclaim does not save, so the last good snapshot is never
replaced by an empty or partial workspace. Pods created before this record
existed keep saving as before.
Storage, integrity and extraction failures are counted in `tool_orchestrator_workspace_snapshots_total{event}`
(`saved`, `save_failed`, `restored`, `handoff`, `restore_failed`); a workspace
never saved is not a failure. Object storage serves two operations at a time
per controller and fails a third at once instead of queueing, so bursts of
restores can count as `restore_failed`. With durable workspaces a reconcile
round may take up to 2 minutes (5 seconds otherwise). Retention is the bucket lifecycle
policy; set it to the period chats may be resumed. Rotating `key_file` makes
earlier snapshots unreadable (sessions start empty).

## Image and deployment

`make build` builds `bin/workspace-runtime`. Build
`deploy/workspace-runtime.Dockerfile` with `WORKSPACE_BASE_IMAGE` set to a
reviewed digest containing the selected interpreters/CLIs and CA bundle. The API
image remains minimal. Do not copy the runtime application's secrets, credentials
or deployment environment into this base.

Install the separate `deploy/workspaces` resources and independently supply
`workspace-approved-profile` with the exact `image`, `runtimeClass`,
`lifetimeSeconds`, `proxyURL`, `caFile` and `userNamespaces` (string `true` or
`false`), and optionally `workspaceStorage` (`memory`, the default, or `disk`).
Its absence denies pod admission.

The first command of a chat creates its pod; when the image is not on the node
yet, that command also waits for the pull. `deploy/prewarming/workspace-image-cache.yaml`
is an optional DaemonSet that keeps the reviewed workspace image on every
eligible node, including nodes added later: an init container pulls it and runs
`--healthcheck`, then the pod idles in a pinned pause image, with no service
account token, no network and no user data. Set its node selector and
tolerations to those of the workspace nodes and both digests to the reviewed
images. With a sandbox RuntimeClass that pulls images inside the guest instead
of the node's image store, check that the cached image is the one used.
Keep the controller unable to modify those approvals. Verify the installed
RuntimeClass's actual boundary; its name is not proof of isolation.

The base denies all traffic (`workspace-deny-all`). When network commands are
required, add `deploy/workspaces/egress-proxy.example.yaml` to the environment
overlay with the proxy's own address and port: it opens only the proxy and
cluster DNS to workspace pods. It is not in the base kustomization on purpose:
without the proxy address it would only open DNS. A NetworkPolicy is enforced
only when the network plugin enforces it (for example the Amazon VPC CNI with
`enableNetworkPolicy=true`); confirm that a direct connection from a workspace
pod fails before relying on it. The proxy must
also deny metadata and unauthorized private destinations. Proxy environment
variables alone do not stop a program from opening direct connections. No
runtime/user/cloud credentials enter command environments. Filesystem, PID,
memory, CPU, TLS, admission and egress behavior require live validation.

Kubernetes exec uses the upstream [remotecommand v5 stream contract](https://github.com/kubernetes/kubernetes/blob/master/staging/src/k8s.io/client-go/tools/remotecommand/websocket.go).
