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
pods and expired leases with UID preconditions. No command is replayed after a
lost response. A stream failure discards the session; a remote side effect still
requires target reconciliation.

Each command has its own deadline, at most the skill's 120-second ceiling.
Successful commands preserve files in the same pod's `/workspace`; they do not
preserve a shell's environment or working-directory changes. The result returns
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
{"argv":["python3","-c","print('ready')"],"cwd":"."}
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
| `GET /v1/workspace/files?tool_id=<id>&version=<v>&path=<relative path>` | Return the file bytes (`application/octet-stream`, exact `Content-Length`). |
| `GET /v1/workspace/files?tool_id=<id>&version=<v>` | List regular files: `{"entries":[{"path":"out/report.pptx","bytes":48213}],"truncated":false}` (at most 256 entries, 8 directory levels). |

`path` is relative, at most 256 bytes. Without `workspace.allow_files`, or for
a tool that is not a workspace skill, every route returns `403 forbidden`.
`tool_id` and `version` name the bound workspace tool, as in an execution; the
transfer reaches the same pod as that chat's commands and waits for its
command lock. Authorization is the execution path: current binding and version,
feature flags, the user's fair share, and the effect policy, which receives
`{"operation":"upload|download|list","path":...}` as arguments. A write-effect
workspace tool therefore needs a policy decision for transfers too.

Bytes are raw. They are not re-encoded, not placed in a tool result or the
model context, and not changed by result redaction, so binary documents
(PPTX, DOCX, PDF, images) arrive intact. An upload is kept only when exactly
`Content-Length` bytes arrive: an interrupted upload is removed, never stored
as a shorter file. Existing files and links are never replaced; reads accept
regular files only and links that stay inside the workspace. A download is
buffered up to the file limit so a failure returns an error status instead of a
truncated body. Rejections use `invalid_arguments` (400); storage failures,
including a full workspace volume, `unavailable` (503).

Size `disk_mi` and `memory_mi` for the files a chat keeps: `/workspace` is a
memory-backed volume, so stored files count toward the pod memory limit.
`max_file_bytes` defaults to 16 MiB (at most 64 MiB). Each transfer is a
`workspace-file` audit event with `operation` and `result_bytes`, never the
path or content.

## Durable workspaces (optional)

`workspace.durable` keeps a chat's files when its pod is reclaimed (idle or
lifetime expiry). The reconciler takes the command Lease (so no command is
running), archives `/workspace` (regular files and directories only, at most
4096 entries; links, devices, `.handoff/` and anything 16 or more directories
deep are skipped), encrypts the archive with AES-256-GCM and stores it in
private object storage. The next session with the same tenant, user, agent and
chat restores it into the new pod before the first command.

The controller requests each object capability from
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
| `provider`, `scope`, `allowed_hosts`, `capability_endpoint`, `capability_token_env`, `outbound` | Object storage as in [storage](storage.md): provider `s3`, `azure` or `gcs`, at most eight HTTPS hosts; `outbound` applies the proxy and CA policy. |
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
the workspace empty or without a handoff copy. Storage, integrity and extraction
failures are counted in `tool_orchestrator_workspace_snapshots_total{event}`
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
`false`). Its absence denies pod admission.
Keep the controller unable to modify those approvals. Verify the installed
RuntimeClass's actual boundary; its name is not proof of isolation.

The base denies all traffic. Add reviewed DNS/proxy egress rules in the
environment overlay only when network commands are required. The proxy must
also deny metadata and unauthorized private destinations. Proxy environment
variables alone do not stop a program from opening direct connections. No
runtime/user/cloud credentials enter command environments. Filesystem, PID,
memory, CPU, TLS, admission and egress behavior require live validation.

Kubernetes exec uses the upstream [remotecommand v5 stream contract](https://github.com/kubernetes/kubernetes/blob/master/staging/src/k8s.io/client-go/tools/remotecommand/websocket.go).
