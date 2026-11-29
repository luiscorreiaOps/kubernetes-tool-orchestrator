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
Files disappear with the
pod; this profile does not promise recovery after idle eviction or node loss.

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
rejects symlinks, special files and oversized output. Larger product artifacts
need an independently authorized storage adapter, not an increased unbounded
JSON result or a shared cross-user volume.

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
