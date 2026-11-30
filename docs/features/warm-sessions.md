# Warm CLI sessions

A cold CLI call creates a pod, waits for scheduling and container start, runs
one command, and deletes the pod. Warm sessions remove pod creation and image
start from the call path by keeping a small number of idle, unassigned session
pods ready per skill. Each warm pod still runs exactly one command and is then
deleted. Pods are never reused across calls, users, or agents.

Enable it per skill:

```json
"skills": {
  "report-cli": {
    "image": "registry.example.com/report-cli@sha256:<digest>",
    "commands": ["summarize"],
    "timeout_seconds": 30, "memory_mi": 128, "cpu_milli": 250, "disk_mi": 16,
    "warm": {"min_idle": 1, "max": 2, "idle_seconds": 120, "fallback": "cold"}
  }
}
```

| Field | Range | Meaning |
| --- | --- | --- |
| `min_idle` | 1–`max` | Idle pods the controller keeps ready. |
| `max` | 1–8 | Warm pods for this skill, idle or running. The sum over all skills is at most 8. |
| `idle_seconds` | 30–300 | An idle pod is replaced after this time, so it never runs on a stale lease. |
| `fallback` | `cold` (default) or `reject` | What a call does when no idle pod is available, or when its assignment would exceed the 20 KiB the session runtime reads (possible only for arguments with many characters JSON escapes, such as control characters, quotes or backslashes). |

## How a call uses a warm pod

```mermaid
sequenceDiagram
  participant C as CLI controller
  participant K as Kubernetes API
  participant A as Session admission
  participant P as Warm pod
  C->>K: Create Lease tool-orchestrator-slot-<owner>-<n>
  K-->>C: Created (per-user slot held)
  C->>K: List idle pods of the skill pool
  C->>K: JSON patch: test resourceVersion and state=idle, set owner, state=assigned, assignment
  K->>A: UPDATE (only idle -> assigned, once)
  A-->>K: Allowed
  K-->>P: Downward API file /assignment/request updated
  P->>P: Validate deadline and argv, run one command, write result
  C->>K: Read termination result, delete pod and Lease
  C->>K: Create a replacement idle pod
```

- **Atomic assignment.** The JSON patch tests the pod's `resourceVersion` and
  idle state, so two controller replicas cannot assign the same pod.
- **Bounded pool size.** Warm pod names are deterministic
  (`tool-orchestrator-warm-<pool>-<index>`), so replicas cannot create more than
  `max` pods even when they maintain the pool concurrently.
- **Per-user limit.** When any skill is warm, every execution (warm or cold)
  first creates a Lease named after the user and slot. Lease creation is atomic,
  so `max_pods_per_user` holds across both paths and all replicas.
- **No network input path.** Sessions cannot open sockets (the seccomp profile
  denies `socket`). The only input is a read-only downward API file with the pod's
  assignment annotation, which the kubelet refreshes after the update.
- **Admission.** The session admission policy accepts warm pods only without an
  owner or command at creation, and only one `idle` to `assigned` update that adds
  the owner and the assignment. A second assignment, a pre-owned warm pod, extra
  volumes, or extra containers are rejected.
- **Recovery.** Idle pods close to expiry are deleted with a `resourceVersion`
  precondition, so an assigned pod is never removed by pool maintenance. The
  reconciler removes warm pods and Leases that outlived their maximum lifetime.

## Capacity and cost

Idle pods hold their CPU and memory requests and count against the session
namespace ResourceQuota (16 pods and 32 Leases in the reference manifests).
Size `min_idle` for expected bursts; extra calls fall back to cold sessions.

Measured on Amazon EKS 1.37 (AL2023, containerd 2.3) with the reference session
image: a cold call took about 2.4 seconds and a warm call 1.1 to 1.9 seconds.
Most of the remaining warm latency is the kubelet refreshing the downward API
file (about one second) and status polling. Results vary with node load and the
kubelet sync period; measure in your cluster.

The Job execution backend does not support warm sessions, because a Job cannot
be reused or assigned after creation.
