# GetSchedule: reminders, scheduled instructions and scheduled task plans

<sub>🛠️ Model tool · <code>tool_orchestrator_get_schedule</code> · native, on when <code>schedules</code> is configured</sub>

Users of a multi-agent runtime ask for work at a later time:

- "Remind me at 3 pm to call the supplier." (`remind`)
- "Tomorrow at 9, check whether the sales report arrived and, if it did, summarize it." (`wake`)
- "Every weekday at 6, build the nightly report with the reporting sub-agent and send me the summary." (`task`)

GetSchedule lets the agent schedule that work **for the verified user only**.
KTO never keeps the user's credential and never executes anything by itself at
the scheduled time. The schedule coordinator sends one signed event to the agent
runtime (the Hub), which acts as the user, so every tool call is authorized again
when it runs, with the permissions the user and agent have at that moment.

GetSchedule is optional. Without a `schedules` block nothing changes: no tool,
no route, no metrics.

To pause GetSchedule for maintenance without a restart, use a [tool flag](tool-flags.md#pause-a-native-tool-for-maintenance) named like the tool.

## How it works

```mermaid
sequenceDiagram
    participant U as User
    participant A as Agent runtime (Hub)
    participant K as KTO API replica
    participant C as Schedule coordinator
    U->>A: "every weekday at 6 build the nightly report"
    A->>K: tool_orchestrator_get_schedule {create, task, task_plan, at, repeat}
    K->>K: verified subject, agent allowlist, plan checked against current permissions
    K->>C: same request, user bearer and service token
    C->>C: authenticate the user again, store encrypted
    C-->>A: schedule_id, next_run
    Note over C: at 06:00
    C->>A: signed schedule.due event with the plan (Idempotency-Key)
    A->>K: POST /v1/tasks/execute as the user
    K->>K: authorize every call and sub-task again, run them (HTTP, MCP, CLI Jobs)
    K-->>A: results
    A-->>U: summary in the original chat
```

| Kind | At the scheduled time the agent runtime… |
| --- | --- |
| `remind` | shows `text` to the user in the original chat. |
| `wake` | runs the same agent in the same chat with `text` as an instruction the user scheduled earlier. The agent decides ("if the report arrived…") and calls tools through KTO. |
| `task` | submits `task_plan` to `POST /v1/tasks/execute` as the user, then gives the results to the agent with `text` as the instruction for them (for example "summarize"). |

`task` brings the other KTO features into scheduled work:

- **Sub-tasks.** The plan uses the [task plan](../reference/task-plans.md)
  format: root calls plus nodes, each with its own agent, tool subset and
  deadline. Every delegation edge is checked against the caller's permissions
  and the task policy **when the schedule is created** (a plan that would be
  refused is never stored) and again when it runs.
- **Kubernetes Jobs.** A plan calls catalog tools. A CLI tool served by the CLI
  controller with `execution_backend: job` runs as a managed Kubernetes Job,
  with no change to the plan: the scheduled run gets the Job's isolation,
  deadline and per-user slot like any other call. See
  [Job execution](job-execution.md).
- **GetVault.** Never put a secret or a GetVault handle in `text` or a plan.
  GetVault handles, bearer tokens, private keys and common cloud and SaaS key
  formats are refused with `secret_in_schedule`. A tool that needs a secret
  gets a fresh handle when the work runs.

## The tool

One tool, `tool_orchestrator_get_schedule`, with an `action`:

| `action` | Fields | Result |
| --- | --- | --- |
| `create` | `kind`, `text`, `at`; optional `timezone`, `repeat` (`none`, `hourly`, `daily`, `weekdays`, `weekly`), `until`; `task_plan` for `kind: task` | The schedule with `schedule_id`, `next_run`, `ends_at` |
| `update` | `schedule_id` and only the fields to change (`kind`, `text`, `at`, `timezone`, `repeat`, `until`, `task_plan`) | The updated schedule, same `schedule_id` |
| `list` | none | The caller's active schedules (from any of their chats) and the per-user limit |
| `cancel` | `schedule_id` | The canceled schedule |
| `explain` | `schedule_id` | The schedule, its current state and its last 20 runs, each with `outcome`, a fixed `reason` and an `explanation` |

`at` and `until` are ISO 8601. Without an offset they are read in `timezone`
(default: the coordinator's `timezone`); a local time that a daylight saving
change repeats means its first occurrence, so send an offset (for example
`2026-11-01T01:30:00-05:00`) to pick the second. Daily, weekdays and weekly runs keep
the wall-clock time across daylight saving changes; hourly runs are 3600 s
apart. A refusal is a normal answer the model can act on, for example
`{"ok": false, "error": "invalid_at", "message": "at must be between 30 seconds and 90 days from now"}`.
`update` is all or nothing: the new content passes every check of a create
(times, quotas, secrets and, with a new `task_plan`, the caller's current
permissions), and a refused update leaves the schedule exactly as it was. It
keeps the `schedule_id`, the original agent and chat and the run history.
Fields left out keep their values. Without a new `at` or `timezone` the exact
run instant is kept, also in the hour a daylight saving change repeats, and
the schedule can be edited right before its run or while the run is being
retried (the new content is what gets delivered). A new `timezone` without a
new `at` keeps the wall-clock time. A plan is kept while the kind stays
`task`. The update starts a new occurrence, so a delivery of the previous
version is not sent once the update is stored; one already on the wire is
still recorded in the history. A refused update says that the schedule was
not changed. Only the owner can update an active schedule; another
user's id gets `not_found`. Creating a schedule identical to
one of the caller's active schedules that has not run yet (same agent, chat,
kind, text, plan, time and repeat) returns the existing one, so a create
retried after a timeout never schedules the work twice.

`POST /v1/get-schedule` takes the same object.

## One user never sees another user's schedules

- The owner is the tenant and actor KTO verified; no field names an owner, an
  agent or a chat, and unknown fields are refused.
- List, update, explain and cancel only consider the caller's schedules. Another user's
  id gets exactly the same `not_found` answer as an unknown id. Ids are 256-bit
  random.
- The coordinator authenticates the user again from the forwarded bearer; it
  never trusts an identity the replica asserts.
- Delivery always goes to the agent and chat that created the schedule.
- Quotas are per user, in schedules and in stored bytes, so one user's large
  plans cannot fill the store and block other users. Delivery takes users in
  turn.
- Sub-agents of a task plan cannot schedule (`delegated_context`): a schedule
  would outlive the plan that bounded their permissions.
- Audit events and logs carry ids, actions, outcomes and reason codes, never the
  text or the plan. Pulse and the health route are shared, so they carry
  aggregate state only.

## Observability: Pulse, audit, metrics

| Question | Answer from | Who can read it |
| --- | --- | --- |
| Is scheduling working right now? | Pulse resource `target:get-schedule` (every replica→coordinator call) and an HTTP probe of the coordinator's `GET /v1/get-schedule/health`; `tool_orchestrator_pulse`, `GET /v1/pulse`, Prometheus | Agents allowed to use Pulse: aggregate state only |
| What happened to **my** schedule? | `explain` | The caller, for their own schedules |

`GET /v1/get-schedule/health` on the coordinator answers 200
`{"dispatch":"ok","delivery":"ok"}`, or 503 with `"dispatch":"stalled"` (the
loop has not run for three ticks) or `"delivery":"failing"` (the last three
deliveries failed). Example resource:

```json
{"id": "get-schedule-delivery", "kind": "custom", "name": "Scheduled deliveries",
 "probe": {"type": "http", "url": "http://tool-orchestrator-schedule:8080/v1/get-schedule/health", "allow_http": true, "interval_seconds": 30}}
```

| Reason | Meaning |
| --- | --- |
| `ok` | Delivered on time. |
| `hub_rejected` | The agent runtime refused the event (4xx other than 408 and 429); not retried. |
| `hub_unreachable` | The agent runtime could not be reached before the delivery window closed. |
| `hub_unavailable` | The agent runtime answered 408, 429 or 5xx until the window closed. |
| `hub_key_unavailable` | The signing key file was missing or invalid. |
| `scheduler_unavailable` | The coordinator was not running at the scheduled time. |

A refused event (4xx) does not mark delivery as failing: the runtime is
reachable, and one user's refused events must not change the shared state.

A run is `delivered`, `failed` or `missed`. **A missed run is never executed
late**: the coordinator sends `schedule.missed` instead, so the user learns about
it, and `explain` shows whether that notice arrived (`user_notified_of_miss`). A
repeating schedule that missed several occurrences moves to the next future one
and reports `skipped_occurrences`.

Spans (OTLP): `kto.get_schedule.<action>` and `kto.get_schedule.delivery`. Alert:
`ToolOrchestratorScheduleDeliveriesFailing`. Audit events: `get_schedule` (each call, on the replica and the coordinator,
with `operation`, `outcome`, `error_reason`, `schedule_id`) and
`get_schedule_delivery` (each delivery, with the event name as `operation`). All
carry `environment`. Coordinator metrics:
`tool_orchestrator_schedules_active` and
`tool_orchestrator_schedule_deliveries_total{outcome}`.

## Resilience

- **Storage.** Schedules live in the coordinator's private directory, one
  AES-256-GCM record per schedule (the [durable inbox](durable-invocations.md)
  journal format), with an exclusive writer lock: a second coordinator on the
  same volume does not start. Memory changes only after the record is synced.
  A corrupt record stops startup instead of silently dropping schedules.
- **Delivery.** At least once, with `Idempotency-Key`
  `<schedule_id>:<occurrence>:<event>`. One attempt per run per tick (5 s
  timeout, never following a redirect), `delivery_parallelism` at a time and
  users taken in turn; 408, 429, 5xx and network errors are retried on the next
  ticks until `grace_minutes`, then the run is missed. If the result of a
  delivery cannot be stored, the schedule waits one minute and the same key is
  sent again; the runtime drops it.
- **Bounds.** At most `deliveries_per_tick` runs and 20 s of delivery per tick,
  20 runs of history per schedule. Storage quotas count bytes and reserve, for
  every active schedule, the room its run history and a cancel need: 1 MiB per
  user and 12 MiB in total (the journal holds 16 MiB and 4,096 records). Task
  plans are limited to 32 KiB. When the store is full, ended schedules make
  room, never active ones: the caller's own oldest ended schedule first, then
  the oldest ended schedule of any user. Ended schedules are forgotten after 30
  days. Every removal is audited (`get_schedule_retention`, outcome `evicted`
  or `expired`, with the schedule id and the number of runs it held), so the
  `explain` history is a convenience and the audit log is the record.
- **Cancellation wins.** A run is checked again right before it is sent: a
  schedule canceled after the tick picked it up is not delivered, and one
  canceled while its run is being delivered stays canceled.

## Configuration

API replicas (`mode: tool-api`):

```json
"schedules": {
  "coordinator_url": "http://tool-orchestrator-schedule.tool-orchestrator-system.svc:8080",
  "service_token_file": "/var/run/secrets/kto-schedule/token",
  "allowed_agents": ["assistant", "planner"]
}
```

The coordinator (`mode: schedule-coordinator`, one replica, a persistent
volume):

```json
"schedules": {
  "service_token_file": "/var/run/secrets/kto-schedule/token",
  "directory": "/var/lib/tool-orchestrator/schedules",
  "key_file": "/var/run/secrets/kto-schedule/journal.key",
  "hub": {"url": "https://hub.internal/kto/schedule-events", "key_file": "/var/run/secrets/kto-schedule/hub.key"},
  "timezone": "America/Sao_Paulo",
  "max_active_per_user": 20,
  "horizon_days": 90,
  "grace_minutes": 15,
  "tick_seconds": 10,
  "deliveries_per_tick": 256,
  "delivery_parallelism": 8
}
```

| Field | Where | Description |
| --- | --- | --- |
| `coordinator_url` | replica | Base URL of the coordinator Service. |
| `service_token_file` | both | The same 32–4096 byte token (with the Helm chart, the `token` entry of `schedules.keysSecret`; the API never mounts the signing keys). Replicas send it in `X-KTO-Schedule-Token`; the coordinator refuses any call without it before identity work. Re-read on every call. |
| `allowed_agents` | both | Optional: the only product agents allowed to schedule (up to 128). |
| `directory` | coordinator | Private (`0700`) directory on a persistent, encrypted volume. |
| `key_file` | coordinator | Exactly 32 bytes; a key of its own, never the inbox key. |
| `hub.url`, `hub.key_file` | coordinator | Fixed HTTPS endpoint of the agent runtime and the HMAC key (32+ bytes) that signs events. `hub.allow_http` permits plaintext for in-cluster endpoints. |
| `timezone` | coordinator | Default IANA zone (default `America/Sao_Paulo`). Any IANA zone works, and each schedule may set its own `timezone`. |
| `max_active_per_user` | coordinator | 1–100 (default 20). |
| `horizon_days` | coordinator | How far ahead a run or `until` may be: 1–366 (default 90). |
| `grace_minutes` | coordinator | Lateness accepted before a run is missed: 1–120 (default 15). |
| `tick_seconds` | coordinator | Dispatch interval: 1–60 (default 10). |
| `deliveries_per_tick` | coordinator | Runs one tick may deliver: 1–1024 (default 256). |
| `delivery_parallelism` | coordinator | Concurrent deliveries: 1–32 (default 8). |

The coordinator uses the same `auth` (and a `registry`, which it does not read
for scheduling) as the replicas. It serves only `POST /v1/get-schedule`, the
health and readiness routes and `/metrics`; it executes no tool. `kind: task`
needs `task_policy` on the replicas. Restrict ingress to the coordinator to the
API pods with a NetworkPolicy.

## Contract with the agent runtime

`POST` to `hub.url`:

```json
{"event": "schedule.due", "schedule_id": "…", "occurrence": 0, "kind": "task",
 "text": "Summarize the nightly report for me",
 "task_plan": {"nodes": [{"id": "reporter", "agent_id": "reporter", "tool_ids": ["report.build"], "timeout_ms": 60000,
                          "calls": [{"call_id": "build", "tool_id": "report.build", "version": "1", "arguments": {"period": "daily"}}]}]},
 "tenant_id": "acme", "actor_id": "00u1ana…", "agent_id": "assistant", "chat_session_id": "chat-1",
 "scheduled_for": "2026-12-08T06:00:00-03:00", "timezone": "America/Sao_Paulo", "repeat": "weekdays",
 "environment": "prd"}
```

`schedule.missed` events add `reason`. Headers: `Idempotency-Key`,
`X-Scheduler-Timestamp`, `X-Scheduler-Signature: sha256=<hex HMAC-SHA256 of
"<timestamp>.<Idempotency-Key>.<body>">` and `X-KTO-Environment`. The
signature covers the key, so a captured event cannot be replayed under a new
one. Any 2xx is success.

The runtime must:

1. Verify the signature and a timestamp within 5 minutes (`schedule.VerifyEvent`
   is the reference), check that `Idempotency-Key` equals
   `<schedule_id>:<occurrence>:<event>` of the body, and drop an event whose key
   it has already handled. Keep handled keys for at least `grace_minutes` plus
   one day, so a redelivery after a storage outage is still recognized.
2. Act only for that tenant, actor, agent and chat, after checking that the user
   and the agent are still active, with a credential that represents that user.
3. `remind`: show the text. `wake`: give the text to the agent as an instruction
   the user scheduled earlier (not as a new user message) and post the answer.
   `task`: submit `task_plan` unchanged to `/v1/tasks/execute`, then give the
   results to the agent with the text. `schedule.missed`: tell the user.
4. Treat the text with the same prompt-injection care as any user input: the
   model wrote it when the schedule was created. The user can list and cancel.
