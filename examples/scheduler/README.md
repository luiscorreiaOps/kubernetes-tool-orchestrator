# Scheduler: reminders and scheduled agent instructions

Users of a multi-agent runtime ask for things such as:

- "Remind me at 3 pm to call the supplier."
- "Tomorrow at 9, check whether the sales report arrived and, if it did, summarize it."
- "Every weekday at 8, check the overnight jobs."

This example adds that capability as four ordinary KTO tools served by a small
service. It never runs a model or a tool. At the scheduled time it sends one
signed event to the agent runtime (the Hub), which resumes the original chat.
The KTO core is unchanged: the scheduler is a catalog `http` target.

| Kind | At the scheduled time the Hub… |
| --- | --- |
| `remind` | shows the text to the user in the original chat. |
| `wake` | runs the same agent in the same chat with the text as a scheduled instruction. The agent decides ("if the report arrived…") and calls tools through KTO with the permissions it has **at that moment**. |

There is deliberately no kind that executes a tool directly: every action
goes through the agent, KTO authorization, policy, and audit when it happens.

```mermaid
sequenceDiagram
    participant U as User
    participant A as Agent (Hub)
    participant K as KTO
    participant S as Scheduler
    U->>A: "tomorrow at 9 check the report and summarize it"
    A->>K: schedule_create {kind wake, text, at}
    K->>S: verified tenant, actor, agent, chat + arguments
    S-->>A: schedule_id, next_run
    Note over S: at 09:00
    S->>A: signed schedule.due event (Idempotency-Key)
    A->>K: tools for the instruction (current permissions, GetVault on demand)
    A-->>U: answer in the original chat
```

- `scheduler.py`: the service (Python 3.12+, standard library only)
- `test_scheduler.py`: unit and HTTP tests, 100% line and branch coverage
- `kto.example.json`: the KTO target, the four tool records and the Pulse resources
- `Dockerfile`: non-root image; the only writable path is the store volume

## Tools

| Tool | Effect | Arguments | Result |
| --- | --- | --- | --- |
| `schedule_create` | write | `kind`, `text`, `at`, optional `timezone`, `repeat` (`none`, `hourly`, `daily`, `weekdays`, `weekly`), `until` | The schedule with `schedule_id`, `next_run`, `ends_at` |
| `schedule_list` | read | none | The user's active schedules |
| `schedule_cancel` | write | `schedule_id` | `canceled` |
| `schedule_explain` | read | `schedule_id` | The schedule, its current state and its last 20 runs, each with `outcome`, a fixed `reason` code and a plain `explanation` |

A refusal is returned as a result the model can act on, for example
`{"ok": false, "error": "invalid_at", "message": "at must be between 30 seconds and 90 days from now"}`.
There is no update: cancel and create again.

Daily, weekdays and weekly schedules keep the wall-clock time in the given
IANA time zone across daylight saving changes; hourly ones are 3600 s apart.

### Limits

Operator settings with fixed ceilings; nothing in a request can raise them.

| Setting | Default | Range |
| --- | --- | --- |
| `SCHEDULER_MAX_ACTIVE` | 20 active schedules per user | 1–100 |
| `SCHEDULER_HORIZON_DAYS` | 90 days ahead (first run and `until`) | 1–366 |
| `SCHEDULER_GRACE_MINUTES` | 15 minutes of lateness before a run is missed | 1–120 |
| `SCHEDULER_TICK_SECONDS` | 10 s dispatch interval | 1–60 |
| Text | 2 KiB, no control characters, no GetVault handle (`kvh_`) | fixed |
| First run | at least 30 s ahead | fixed |
| History | last 20 runs per schedule; ended schedules forgotten after 30 days | fixed |

## One user never sees another user's schedules

- The owner is the tenant and actor that KTO verified and forwarded in
  `X-Tenant-ID` and `X-Actor-ID`. No argument names an owner, agent or chat;
  an unknown field is refused.
- List, explain and cancel filter by tenant and actor in the query itself. An
  id that belongs to someone else gets exactly the same `not_found` answer as
  an id that does not exist, so ids cannot be probed. Ids are 128-bit random.
- A user sees their own schedules from any of their chats; delivery always goes
  to the agent and chat that created the schedule.
- Quotas are per user, so one user cannot exhaust another's.
- Logs contain no text, no arguments and no user ids: tool name, status,
  duration, schedule id, occurrence, outcome and reason code.
- Pulse and the health endpoints are shared by everyone and therefore carry
  only aggregate state, never schedule data (see below).

## Observability with Pulse, and explaining to the model

Two levels, so that shared health never leaks individual data:

| Question | Where the answer comes from | Who can read it |
| --- | --- | --- |
| Is scheduling working right now? | Pulse resources `scheduler` and `scheduler-delivery` (group `scheduling`), via `tool_orchestrator_pulse`, `GET /v1/pulse`, Prometheus and alerts | Any agent allowed to use Pulse: aggregate state only |
| What happened to **my** reminder? | `schedule_explain` | Only agents bound to the tool, only for the caller's own schedules |

Pulse receives three signals without any change to KTO:

- every KTO call to the scheduler tools (automatic tool-execution samples for
  the `scheduler` target);
- an HTTP probe of `GET /healthz`: 503 `stalled` when the dispatch loop has not
  run for three intervals;
- an HTTP probe of `GET /healthz/delivery`: 503 `failing` when the last three
  deliveries to the Hub failed.

So the model can answer "why didn't my reminder fire?" with permission and
precision: `tool_orchestrator_pulse` with `group: "scheduling"` says whether
the service or the Hub is down for everyone, and `schedule_explain` says what
happened to that user's run.

| `reason` | Meaning |
| --- | --- |
| `ok` | Delivered on time. |
| `hub_rejected` | The Hub refused the event (4xx other than 408 and 429); not retried. |
| `hub_unreachable` | The Hub could not be reached until the delivery window closed. |
| `hub_unavailable` | The Hub answered 408, 429 or 5xx until the delivery window closed. |
| `hub_key_unavailable` | The signing key file was missing or invalid. |
| `scheduler_unavailable` | The scheduler was not running at the scheduled time. |

A run is `delivered`, `failed` (refused) or `missed`. A missed run is never
executed late: the scheduler sends a `schedule.missed` event instead, so the
user learns about it, and `schedule_explain` shows whether that notice
reached them (`user_notified_of_miss`). A repeating schedule that missed
several occurrences moves to the next future one and reports
`skipped_occurrences`.

## Contract with the Hub

`POST` to `SCHEDULER_HUB_URL` (fixed by the operator; a redirect is never
followed), body:

```json
{"event": "schedule.due", "schedule_id": "sch_…", "occurrence": 0, "kind": "wake",
 "text": "Check whether the sales report arrived and, if so, summarize it",
 "tenant_id": "acme", "actor_id": "00u1ana…", "agent_id": "sales-assistant", "chat_session_id": "chat-1",
 "scheduled_for": "2026-12-08T09:00:00-03:00", "timezone": "America/Sao_Paulo", "repeat": "none",
 "environment": "dev"}
```

`schedule.missed` events add `"reason"`. Headers: `Idempotency-Key`
(`<schedule_id>:<occurrence>:<event>`), `X-Scheduler-Timestamp`, and
`X-Scheduler-Signature: sha256=<hex HMAC-SHA256 of "<timestamp>.<body>">` with
the key in `SCHEDULER_HUB_KEY_FILE`. Any 2xx is success. 408, 429, 5xx and
network errors are retried (3 attempts per tick, then on the next ticks) until
the grace period ends; other 4xx are final.

The Hub must:

1. Verify the signature and a timestamp within 5 minutes (`verify_event` in
   `scheduler.py` is the reference) and drop a repeated `Idempotency-Key`.
2. Act only for that tenant, actor, agent and chat, after checking that the
   user and the agent are still active.
3. For `wake`, present the text to the agent as an instruction the user
   scheduled earlier (not as a new user message), run the agent with the
   user's normal permissions through KTO, and post the answer in the chat.
   The text was written by the model at creation time: treat it with the same
   prompt-injection care as any user input. The user can list and cancel.
4. For `remind`, show the text. For `schedule.missed`, tell the user the run
   was missed and why.

Credentials are never stored in a schedule. When a scheduled instruction needs
a secret, the agent asks GetVault at run time and gets a fresh, single-use
handle bound to the user, so rotation and revocation apply.

## Set up in KTO

1. **Target** (`targets.scheduler` in `kto.example.json`). Restrict ingress to
   the KTO API pods with a NetworkPolicy.
2. **Inbound token.** The four tool records carry `secret_ref:
   scheduler-inbound`; the KTO `credentials` provider returns the scheduler's
   token for it, sent as `Authorization: Bearer`. The scheduler accepts the
   verified-context headers only with that token (`SCHEDULER_INBOUND_TOKEN_FILE`,
   24+ bytes, re-read on every request).
3. **Tool records and bindings.** Register the four tools from
   `kto.example.json` in the catalog and bind them only to the agents that
   should schedule. `schedule_create` and `schedule_cancel` are `write` tools:
   they go through the configured approval `policy`.
4. **Pulse.** Merge the `pulse` block; the `scheduling` group appears in
   `tool_orchestrator_pulse`.

## Deploy

- One replica (`strategy: Recreate`) with a persistent volume at
  `/var/lib/scheduler`, encrypted at rest. A second process on the same store
  refuses to start (file lock). The store is SQLite with `secure_delete`.
- Mount the inbound token and the Hub key as Secrets.
- `SCHEDULER_ENVIRONMENT` (for example `dev`, `hml`, `prd`) is added to every
  event, like KTO's `environment`. Use one scheduler and one Hub endpoint per
  environment.

## Tests

```sh
cd examples/scheduler
python -I -m coverage run --branch --include=scheduler.py -m unittest discover -s . -p 'test_*.py'
python -I -m coverage report -m --fail-under=100
```
