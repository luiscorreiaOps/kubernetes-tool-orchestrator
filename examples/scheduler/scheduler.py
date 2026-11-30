#!/usr/bin/env python3
"""Reminders and scheduled agent wake-ups for a KTO-served multi-agent runtime.

The service is an ordinary KTO `http` tool target. KTO authenticates the user
and the agent, checks the binding, and forwards the verified context in
`X-Tenant-ID`, `X-Actor-ID`, `X-Agent-ID` and `X-Chat-Session-ID`. Every
schedule belongs to the tenant and actor of that context; the model can never
name another owner, agent or chat.

It never runs a model or a tool. At the scheduled time it posts one signed
event to the agent runtime (the Hub), which resumes the original chat:

    remind  the Hub shows the text to the user in that chat
    wake    the Hub runs the agent in that chat with the text as a scheduled
            instruction; the agent calls tools through KTO with the
            permissions it has at that moment (GetVault handles included)

Tools (KTO `remote_name`): schedule_create, schedule_list, schedule_cancel,
schedule_explain. Health for Pulse probes: GET /healthz (dispatch loop) and
GET /healthz/delivery (deliveries to the Hub). Health answers never carry user
data.

Python 3.12+ standard library only (zoneinfo needs the system time zone
database or the `tzdata` package). Configuration (environment):

    SCHEDULER_INBOUND_TOKEN_FILE  token KTO sends as `Authorization: Bearer`
                                  (resolved through KTO `credentials`)
    SCHEDULER_HUB_URL             fixed Hub endpoint that receives the events
    SCHEDULER_HUB_KEY_FILE        HMAC-SHA256 key (32+ bytes) that signs them
    SCHEDULER_DB                  SQLite file (default /var/lib/scheduler/schedules.db)
    SCHEDULER_LISTEN              host:port (default 0.0.0.0:8080)
    SCHEDULER_TIMEZONE            default time zone (default UTC)
    SCHEDULER_ENVIRONMENT         optional environment name sent to the Hub
    SCHEDULER_MAX_ACTIVE          active schedules per user (default 20, 1..100)
    SCHEDULER_HORIZON_DAYS        how far ahead (default 90, 1..366)
    SCHEDULER_GRACE_MINUTES       lateness accepted before a run is missed
                                  (default 15, 1..120)
    SCHEDULER_TICK_SECONDS        dispatch interval (default 10, 1..60)
    SCHEDULER_ALLOW_HTTP_HUB      "true" allows a plaintext Hub URL (tests)

Logs are one JSON line per request or delivery, without schedule text,
arguments or tokens.
"""

from __future__ import annotations

import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import signal
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

KINDS = ("remind", "wake")
REPEATS = ("none", "hourly", "daily", "weekdays", "weekly")
MAX_BODY_BYTES = 64 * 1024
MAX_TEXT_BYTES = 2048
MAX_ID_BYTES = 128
MAX_SECRET_FILE_BYTES = 4096
MAX_RUNS_KEPT = 20
MAX_DUE_PER_TICK = 32
MAX_INFLIGHT = 32
RETENTION_SECONDS = 30 * 86400
MIN_LEAD_SECONDS = 30
DELIVERY_ATTEMPTS = 3
DELIVERY_TIMEOUT_SECONDS = 5
UNHEALTHY_AFTER_FAILURES = 3
GETVAULT_HANDLE_PREFIX = "kvh_"
SCHEDULE_ID = re.compile(r"^sch_[0-9a-f]{32}$")
ZONE_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_+-]*(/[A-Za-z0-9_+-]+){0,2}$")
ENVIRONMENT_NAME = re.compile(r"^[a-z][a-z0-9-]{0,31}$")
SUBJECT_HEADERS = (
    ("tenant_id", "X-Tenant-ID"),
    ("actor_id", "X-Actor-ID"),
    ("agent_id", "X-Agent-ID"),
    ("chat_session_id", "X-Chat-Session-ID"),
)
ACTIVE = "active"
TOOL_NAMES = ("schedule_create", "schedule_list", "schedule_cancel", "schedule_explain")

# What the model may tell the user about a run. Reasons are fixed codes.
EXPLANATIONS = {
    "ok": "Delivered to the agent runtime on time.",
    "hub_rejected": "The agent runtime refused the event; ask the platform team to check the scheduler integration.",
    "hub_unreachable": "The agent runtime could not be reached in time, so this run was missed.",
    "hub_unavailable": "The agent runtime answered as unavailable until the delivery window closed, so this run was missed.",
    "hub_key_unavailable": "The scheduler could not sign the event (configuration problem), so this run was missed.",
    "scheduler_unavailable": "The scheduler was not running at the scheduled time, so this run was missed.",
}


class ToolError(Exception):
    """A refusal the model sees as `{"ok": false, "error": code, "message": ...}`."""

    def __init__(self, code: str, message: str):
        super().__init__(code)
        self.code = code
        self.message = message


class Denied(Exception):
    """A protocol refusal: only the status and code leave the process."""

    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status = status
        self.code = code


def log(**fields) -> None:
    print(json.dumps(fields, sort_keys=True), file=sys.stderr, flush=True)


def bounded_int(environ, name: str, default: int, low: int, high: int) -> int:
    raw = environ.get(name, "")
    if raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer") from None
    if not low <= value <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return value


def read_secret(path: str, minimum: int) -> bytes:
    """Read a mounted secret on every use, so a rotated Secret applies at once."""
    with open(path, "rb") as f:
        data = f.read(MAX_SECRET_FILE_BYTES + 1)
    data = data.strip()
    if len(data) > MAX_SECRET_FILE_BYTES or len(data) < minimum:
        raise ValueError("secret file has an invalid size")
    return data


def zone_of(name: str) -> ZoneInfo:
    if not isinstance(name, str) or len(name) > 64 or not ZONE_NAME.match(name) or ".." in name:
        raise ToolError("invalid_timezone", "timezone must be an IANA name such as America/Sao_Paulo")
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        raise ToolError("invalid_timezone", "unknown timezone") from None


@dataclass(frozen=True)
class Settings:
    token_file: str
    hub_url: str
    hub_key_file: str
    db: str
    host: str
    port: int
    timezone: str
    environment: str
    max_active: int
    horizon_days: int
    grace_minutes: int
    tick_seconds: int

    @classmethod
    def from_env(cls, environ) -> Settings:
        token_file = environ.get("SCHEDULER_INBOUND_TOKEN_FILE", "")
        hub_key_file = environ.get("SCHEDULER_HUB_KEY_FILE", "")
        hub_url = environ.get("SCHEDULER_HUB_URL", "")
        if not token_file or not hub_key_file or not hub_url:
            raise ValueError("SCHEDULER_INBOUND_TOKEN_FILE, SCHEDULER_HUB_KEY_FILE and SCHEDULER_HUB_URL are required")
        allow_http = environ.get("SCHEDULER_ALLOW_HTTP_HUB", "") == "true"
        url = urllib.parse.urlsplit(hub_url)
        if url.scheme not in ({"https", "http"} if allow_http else {"https"}) or not url.hostname or url.username or url.fragment:
            raise ValueError("SCHEDULER_HUB_URL must be an https URL without user info or fragment")
        environment = environ.get("SCHEDULER_ENVIRONMENT", "")
        if environment and not ENVIRONMENT_NAME.match(environment):
            raise ValueError("SCHEDULER_ENVIRONMENT must match ^[a-z][a-z0-9-]{0,31}$")
        timezone_name = environ.get("SCHEDULER_TIMEZONE", "UTC")
        try:
            zone_of(timezone_name)
        except ToolError:
            raise ValueError("SCHEDULER_TIMEZONE must be a known IANA time zone") from None
        host, _, port = environ.get("SCHEDULER_LISTEN", "0.0.0.0:8080").rpartition(":")
        return cls(
            token_file=token_file,
            hub_url=hub_url,
            hub_key_file=hub_key_file,
            db=environ.get("SCHEDULER_DB", "/var/lib/scheduler/schedules.db"),
            host=host,
            port=bounded_int({"port": port}, "port", 8080, 0, 65535),
            timezone=timezone_name,
            environment=environment,
            max_active=bounded_int(environ, "SCHEDULER_MAX_ACTIVE", 20, 1, 100),
            horizon_days=bounded_int(environ, "SCHEDULER_HORIZON_DAYS", 90, 1, 366),
            grace_minutes=bounded_int(environ, "SCHEDULER_GRACE_MINUTES", 15, 1, 120),
            tick_seconds=bounded_int(environ, "SCHEDULER_TICK_SECONDS", 10, 1, 60),
        )


# --------------------------------------------------------------------------
# Time: one-off runs and wall-clock recurrences in the user's time zone.
# --------------------------------------------------------------------------


def parse_time(value, zone: ZoneInfo, field: str) -> datetime:
    if not isinstance(value, str) or not 0 < len(value) <= 40:
        raise ToolError(f"invalid_{field}", f"{field} must be an ISO 8601 date and time")
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        raise ToolError(f"invalid_{field}", f"{field} must be an ISO 8601 date and time") from None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=zone)
    return moment.astimezone(zone)


def advance(moment: datetime, repeat: str) -> datetime:
    """The occurrence after `moment`. Daily and weekly runs keep the wall-clock
    time across daylight saving changes; hourly runs are 3600 s apart."""
    zone = moment.tzinfo
    if repeat == "hourly":
        return (moment.astimezone(UTC) + timedelta(hours=1)).astimezone(zone)
    wall = moment.replace(tzinfo=None) + timedelta(days=7 if repeat == "weekly" else 1)
    while repeat == "weekdays" and wall.weekday() >= 5:
        wall += timedelta(days=1)
    return wall.replace(tzinfo=zone)


def next_after(moment: datetime, repeat: str, now: float, until: float) -> tuple[datetime | None, int]:
    """The first occurrence after `now` and the number of occurrences skipped."""
    skipped = 0
    if repeat == "none":
        return None, 0
    while True:
        moment = advance(moment, repeat)
        if moment.timestamp() > until:
            return None, skipped
        if moment.timestamp() > now:
            return moment, skipped
        skipped += 1


def iso(epoch: float, zone: str) -> str:
    return datetime.fromtimestamp(epoch, ZoneInfo(zone)).isoformat(timespec="seconds")


# --------------------------------------------------------------------------
# Store: one SQLite file, one writer process (see main()).
# --------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS schedules (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL, actor_id TEXT NOT NULL, agent_id TEXT NOT NULL, chat_session_id TEXT NOT NULL,
  kind TEXT NOT NULL, text TEXT NOT NULL, timezone TEXT NOT NULL, repeat TEXT NOT NULL,
  next_local TEXT NOT NULL, next_epoch REAL NOT NULL, until_epoch REAL NOT NULL,
  occurrence INTEGER NOT NULL, attempts INTEGER NOT NULL, last_reason TEXT NOT NULL,
  status TEXT NOT NULL, created_epoch REAL NOT NULL, ended_epoch REAL
);
CREATE INDEX IF NOT EXISTS schedules_due ON schedules(status, next_epoch);
CREATE INDEX IF NOT EXISTS schedules_owner ON schedules(tenant_id, actor_id, status);
CREATE TABLE IF NOT EXISTS runs (
  schedule_id TEXT NOT NULL, occurrence INTEGER NOT NULL, scheduled_epoch REAL NOT NULL,
  outcome TEXT NOT NULL, reason TEXT NOT NULL, attempts INTEGER NOT NULL, skipped INTEGER NOT NULL,
  notified INTEGER NOT NULL, finished_epoch REAL NOT NULL,
  PRIMARY KEY (schedule_id, occurrence)
);
"""


class Store:
    def __init__(self, path: str):
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        with self.lock:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA secure_delete=ON")
            self.db.executescript(SCHEMA)

    def close(self) -> None:
        self.db.close()

    def create(self, owner: dict, values: dict, max_active: int) -> str:
        schedule_id = "sch_" + secrets.token_hex(16)
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                (active,) = self.db.execute(
                    "SELECT COUNT(*) FROM schedules WHERE tenant_id=? AND actor_id=? AND status=?",
                    (owner["tenant_id"], owner["actor_id"], ACTIVE),
                ).fetchone()
                if active >= max_active:
                    raise ToolError("limit_reached", f"at most {max_active} active schedules per user; cancel one first")
                self.db.execute(
                    "INSERT INTO schedules VALUES (?,?,?,?,?,?,?,?,?,?,?,?,0,0,'',?,?,NULL)",
                    (
                        schedule_id, owner["tenant_id"], owner["actor_id"], owner["agent_id"], owner["chat_session_id"],
                        values["kind"], values["text"], values["timezone"], values["repeat"],
                        values["next_local"], values["next_epoch"], values["until_epoch"], ACTIVE, values["created_epoch"],
                    ),
                )
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
        return schedule_id

    def owned(self, owner: dict, schedule_id: str) -> sqlite3.Row | None:
        """A schedule of this tenant and actor; another user's id is not found."""
        with self.lock:
            return self.db.execute(
                "SELECT * FROM schedules WHERE id=? AND tenant_id=? AND actor_id=?",
                (schedule_id, owner["tenant_id"], owner["actor_id"]),
            ).fetchone()

    def active(self, owner: dict) -> list[sqlite3.Row]:
        with self.lock:
            return self.db.execute(
                "SELECT * FROM schedules WHERE tenant_id=? AND actor_id=? AND status=? ORDER BY next_epoch",
                (owner["tenant_id"], owner["actor_id"], ACTIVE),
            ).fetchall()

    def cancel(self, owner: dict, schedule_id: str, now: float) -> bool:
        with self.lock:
            changed = self.db.execute(
                "UPDATE schedules SET status='canceled', ended_epoch=? WHERE id=? AND tenant_id=? AND actor_id=? AND status=?",
                (now, schedule_id, owner["tenant_id"], owner["actor_id"], ACTIVE),
            ).rowcount
        return changed == 1

    def runs(self, schedule_id: str) -> list[sqlite3.Row]:
        with self.lock:
            return self.db.execute(
                "SELECT * FROM runs WHERE schedule_id=? ORDER BY occurrence DESC", (schedule_id,)
            ).fetchall()

    def due(self, now: float) -> list[sqlite3.Row]:
        with self.lock:
            return self.db.execute(
                "SELECT * FROM schedules WHERE status=? AND next_epoch<=? ORDER BY next_epoch LIMIT ?",
                (ACTIVE, now, MAX_DUE_PER_TICK),
            ).fetchall()

    def retrying(self, schedule_id: str, occurrence: int, attempts: int, reason: str) -> None:
        with self.lock:
            self.db.execute(
                "UPDATE schedules SET attempts=?, last_reason=? WHERE id=? AND occurrence=? AND status=?",
                (attempts, reason, schedule_id, occurrence, ACTIVE),
            )

    def finish(self, row: sqlite3.Row, run: dict, following: datetime | None, now: float) -> None:
        """Record the run and move the schedule to its next occurrence or end it.
        A schedule canceled meanwhile stays canceled."""
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self.db.execute(
                    "INSERT OR REPLACE INTO runs VALUES (?,?,?,?,?,?,?,?,?)",
                    (row["id"], row["occurrence"], row["next_epoch"], run["outcome"], run["reason"],
                     run["attempts"], run["skipped"], int(run["notified"]), now),
                )
                self.db.execute(
                    "DELETE FROM runs WHERE schedule_id=? AND occurrence<=?",
                    (row["id"], row["occurrence"] - MAX_RUNS_KEPT),
                )
                if following is None:
                    self.db.execute(
                        "UPDATE schedules SET status='done', ended_epoch=?, attempts=0, last_reason='' WHERE id=? AND status=?",
                        (now, row["id"], ACTIVE),
                    )
                else:
                    self.db.execute(
                        "UPDATE schedules SET next_local=?, next_epoch=?, occurrence=occurrence+1, attempts=0, last_reason='' "
                        "WHERE id=? AND status=?",
                        (following.replace(tzinfo=None).isoformat(timespec="seconds"), following.timestamp(), row["id"], ACTIVE),
                    )
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def purge(self, now: float) -> None:
        """Forget ended schedules and their runs after the retention period."""
        with self.lock:
            old = now - RETENTION_SECONDS
            self.db.execute(
                "DELETE FROM runs WHERE schedule_id IN (SELECT id FROM schedules WHERE status!=? AND ended_epoch<?)",
                (ACTIVE, old),
            )
            self.db.execute("DELETE FROM schedules WHERE status!=? AND ended_epoch<?", (ACTIVE, old))


# --------------------------------------------------------------------------
# Tools. The owner always comes from KTO's verified headers.
# --------------------------------------------------------------------------


def check_arguments(arguments, allowed: set[str], required: set[str]) -> dict:
    if not isinstance(arguments, dict):
        raise ToolError("invalid_arguments", "arguments must be an object")
    unknown = set(arguments) - allowed
    missing = required - set(arguments)
    if unknown or missing:
        raise ToolError("invalid_arguments", f"allowed fields: {', '.join(sorted(allowed)) or 'none'}")
    return arguments


def check_text(value) -> str:
    if not isinstance(value, str) or not value.strip() or len(value.encode()) > MAX_TEXT_BYTES:
        raise ToolError("invalid_text", f"text must have 1 to {MAX_TEXT_BYTES} bytes")
    if any(ord(c) < 32 and c not in "\n\t" for c in value) or "\x7f" in value:
        raise ToolError("invalid_text", "text must not contain control characters")
    if GETVAULT_HANDLE_PREFIX in value:
        raise ToolError("secret_in_text", "do not schedule secrets or GetVault handles; the agent requests them when it runs")
    return value


def check_schedule_id(arguments) -> str:
    value = check_arguments(arguments, {"schedule_id"}, {"schedule_id"})["schedule_id"]
    if not isinstance(value, str) or not SCHEDULE_ID.match(value):
        raise ToolError("not_found", "no such schedule")
    return value


class Tools:
    def __init__(self, store: Store, settings: Settings, clock=time.time):
        self.store = store
        self.settings = settings
        self.clock = clock

    def call(self, name: str, owner: dict, arguments) -> dict:
        handler = {
            "schedule_create": self.create,
            "schedule_list": self.list,
            "schedule_cancel": self.cancel,
            "schedule_explain": self.explain,
        }.get(name)
        if handler is None:
            raise Denied(404, "unknown_tool")
        return handler(owner, arguments)

    def create(self, owner: dict, arguments) -> dict:
        args = check_arguments(arguments, {"kind", "text", "at", "timezone", "repeat", "until"}, {"kind", "text", "at"})
        if args["kind"] not in KINDS:
            raise ToolError("invalid_kind", "kind must be remind (message to the user) or wake (instruction to the agent)")
        text = check_text(args["text"])
        zone_name = args.get("timezone", self.settings.timezone)
        zone = zone_of(zone_name)
        repeat = args.get("repeat", "none")
        if repeat not in REPEATS:
            raise ToolError("invalid_repeat", "repeat must be one of " + ", ".join(REPEATS))
        now = self.clock()
        horizon = now + self.settings.horizon_days * 86400
        first = parse_time(args["at"], zone, "at")
        if not now + MIN_LEAD_SECONDS <= first.timestamp() <= horizon:
            raise ToolError("invalid_at", f"at must be between {MIN_LEAD_SECONDS} seconds and {self.settings.horizon_days} days from now")
        if repeat == "weekdays" and first.weekday() >= 5:
            raise ToolError("invalid_at", "a weekdays schedule must start on a weekday")
        if repeat == "none":
            if "until" in args:
                raise ToolError("invalid_until", "until applies only to repeating schedules")
            until = first.timestamp()
        else:
            until = parse_time(args["until"], zone, "until").timestamp() if "until" in args else horizon
            if not first.timestamp() < until <= horizon:
                raise ToolError("invalid_until", f"until must be after at and within {self.settings.horizon_days} days")
        schedule_id = self.store.create(owner, {
            "kind": args["kind"], "text": text, "timezone": zone_name, "repeat": repeat,
            "next_local": first.replace(tzinfo=None).isoformat(timespec="seconds"), "next_epoch": first.timestamp(),
            "until_epoch": until, "created_epoch": now,
        }, self.settings.max_active)
        return {"ok": True, "schedule": self.summary(self.store.owned(owner, schedule_id))}

    def list(self, owner: dict, arguments) -> dict:
        check_arguments(arguments, set(), set())
        rows = self.store.active(owner)
        return {"ok": True, "schedules": [self.summary(r) for r in rows], "limit": self.settings.max_active}

    def cancel(self, owner: dict, arguments) -> dict:
        schedule_id = check_schedule_id(arguments)
        if not self.store.cancel(owner, schedule_id, self.clock()):
            raise ToolError("not_found", "no active schedule with this id")
        return {"ok": True, "schedule_id": schedule_id, "status": "canceled"}

    def explain(self, owner: dict, arguments) -> dict:
        row = self.store.owned(owner, check_schedule_id(arguments))
        if row is None:
            raise ToolError("not_found", "no such schedule")
        runs = [{
            "occurrence": r["occurrence"],
            "scheduled_for": iso(r["scheduled_epoch"], row["timezone"]),
            "outcome": r["outcome"],
            "reason": r["reason"],
            "attempts": r["attempts"],
            "skipped_occurrences": r["skipped"],
            "user_notified_of_miss": bool(r["notified"]) if r["outcome"] == "missed" else None,
            "explanation": EXPLANATIONS[r["reason"]],
        } for r in self.store.runs(row["id"])]
        if row["status"] != ACTIVE:
            now = f"The schedule is {row['status']}."
        elif row["attempts"]:
            now = f"Delivery of the next run is being retried ({row['attempts']} attempts so far): {EXPLANATIONS[row['last_reason']]}"
        else:
            now = "The schedule is waiting for its next run."
        return {"ok": True, "schedule": self.summary(row), "current": now, "runs": runs}

    def summary(self, row: sqlite3.Row) -> dict:
        return {
            "schedule_id": row["id"],
            "kind": row["kind"],
            "text": row["text"],
            "status": row["status"],
            "timezone": row["timezone"],
            "repeat": row["repeat"],
            "next_run": iso(row["next_epoch"], row["timezone"]) if row["status"] == ACTIVE else None,
            "ends_at": iso(row["until_epoch"], row["timezone"]),
            "agent_id": row["agent_id"],
            "chat_session_id": row["chat_session_id"],
            "created_at": iso(row["created_epoch"], row["timezone"]),
        }


# --------------------------------------------------------------------------
# Delivery to the Hub: signed, idempotent, never redirected.
# --------------------------------------------------------------------------


def verify_event(key: bytes, stamp: str, signature: str, body: bytes, now: float, window: int = 300) -> bool:
    """What the Hub checks before acting on an event (copy it to the Hub):
    a fresh timestamp and an HMAC-SHA256 over "<timestamp>.<body>". The Hub
    must also drop a repeated Idempotency-Key."""
    if not stamp.isdigit() or abs(now - int(stamp)) > window or not signature.startswith("sha256="):
        return False
    expected = hmac.new(key, stamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(signature[7:], expected)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Hub:
    def __init__(self, url: str, key_file: str, opener=None, sleep=time.sleep, clock=time.time):
        self.url = url
        self.key_file = key_file
        self.opener = opener or urllib.request.build_opener(NoRedirect)
        self.sleep = sleep
        self.clock = clock

    def post(self, event: dict, key: str) -> tuple[str, str]:
        """One attempt: ("delivered" | "retry" | "rejected", reason)."""
        try:
            secret = read_secret(self.key_file, 32)
        except (OSError, ValueError):
            return "retry", "hub_key_unavailable"
        body = json.dumps(event, separators=(",", ":"), sort_keys=True).encode()
        stamp = str(int(self.clock()))
        signature = hmac.new(secret, stamp.encode() + b"." + body, hashlib.sha256).hexdigest()
        request = urllib.request.Request(self.url, data=body, method="POST", headers={
            "Content-Type": "application/json",
            "Idempotency-Key": key,
            "X-Scheduler-Timestamp": stamp,
            "X-Scheduler-Signature": "sha256=" + signature,
        })
        try:
            with self.opener.open(request, timeout=DELIVERY_TIMEOUT_SECONDS) as response:
                response.read(4096)
            return "delivered", "ok"
        except urllib.error.HTTPError as e:
            e.close()
            if e.code in (408, 429) or e.code >= 500:
                return "retry", "hub_unavailable"
            return "rejected", "hub_rejected"
        except (urllib.error.URLError, OSError):
            return "retry", "hub_unreachable"

    def send(self, event: dict, key: str) -> tuple[str, str, int]:
        """Up to DELIVERY_ATTEMPTS attempts with a short backoff."""
        for attempt in range(1, DELIVERY_ATTEMPTS + 1):
            outcome, reason = self.post(event, key)
            if outcome != "retry" or attempt == DELIVERY_ATTEMPTS:
                return outcome, reason, attempt
            self.sleep(attempt)
        raise AssertionError("unreachable")  # pragma: no cover


class Dispatcher:
    def __init__(self, store: Store, hub: Hub, settings: Settings, clock=time.time):
        self.store = store
        self.hub = hub
        self.settings = settings
        self.clock = clock
        self.last_tick = clock()
        self.recent: deque[bool] = deque(maxlen=UNHEALTHY_AFTER_FAILURES)

    def healthy(self) -> bool:
        return self.clock() - self.last_tick <= 3 * self.settings.tick_seconds + 5

    def delivering(self) -> bool:
        return not (len(self.recent) == UNHEALTHY_AFTER_FAILURES and not any(self.recent))

    def tick(self) -> None:
        now = self.clock()
        self.last_tick = now
        for row in self.store.due(now):
            self.process(row, now)
        self.store.purge(now)

    def event(self, row: sqlite3.Row, name: str, reason: str = "") -> dict:
        event = {
            "event": name,
            "schedule_id": row["id"],
            "occurrence": row["occurrence"],
            "kind": row["kind"],
            "text": row["text"],
            "tenant_id": row["tenant_id"],
            "actor_id": row["actor_id"],
            "agent_id": row["agent_id"],
            "chat_session_id": row["chat_session_id"],
            "scheduled_for": iso(row["next_epoch"], row["timezone"]),
            "timezone": row["timezone"],
            "repeat": row["repeat"],
        }
        if self.settings.environment:
            event["environment"] = self.settings.environment
        if reason:
            event["reason"] = reason
        return event

    def deliver(self, row: sqlite3.Row, name: str, reason: str = "") -> tuple[str, str, int]:
        key = f"{row['id']}:{row['occurrence']}:{name}"
        outcome, why, attempts = self.hub.send(self.event(row, name, reason), key)
        self.recent.append(outcome == "delivered")
        log(component="scheduler", action="deliver", schedule_id=row["id"], occurrence=row["occurrence"],
            event=name, outcome=outcome, reason=why, attempts=attempts, environment=self.settings.environment)
        return outcome, why, attempts

    def process(self, row: sqlite3.Row, now: float) -> None:
        moment = datetime.fromisoformat(row["next_local"]).replace(tzinfo=ZoneInfo(row["timezone"]))
        following, skipped = next_after(moment, row["repeat"], now, row["until_epoch"])
        if now - row["next_epoch"] > self.settings.grace_minutes * 60:
            # Too late to act on: tell the user instead of running late.
            reason = row["last_reason"] if row["attempts"] else "scheduler_unavailable"
            outcome, _, _ = self.deliver(row, "schedule.missed", reason)
            run = {"outcome": "missed", "reason": reason, "attempts": row["attempts"], "skipped": skipped,
                   "notified": outcome == "delivered"}
            self.store.finish(row, run, following, now)
            return
        outcome, reason, attempts = self.deliver(row, "schedule.due")
        attempts += row["attempts"]
        if outcome == "retry":
            self.store.retrying(row["id"], row["occurrence"], attempts, reason)
            return
        run = {"outcome": "delivered" if outcome == "delivered" else "failed", "reason": reason,
               "attempts": attempts, "skipped": skipped, "notified": False}
        self.store.finish(row, run, following, now)

    def loop(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.tick()
            except Exception as e:  # keep dispatching; the cause is logged without data
                log(component="scheduler", action="tick", outcome="error", error=type(e).__name__)
            stop.wait(self.settings.tick_seconds)


# --------------------------------------------------------------------------
# HTTP: POST / (KTO http target), GET /healthz, GET /healthz/delivery.
# --------------------------------------------------------------------------


def owner_of(headers) -> dict:
    owner = {}
    for field, header in SUBJECT_HEADERS:
        value = headers.get(header, "")
        if not value or len(value.encode()) > MAX_ID_BYTES or any(ord(c) < 32 or ord(c) == 127 for c in value):
            raise Denied(400, "missing_verified_context")
        owner[field] = value
    return owner


def handler_class(tools: Tools, dispatcher: Dispatcher, settings: Settings):
    slots = threading.BoundedSemaphore(MAX_INFLIGHT)

    class Handler(BaseHTTPRequestHandler):
        server_version = "kto-scheduler"
        sys_version = ""

        def log_message(self, *args):  # one JSON line per request instead
            pass

        def answer(self, status: int, payload: dict) -> None:
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/healthz":
                ok = dispatcher.healthy()
                self.answer(200 if ok else 503, {"status": "ok" if ok else "stalled"})
            elif self.path == "/healthz/delivery":
                ok = dispatcher.delivering()
                self.answer(200 if ok else 503, {"status": "ok" if ok else "failing"})
            else:
                self.answer(404, {"error": "not_found"})

        def do_POST(self):
            started, status, tool = time.monotonic(), 500, ""
            if not slots.acquire(blocking=False):
                self.answer(429, {"error": "overloaded"})
                return
            try:
                status, payload, tool = self.invoke()
                self.answer(status, payload)
            finally:
                slots.release()
                log(component="scheduler", action="request", tool=tool, status=status,
                    duration_ms=int((time.monotonic() - started) * 1000))

        def invoke(self) -> tuple[int, dict, str]:
            tool = ""
            try:
                self.authenticate()
                owner = owner_of(self.headers)
                request = self.body()
                name = request.get("name")
                tool = name if name in TOOL_NAMES else ""
                if self.path != "/" or set(request) != {"name", "arguments"}:
                    raise Denied(400, "invalid_request")
                try:
                    return 200, tools.call(tool, owner, request["arguments"]), tool
                except ToolError as e:
                    return 200, {"ok": False, "error": e.code, "message": e.message}, tool
            except Denied as e:
                return e.status, {"error": e.code}, tool

        def authenticate(self) -> None:
            try:
                expected = read_secret(settings.token_file, 24)
            except (OSError, ValueError):
                raise Denied(503, "unavailable") from None
            presented = self.headers.get("Authorization", "")
            token = presented[7:].encode() if presented.startswith("Bearer ") else b""
            if not hmac.compare_digest(token, expected):
                raise Denied(401, "unauthorized")

        def body(self) -> dict:
            try:
                length = int(self.headers.get("Content-Length", ""))
            except ValueError:
                raise Denied(411, "length_required") from None
            if not 0 < length <= MAX_BODY_BYTES:
                raise Denied(413, "body_too_large")
            try:
                request = json.loads(self.rfile.read(length))
            except (ValueError, UnicodeDecodeError):
                raise Denied(400, "invalid_json") from None
            if not isinstance(request, dict):
                raise Denied(400, "invalid_request")
            return request

    return Handler


def lock_store(path: str):
    """One writer: a second instance on the same file refuses to start."""
    handle = open(path + ".lock", "a")  # noqa: SIM115 (held for the process lifetime)
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise RuntimeError("another scheduler instance holds the store") from None
    return handle


def main(environ=os.environ) -> int:
    try:
        settings = Settings.from_env(environ)
        lock = lock_store(settings.db)
    except (ValueError, RuntimeError, OSError) as e:
        print(f"scheduler: {e}", file=sys.stderr)
        return 2
    store = Store(settings.db)
    tools = Tools(store, settings)
    dispatcher = Dispatcher(store, Hub(settings.hub_url, settings.hub_key_file), settings)
    server = ThreadingHTTPServer((settings.host, settings.port), handler_class(tools, dispatcher, settings))
    stop = threading.Event()
    worker = threading.Thread(target=dispatcher.loop, args=(stop,), daemon=True)

    def shutdown(*_):
        stop.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    worker.start()
    log(component="scheduler", action="start", port=server.server_address[1], environment=settings.environment)
    try:
        server.serve_forever()
    finally:
        worker.join(timeout=DELIVERY_ATTEMPTS * (DELIVERY_TIMEOUT_SECONDS + DELIVERY_ATTEMPTS))
        server.server_close()
        store.close()
        lock.close()
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
