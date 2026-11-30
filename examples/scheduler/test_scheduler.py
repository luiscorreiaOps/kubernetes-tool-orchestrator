"""Tests for the scheduler example (no network beyond 127.0.0.1)."""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import http.client
import io
import json
import os
import tempfile
import threading
import unittest
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock
from zoneinfo import ZoneInfo

import scheduler as s

SP = ZoneInfo("America/Sao_Paulo")
NY = ZoneInfo("America/New_York")
# Monday 2026-12-07 12:00 in São Paulo.
T0 = datetime(2026, 12, 7, 12, 0, tzinfo=SP).timestamp()
ANA = {"tenant_id": "acme", "actor_id": "ana", "agent_id": "assistant", "chat_session_id": "chat-1"}
BRUNO = {"tenant_id": "acme", "actor_id": "bruno", "agent_id": "assistant", "chat_session_id": "chat-9"}
OTHER_TENANT = {**ANA, "tenant_id": "globex"}
TOKEN = "t" * 32
KEY = b"k" * 32


class Clock:
    def __init__(self, now: float = T0):
        self.now = now

    def __call__(self) -> float:
        return self.now


class Env:
    """Temporary files and settings shared by the tests."""

    def __init__(self, test: unittest.TestCase, **overrides):
        directory = tempfile.TemporaryDirectory()
        test.addCleanup(directory.cleanup)
        self.dir = directory.name
        self.token = self.write("token", TOKEN)
        self.key = self.write("key", KEY.decode())
        environ = {
            "SCHEDULER_INBOUND_TOKEN_FILE": self.token,
            "SCHEDULER_HUB_KEY_FILE": self.key,
            "SCHEDULER_HUB_URL": "https://hub.example/scheduler-events",
            "SCHEDULER_DB": os.path.join(self.dir, "schedules.db"),
            "SCHEDULER_TIMEZONE": "America/Sao_Paulo",
            "SCHEDULER_LISTEN": "127.0.0.1:0",
            **overrides,
        }
        self.environ = environ
        self.settings = s.Settings.from_env(environ)
        self.store = s.Store(self.settings.db)
        test.addCleanup(self.store.close)
        self.clock = Clock()
        self.tools = s.Tools(self.store, self.settings, self.clock)

    def write(self, name: str, content: str) -> str:
        path = os.path.join(self.dir, name)
        with open(path, "w") as f:
            f.write(content)
        return path


class FakeHub:
    """Scripted Hub.send answers; records the events."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.events = []

    def send(self, event, key):
        self.events.append((event, key))
        return self.answers.pop(0) if self.answers else ("delivered", "ok", 1)


class SettingsTest(unittest.TestCase):
    base = {
        "SCHEDULER_INBOUND_TOKEN_FILE": "/t",
        "SCHEDULER_HUB_KEY_FILE": "/k",
        "SCHEDULER_HUB_URL": "https://hub.example/e",
    }

    def test_defaults(self):
        c = s.Settings.from_env(self.base)
        self.assertEqual((c.host, c.port, c.timezone, c.environment, c.max_active, c.horizon_days, c.grace_minutes, c.tick_seconds),
                         ("0.0.0.0", 8080, "UTC", "", 20, 90, 15, 10))
        self.assertEqual(c.db, "/var/lib/scheduler/schedules.db")

    def test_overrides(self):
        c = s.Settings.from_env({**self.base, "SCHEDULER_ENVIRONMENT": "dev-2", "SCHEDULER_MAX_ACTIVE": "5",
                                 "SCHEDULER_LISTEN": "127.0.0.1:9000", "SCHEDULER_HUB_URL": "http://hub.local/e",
                                 "SCHEDULER_ALLOW_HTTP_HUB": "true"})
        self.assertEqual((c.environment, c.max_active, c.port, c.hub_url), ("dev-2", 5, 9000, "http://hub.local/e"))

    def test_invalid(self):
        for change in (
            {"SCHEDULER_HUB_URL": ""},
            {"SCHEDULER_INBOUND_TOKEN_FILE": ""},
            {"SCHEDULER_HUB_KEY_FILE": ""},
            {"SCHEDULER_HUB_URL": "http://hub.local/e"},
            {"SCHEDULER_HUB_URL": "https://user@hub.example/e"},
            {"SCHEDULER_HUB_URL": "https://hub.example/e#x"},
            {"SCHEDULER_HUB_URL": "https:///e"},
            {"SCHEDULER_ENVIRONMENT": "Prod_1"},
            {"SCHEDULER_TIMEZONE": "Mars/Base"},
            {"SCHEDULER_MAX_ACTIVE": "many"},
            {"SCHEDULER_MAX_ACTIVE": "0"},
            {"SCHEDULER_HORIZON_DAYS": "400"},
            {"SCHEDULER_LISTEN": "127.0.0.1:99999"},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                s.Settings.from_env({**self.base, **change})


class HelpersTest(unittest.TestCase):
    def test_read_secret(self):
        env = Env(self)
        self.assertEqual(s.read_secret(env.token, 24), TOKEN.encode())
        with self.assertRaises(ValueError):
            s.read_secret(env.write("short", "abc"), 24)
        with self.assertRaises(ValueError):
            s.read_secret(env.write("long", "x" * (s.MAX_SECRET_FILE_BYTES + 1)), 1)

    def test_zone(self):
        self.assertEqual(s.zone_of("America/Sao_Paulo"), SP)
        for bad in ("", "../etc/passwd", "a/../b", "Mars/Base", 3, "x" * 65, "/abs"):
            with self.subTest(bad=bad), self.assertRaises(s.ToolError):
                s.zone_of(bad)

    def test_parse_time(self):
        self.assertEqual(s.parse_time("2026-12-07T15:00", SP, "at").timestamp(), datetime(2026, 12, 7, 15, tzinfo=SP).timestamp())
        aware = s.parse_time("2026-12-07T15:00:00+00:00", SP, "at")
        self.assertEqual((aware.tzinfo, aware.hour), (SP, 12))
        for bad in (None, "", "tomorrow", "x" * 41):
            with self.subTest(bad=bad), self.assertRaises(s.ToolError) as raised:
                s.parse_time(bad, SP, "until")
            self.assertEqual(raised.exception.code, "invalid_until")

    def test_advance_keeps_wall_clock(self):
        friday = datetime(2026, 12, 11, 9, 0, tzinfo=SP)
        self.assertEqual(s.advance(friday, "weekdays"), datetime(2026, 12, 14, 9, 0, tzinfo=SP))
        self.assertEqual(s.advance(friday, "daily"), datetime(2026, 12, 12, 9, 0, tzinfo=SP))
        self.assertEqual(s.advance(friday, "weekly"), datetime(2026, 12, 18, 9, 0, tzinfo=SP))
        # New York leaves daylight saving on 2026-11-01: daily stays at 09:00, hourly is 3600 s.
        before = datetime(2026, 10, 31, 9, 0, tzinfo=NY)
        self.assertEqual(s.advance(before, "daily").hour, 9)
        self.assertEqual(s.advance(before, "daily").timestamp() - before.timestamp(), 25 * 3600)
        late = datetime(2026, 11, 1, 0, 30, tzinfo=NY)
        self.assertEqual(s.advance(late, "hourly").timestamp() - late.timestamp(), 3600)

    def test_next_after(self):
        start = datetime(2026, 12, 7, 9, 0, tzinfo=SP)
        self.assertEqual(s.next_after(start, "none", T0, T0 + 1e6), (None, 0))
        nxt, skipped = s.next_after(start, "hourly", T0, T0 + 1e6)
        self.assertEqual((nxt.hour, skipped), (13, 3))  # 10:00, 11:00, 12:00 skipped
        self.assertEqual(s.next_after(start, "daily", T0, T0 + 3600), (None, 0))

    def test_verify_event(self):
        body = b'{"a":1}'
        stamp = "1000"
        good = "sha256=" + hmac.new(KEY, b"1000." + body, hashlib.sha256).hexdigest()
        self.assertTrue(s.verify_event(KEY, stamp, good, body, 1100))
        self.assertFalse(s.verify_event(KEY, stamp, good, body, 2000))
        self.assertFalse(s.verify_event(KEY, "x", good, body, 1000))
        self.assertFalse(s.verify_event(KEY, stamp, good[7:], body, 1000))
        self.assertFalse(s.verify_event(KEY, stamp, good, b'{"a":2}', 1000))


class ToolsTest(unittest.TestCase):
    def setUp(self):
        self.env = Env(self)
        self.tools = self.env.tools

    def create(self, owner=ANA, **arguments):
        arguments = {"kind": "remind", "text": "Call the supplier", "at": "2026-12-07T15:00", **arguments}
        return self.tools.call("schedule_create", owner, arguments)

    def test_create_one_off(self):
        result = self.create()
        schedule = result["schedule"]
        self.assertTrue(result["ok"])
        self.assertRegex(schedule["schedule_id"], s.SCHEDULE_ID)
        self.assertEqual((schedule["next_run"], schedule["ends_at"], schedule["repeat"], schedule["status"]),
                         ("2026-12-07T15:00:00-03:00", "2026-12-07T15:00:00-03:00", "none", "active"))
        self.assertEqual((schedule["agent_id"], schedule["chat_session_id"]), ("assistant", "chat-1"))

    def test_create_repeating(self):
        default_end = self.create(kind="wake", repeat="weekdays", text="Check the overnight jobs")["schedule"]
        self.assertEqual(default_end["ends_at"], s.iso(T0 + 90 * 86400, "America/Sao_Paulo"))
        explicit = self.create(repeat="daily", until="2026-12-20T00:00", timezone="America/New_York", at="2026-12-08T09:00")
        self.assertEqual(explicit["schedule"]["next_run"], "2026-12-08T09:00:00-05:00")

    def test_create_refusals(self):
        horizon = s.iso(T0 + 91 * 86400, "America/Sao_Paulo")
        for arguments, code in (
            ({"kind": "remind", "text": "x"}, "invalid_arguments"),
            ({"kind": "remind", "text": "x", "at": "2026-12-08T09:00", "owner": "bruno"}, "invalid_arguments"),
            ({"kind": "run", "text": "x", "at": "2026-12-08T09:00"}, "invalid_kind"),
            ({"kind": "remind", "text": " ", "at": "2026-12-08T09:00"}, "invalid_text"),
            ({"kind": "remind", "text": 5, "at": "2026-12-08T09:00"}, "invalid_text"),
            ({"kind": "remind", "text": "x" * 2049, "at": "2026-12-08T09:00"}, "invalid_text"),
            ({"kind": "remind", "text": "a\x1bb", "at": "2026-12-08T09:00"}, "invalid_text"),
            ({"kind": "remind", "text": "a\x7fb", "at": "2026-12-08T09:00"}, "invalid_text"),
            ({"kind": "wake", "text": "use kvh_abc.def", "at": "2026-12-08T09:00"}, "secret_in_text"),
            ({"kind": "remind", "text": "x", "at": "2026-12-08T09:00", "timezone": "Mars/Base"}, "invalid_timezone"),
            ({"kind": "remind", "text": "x", "at": "2026-12-08T09:00", "repeat": "monthly"}, "invalid_repeat"),
            ({"kind": "remind", "text": "x", "at": "2026-12-07T12:00:10"}, "invalid_at"),
            ({"kind": "remind", "text": "x", "at": horizon}, "invalid_at"),
            ({"kind": "remind", "text": "x", "at": "2026-12-12T09:00", "repeat": "weekdays"}, "invalid_at"),
            ({"kind": "remind", "text": "x", "at": "2026-12-08T09:00", "until": "2026-12-09T09:00"}, "invalid_until"),
            ({"kind": "remind", "text": "x", "at": "2026-12-08T09:00", "repeat": "daily", "until": "2026-12-08T08:00"}, "invalid_until"),
            ({"kind": "remind", "text": "x", "at": "2026-12-08T09:00", "repeat": "daily", "until": horizon}, "invalid_until"),
            ([], "invalid_arguments"),
        ):
            with self.subTest(arguments=arguments), self.assertRaises(s.ToolError) as raised:
                self.tools.call("schedule_create", ANA, arguments)
            self.assertEqual(raised.exception.code, code)
        self.assertEqual(self.tools.call("schedule_list", ANA, {})["schedules"], [])

    def test_limit_per_user(self):
        env = Env(self, SCHEDULER_MAX_ACTIVE="2")
        for _ in range(2):
            env.tools.call("schedule_create", ANA, {"kind": "remind", "text": "x", "at": "2026-12-08T09:00"})
        with self.assertRaises(s.ToolError) as raised:
            env.tools.call("schedule_create", ANA, {"kind": "remind", "text": "x", "at": "2026-12-08T09:00"})
        self.assertEqual(raised.exception.code, "limit_reached")
        # Another user's quota is separate.
        env.tools.call("schedule_create", BRUNO, {"kind": "remind", "text": "x", "at": "2026-12-08T09:00"})

    def test_users_never_see_each_other(self):
        mine = self.create()["schedule"]["schedule_id"]
        self.create(owner=BRUNO, text="Bruno's private note")
        for stranger in (BRUNO, OTHER_TENANT):
            listed = self.tools.call("schedule_list", stranger, {})["schedules"]
            self.assertNotIn(mine, json.dumps(listed))
            for tool in ("schedule_explain", "schedule_cancel"):
                with self.subTest(stranger=stranger, tool=tool), self.assertRaises(s.ToolError) as raised:
                    self.tools.call(tool, stranger, {"schedule_id": mine})
                self.assertEqual(raised.exception.code, "not_found")
        # A foreign id answers exactly like an id that does not exist.
        with self.assertRaises(s.ToolError) as missing:
            self.tools.call("schedule_explain", BRUNO, {"schedule_id": "sch_" + "0" * 32})
        with self.assertRaises(s.ToolError) as foreign:
            self.tools.call("schedule_explain", BRUNO, {"schedule_id": mine})
        self.assertEqual((missing.exception.code, missing.exception.message), (foreign.exception.code, foreign.exception.message))
        texts = [x["text"] for x in self.tools.call("schedule_list", ANA, {})["schedules"]]
        self.assertEqual(texts, ["Call the supplier"])
        # Same user, another chat or agent: still their own schedules.
        self.assertEqual(len(self.tools.call("schedule_list", {**ANA, "chat_session_id": "chat-2"}, {})["schedules"]), 1)

    def test_list_and_cancel(self):
        first = self.create(at="2026-12-09T09:00")["schedule"]["schedule_id"]
        second = self.create(at="2026-12-08T09:00")["schedule"]["schedule_id"]
        listed = self.tools.call("schedule_list", ANA, {})
        self.assertEqual([x["schedule_id"] for x in listed["schedules"]], [second, first])
        self.assertEqual(listed["limit"], 20)
        with self.assertRaises(s.ToolError):
            self.tools.call("schedule_list", ANA, {"all": True})
        self.assertEqual(self.tools.call("schedule_cancel", ANA, {"schedule_id": first})["status"], "canceled")
        for bad in ({"schedule_id": first}, {"schedule_id": "nope"}, {"schedule_id": 1}):
            with self.subTest(bad=bad), self.assertRaises(s.ToolError) as raised:
                self.tools.call("schedule_cancel", ANA, bad)
            self.assertEqual(raised.exception.code, "not_found")
        explained = self.tools.call("schedule_explain", ANA, {"schedule_id": first})
        self.assertEqual((explained["schedule"]["status"], explained["schedule"]["next_run"], explained["current"]),
                         ("canceled", None, "The schedule is canceled."))

    def test_unknown_tool(self):
        with self.assertRaises(s.Denied) as raised:
            self.tools.call("schedule_run", ANA, {})
        self.assertEqual(raised.exception.status, 404)


class DispatchTest(unittest.TestCase):
    def setUp(self):
        self.env = Env(self, SCHEDULER_ENVIRONMENT="dev")
        self.clock = self.env.clock

    def dispatcher(self, hub):
        return s.Dispatcher(self.env.store, hub, self.env.settings, self.clock)

    def create(self, **arguments):
        arguments = {"kind": "wake", "text": "See if the report arrived; if so, summarize it", "at": "2026-12-07T15:00", **arguments}
        return self.env.tools.call("schedule_create", ANA, arguments)["schedule"]["schedule_id"]

    def explain(self, schedule_id, owner=ANA):
        return self.env.tools.call("schedule_explain", owner, {"schedule_id": schedule_id})

    def test_one_off_is_delivered_once(self):
        schedule_id = self.create()
        hub = FakeHub()
        d = self.dispatcher(hub)
        d.tick()
        self.assertEqual(hub.events, [])
        self.clock.now = datetime(2026, 12, 7, 15, 0, 5, tzinfo=SP).timestamp()
        d.tick()
        d.tick()
        event, key = hub.events[0]
        self.assertEqual(len(hub.events), 1)
        self.assertEqual(key, f"{schedule_id}:0:schedule.due")
        self.assertEqual((event["event"], event["kind"], event["actor_id"], event["chat_session_id"], event["environment"], event["scheduled_for"]),
                         ("schedule.due", "wake", "ana", "chat-1", "dev", "2026-12-07T15:00:00-03:00"))
        self.assertNotIn("reason", event)
        explained = self.explain(schedule_id)
        self.assertEqual((explained["schedule"]["status"], explained["runs"][0]["outcome"], explained["runs"][0]["user_notified_of_miss"]),
                         ("done", "delivered", None))
        self.assertEqual(self.env.tools.call("schedule_list", ANA, {})["schedules"], [])

    def test_repeating_moves_on_and_keeps_bounded_history(self):
        schedule_id = self.create(at="2026-12-07T13:00", repeat="hourly")
        d = self.dispatcher(FakeHub())
        for hour in range(13, 13 + s.MAX_RUNS_KEPT + 3):
            self.clock.now = datetime(2026, 12, 7, 0, 0, tzinfo=SP).timestamp() + hour * 3600 + 1
            d.tick()
        explained = self.explain(schedule_id)
        self.assertEqual(len(explained["runs"]), s.MAX_RUNS_KEPT)
        self.assertEqual(explained["schedule"]["next_run"], "2026-12-08T12:00:00-03:00")
        self.assertEqual(explained["current"], "The schedule is waiting for its next run.")

    def test_retry_then_missed_with_reason(self):
        schedule_id = self.create()
        hub = FakeHub(("retry", "hub_unreachable", 3))
        d = self.dispatcher(hub)
        self.clock.now = datetime(2026, 12, 7, 15, 0, 1, tzinfo=SP).timestamp()
        d.tick()
        self.assertIn("being retried (3 attempts so far)", self.explain(schedule_id)["current"])
        self.clock.now += 16 * 60
        d.tick()
        missed = hub.events[-1][0]
        self.assertEqual((missed["event"], missed["reason"]), ("schedule.missed", "hub_unreachable"))
        run = self.explain(schedule_id)["runs"][0]
        self.assertEqual((run["outcome"], run["reason"], run["attempts"], run["user_notified_of_miss"]),
                         ("missed", "hub_unreachable", 3, True))
        self.assertEqual(run["explanation"], s.EXPLANATIONS["hub_unreachable"])

    def test_scheduler_was_down(self):
        schedule_id = self.create(repeat="daily")
        hub = FakeHub(("retry", "hub_unavailable", 3))
        d = self.dispatcher(hub)
        self.clock.now = datetime(2026, 12, 9, 16, 0, tzinfo=SP).timestamp()
        d.tick()
        run = self.explain(schedule_id)["runs"][0]
        self.assertEqual((run["reason"], run["skipped_occurrences"], run["user_notified_of_miss"]), ("scheduler_unavailable", 2, False))
        self.assertEqual(self.explain(schedule_id)["schedule"]["next_run"], "2026-12-10T15:00:00-03:00")

    def test_rejected_is_not_retried(self):
        schedule_id = self.create()
        hub = FakeHub(("rejected", "hub_rejected", 1))
        d = self.dispatcher(hub)
        self.clock.now = datetime(2026, 12, 7, 15, 0, 1, tzinfo=SP).timestamp()
        d.tick()
        d.tick()
        self.assertEqual(len(hub.events), 1)
        run = self.explain(schedule_id)["runs"][0]
        self.assertEqual((run["outcome"], run["reason"]), ("failed", "hub_rejected"))

    def test_cancel_during_delivery_wins(self):
        schedule_id = self.create(repeat="daily")
        d = self.dispatcher(FakeHub())
        self.clock.now = datetime(2026, 12, 7, 15, 0, 1, tzinfo=SP).timestamp()
        row = self.env.store.due(self.clock.now)[0]
        self.env.tools.call("schedule_cancel", ANA, {"schedule_id": schedule_id})
        d.process(row, self.clock.now)
        self.assertEqual(self.explain(schedule_id)["schedule"]["status"], "canceled")

    def test_purge_after_retention(self):
        schedule_id = self.create()
        d = self.dispatcher(FakeHub())
        self.clock.now = datetime(2026, 12, 7, 15, 0, 1, tzinfo=SP).timestamp()
        d.tick()
        self.clock.now += s.RETENTION_SECONDS + 1
        d.tick()
        with self.assertRaises(s.ToolError):
            self.explain(schedule_id)
        self.assertEqual(self.env.store.runs(schedule_id), [])

    def test_finish_rolls_back(self):
        self.create()
        row = self.env.store.due(datetime(2026, 12, 7, 15, 0, 1, tzinfo=SP).timestamp())[0]
        with self.assertRaises(KeyError):
            self.env.store.finish(row, {}, None, T0)
        self.assertEqual(len(self.env.store.due(T0 + 86400)), 1)

    def test_health(self):
        d = self.dispatcher(FakeHub(*[("retry", "hub_unreachable", 3)] * 3))
        self.assertTrue(d.healthy())
        self.clock.now += 3 * 10 + 6
        self.assertFalse(d.healthy())
        self.assertTrue(d.delivering())
        for hour in (13, 14, 15):
            self.create(at=f"2026-12-08T{hour}:00")
        self.clock.now = datetime(2026, 12, 8, 15, 0, 1, tzinfo=SP).timestamp()
        d.tick()
        self.assertFalse(d.delivering())

    def test_loop_survives_errors_and_stops(self):
        d = self.dispatcher(FakeHub())
        stop = threading.Event()
        calls = []

        def tick():
            calls.append(1)
            if len(calls) == 1:
                raise sqlite_error()
            stop.set()

        d.tick = tick
        with mock.patch.object(s, "log") as logged:
            d.loop(stop)
        self.assertEqual(len(calls), 2)
        logged.assert_called_once_with(component="scheduler", action="tick", outcome="error", error="OperationalError")

    def test_event_without_environment(self):
        env = Env(self)
        hub = FakeHub()
        env.tools.call("schedule_create", ANA, {"kind": "remind", "text": "x", "at": "2026-12-07T15:00"})
        env.clock.now = datetime(2026, 12, 7, 15, 0, 1, tzinfo=SP).timestamp()
        s.Dispatcher(env.store, hub, env.settings, env.clock).tick()
        self.assertNotIn("environment", hub.events[0][0])


def sqlite_error():
    import sqlite3

    return sqlite3.OperationalError("database is locked")


class HubServer:
    """A local Hub answering with scripted status codes."""

    def __init__(self, test: unittest.TestCase, *statuses):
        self.statuses = list(statuses)
        self.requests = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                owner.requests.append((dict(self.headers), body))
                status = owner.statuses.pop(0) if owner.statuses else 204
                self.send_response(status)
                if status == 302:
                    self.send_header("Location", "http://127.0.0.1:1/elsewhere")
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        test.addCleanup(self.server.server_close)
        test.addCleanup(self.server.shutdown)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/events"


class HubTest(unittest.TestCase):
    def setUp(self):
        self.env = Env(self)
        self.sleeps = []

    def hub(self, url, key_file=None):
        return s.Hub(url, key_file or self.env.key, sleep=self.sleeps.append, clock=lambda: 1000)

    def test_signed_delivery(self):
        server = HubServer(self, 200)
        self.assertEqual(self.hub(server.url).send({"event": "schedule.due"}, "id:0:schedule.due"), ("delivered", "ok", 1))
        headers, body = server.requests[0]
        self.assertEqual(headers["Idempotency-Key"], "id:0:schedule.due")
        self.assertTrue(s.verify_event(KEY, headers["X-Scheduler-Timestamp"], headers["X-Scheduler-Signature"], body, 1000))

    def test_retries_then_gives_up(self):
        server = HubServer(self, 503, 429, 408)
        self.assertEqual(self.hub(server.url).send({}, "k"), ("retry", "hub_unavailable", 3))
        self.assertEqual(self.sleeps, [1, 2])

    def test_retry_then_success(self):
        server = HubServer(self, 502)
        self.assertEqual(self.hub(server.url).send({}, "k"), ("delivered", "ok", 2))

    def test_rejected_and_redirect_not_followed(self):
        for status in (400, 302):
            server = HubServer(self, status)
            with self.subTest(status=status):
                self.assertEqual(self.hub(server.url).send({}, "k"), ("rejected", "hub_rejected", 1))
                self.assertEqual(len(server.requests), 1)

    def test_unreachable_and_missing_key(self):
        self.assertEqual(self.hub("http://127.0.0.1:1/x").post({}, "k"), ("retry", "hub_unreachable"))
        missing = os.path.join(self.env.dir, "missing")
        self.assertEqual(self.hub("http://127.0.0.1:1/x", missing).post({}, "k"), ("retry", "hub_key_unavailable"))


class HTTPTest(unittest.TestCase):
    def setUp(self):
        self.env = Env(self)
        self.dispatcher = s.Dispatcher(self.env.store, FakeHub(), self.env.settings, self.env.clock)
        self.serve()

    def serve(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), s.handler_class(self.env.tools, self.dispatcher, self.env.settings))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.port = server.server_address[1]

    def request(self, method, path, body=None, headers=None, owner=ANA, token=TOKEN, raw=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        self.addCleanup(connection.close)
        h = {"Authorization": "Bearer " + token} if token else {}
        if owner:
            h.update({"X-Tenant-ID": owner["tenant_id"], "X-Actor-ID": owner["actor_id"],
                      "X-Agent-ID": owner["agent_id"], "X-Chat-Session-ID": owner["chat_session_id"]})
        h.update(headers or {})
        payload = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        connection.request(method, path, body=payload, headers=h)
        response = connection.getresponse()
        return response.status, json.loads(response.read())

    def test_tool_call(self):
        status, result = self.request("POST", "/", {"name": "schedule_create", "arguments": {"kind": "remind", "text": "x", "at": "2026-12-08T09:00"}})
        self.assertEqual((status, result["ok"]), (200, True))
        status, result = self.request("POST", "/", {"name": "schedule_list", "arguments": {}}, owner=BRUNO)
        self.assertEqual((status, result["schedules"]), (200, []))
        status, result = self.request("POST", "/", {"name": "schedule_create", "arguments": {"kind": "x"}})
        self.assertEqual((status, result["ok"], result["error"]), (200, False, "invalid_arguments"))

    def test_logs_carry_no_content(self):
        out = io.StringIO()
        with contextlib.redirect_stderr(out):
            self.request("POST", "/", {"name": "schedule_create", "arguments": {"kind": "remind", "text": "secret plan", "at": "2026-12-08T09:00"}})
        self.assertIn('"tool": "schedule_create"', out.getvalue())
        self.assertNotIn("secret plan", out.getvalue())
        self.assertNotIn("ana", out.getvalue())
        with contextlib.redirect_stderr(io.StringIO()) as out:
            self.request("POST", "/", {"name": "x" * 1000, "arguments": {}})
        self.assertIn('"tool": ""', out.getvalue())

    def test_refusals(self):
        cases = (
            ({"token": ""}, 401, "unauthorized"),
            ({"token": "w" * 32}, 401, "unauthorized"),
            ({"owner": None}, 400, "missing_verified_context"),
            ({"owner": {**ANA, "actor_id": "a\x01"}}, 400, "missing_verified_context"),
            ({"owner": {**ANA, "actor_id": "a" * 129}}, 400, "missing_verified_context"),
            ({"raw": b"{"}, 400, "invalid_json"),
            ({"raw": b"[]"}, 400, "invalid_request"),
            ({"raw": b"\xff"}, 400, "invalid_json"),
            ({"body": {"name": "schedule_list"}}, 400, "invalid_request"),
            ({"body": {"name": 3, "arguments": {}}}, 404, "unknown_tool"),
            ({"body": {"name": ["schedule_list"], "arguments": {}}}, 404, "unknown_tool"),
            ({"body": {"name": "schedule_run", "arguments": {}}}, 404, "unknown_tool"),
            ({"path": "/other", "body": {"name": "schedule_list", "arguments": {}}}, 400, "invalid_request"),
            ({"raw": b"x" * (s.MAX_BODY_BYTES + 1)}, 413, "body_too_large"),
        )
        for options, status, code in cases:
            with self.subTest(options=options):
                path = options.pop("path", "/")
                body = options.pop("body", {"name": "schedule_list", "arguments": {}})
                got = self.request("POST", path, body, **options)
                self.assertEqual(got, (status, {"error": code}))

    def test_length_required(self):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        self.addCleanup(connection.close)
        connection.putrequest("POST", "/")
        connection.putheader("Authorization", "Bearer " + TOKEN)
        for field, header in s.SUBJECT_HEADERS:
            connection.putheader(header, ANA[field])
        connection.putheader("Content-Length", "abc")
        connection.endheaders()
        response = connection.getresponse()
        self.assertEqual((response.status, json.loads(response.read())), (411, {"error": "length_required"}))

    def test_token_file_unavailable(self):
        os.remove(self.env.token)
        self.assertEqual(self.request("POST", "/", {"name": "schedule_list", "arguments": {}}), (503, {"error": "unavailable"}))

    def test_overloaded(self):
        with mock.patch.object(s, "MAX_INFLIGHT", 0):
            self.serve()
        self.assertEqual(self.request("POST", "/", {"name": "schedule_list", "arguments": {}}), (429, {"error": "overloaded"}))

    def test_health(self):
        self.assertEqual(self.request("GET", "/healthz"), (200, {"status": "ok"}))
        self.assertEqual(self.request("GET", "/healthz/delivery"), (200, {"status": "ok"}))
        self.assertEqual(self.request("GET", "/other"), (404, {"error": "not_found"}))
        self.env.clock.now += 3600
        self.dispatcher.recent.extend([False] * 3)
        self.assertEqual(self.request("GET", "/healthz"), (503, {"status": "stalled"}))
        self.assertEqual(self.request("GET", "/healthz/delivery"), (503, {"status": "failing"}))


class MainTest(unittest.TestCase):
    def test_invalid_configuration(self):
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(s.main({}), 2)
        self.assertIn("required", err.getvalue())

    def test_single_writer(self):
        env = Env(self)
        held = s.lock_store(env.settings.db)
        self.addCleanup(held.close)
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(s.main(env.environ), 2)
        self.assertIn("another scheduler instance", err.getvalue())

    def test_serves_until_signal(self):
        env = Env(self, SCHEDULER_TICK_SECONDS="1")
        handlers = {}
        done = threading.Event()
        result = []

        def run():
            with contextlib.redirect_stderr(io.StringIO()):
                result.append(s.main(env.environ))
            done.set()

        with mock.patch.object(s.signal, "signal", side_effect=lambda sig, h: handlers.__setitem__(sig, h)):
            thread = threading.Thread(target=run)
            thread.start()
            for _ in range(200):
                if handlers:
                    break
                threading.Event().wait(0.01)
            threading.Event().wait(0.2)
            handlers[s.signal.SIGTERM]()
            self.assertTrue(done.wait(10))
        self.assertEqual(result, [0])


if __name__ == "__main__":
    unittest.main()
