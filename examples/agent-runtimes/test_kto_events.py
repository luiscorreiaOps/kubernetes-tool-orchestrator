"""Delivery, bounded protocol and discovery contracts of the reference client."""
import copy
import decimal
import io
import json
import time
import unittest
import urllib.error
from unittest import mock

import kto_client as k
import test_kto_client as fixture
from test_kto_client import Script, reply

CALL = {"call_id": "first", "tool_id": "echo", "version": "1", "arguments": {}}
START = {"type": "start", "batch_id": "batch", "calls": [{"call_id": "first", "invocation_id": "invocation"}]}
RESULT = {"type": "result", "batch_id": "batch", "item": {"call_id": "first", "invocation_id": "invocation", "result": {"ok": True}}}
END = {"type": "end", "batch_id": "batch", "completed": 1}
CANDIDATE = {"tool_id": "echo", "name": "Echo", "description": "Return a message", "version": "1", "input_schema": {"type": "object"}}


class Response(io.BytesIO):
    headers = {"Content-Type": "application/x-ndjson; charset=utf-8"}


def stream(*events):
    return Response(b"".join(json.dumps(event).encode() + b"\n" for event in events))


class EventsTest(unittest.TestCase):
    def setUp(self):
        self.client = k.KTOClient("https://tools.example.test", "token", "agent", "session")
        self.client.opener = mock.Mock()

    def response(self, response):
        self.client.opener.open.return_value = response
        return response

    def test_stream_success_error_item_headers_and_close(self):
        error = copy.deepcopy(RESULT)
        error["item"].pop("result")
        error["item"]["error"] = {"code": "forbidden", "message": "policy denied"}
        for result in (RESULT, error):
            response = self.response(stream(START, result, END))
            self.assertEqual(list(self.client.batch_events([CALL])), [START, result, END])
            self.assertTrue(response.closed)
        request = self.client.opener.open.call_args.args[0]
        self.assertEqual(request.full_url, "https://tools.example.test/v1/execute-batch/events")
        self.assertEqual(request.get_header("Authorization"), "Bearer token")
        self.assertEqual(request.get_header("X-chat-session-id"), "session")
        self.assertEqual(json.loads(request.data), {"calls": [CALL]})
        response = self.response(stream(START, RESULT, END))
        iterator = self.client.batch_events([CALL])
        self.assertEqual(next(iterator), START)
        iterator.close()
        self.assertTrue(response.closed)

    def test_incomplete_and_invalid_streams_do_not_retry(self):
        for response in (stream(), stream(START), stream(START, RESULT), Response(b"{"), Response(b"invalid\n"), Response(b'{"type":1,"type":2}\n')):
            self.response(response)
            self.client.opener.open.reset_mock()
            with self.assertRaises(k.KTOError):
                list(self.client.batch_events([CALL]))
            self.client.opener.open.assert_called_once()
            self.assertTrue(response.closed)
        wrong_type = stream(START, RESULT, END)
        wrong_type.headers = {"Content-Type": "application/json"}
        self.response(wrong_type)
        with self.assertRaisesRegex(k.KTOError, "content type"):
            list(self.client.batch_events([CALL]))
        self.client.opener.open.side_effect = urllib.error.URLError("private connection detail")
        with self.assertRaisesRegex(k.KTOError, "incomplete_batch") as caught:
            list(self.client.batch_events([CALL]))
        self.assertNotIn("private", str(caught.exception))
        self.client.opener.open.side_effect = urllib.error.HTTPError("", 403, "", {}, io.BytesIO(b'{"code":"forbidden","message":"denied"}'))
        with self.assertRaisesRegex(k.KTOError, "forbidden: denied"):
            list(self.client.batch_events([CALL]))

    def test_protocol_rejects_correlation_and_completion_forgery(self):
        sequences = [
            [None], [START, START], [RESULT],
            [dict(START, batch_id="")], [dict(START, calls={})],
            [dict(START, calls=[{"call_id": "other", "invocation_id": "id"}])],
            [dict(START, calls=[{"call_id": "first", "invocation_id": ""}])],
            [START, dict(RESULT, batch_id="other")], [START, dict(RESULT, item=[])],
            [START, dict(RESULT, item=dict(RESULT["item"], call_id="other"))],
            [START, dict(RESULT, item=dict(RESULT["item"], invocation_id="other"))],
            [START, dict(RESULT, item=dict(RESULT["item"], error={}))],
            [START, dict(RESULT, item={"call_id": "first", "invocation_id": "invocation", "error": {"code": "", "message": ""}})],
            [START, RESULT, RESULT], [START, END], [START, RESULT, dict(END, completed=True)],
            [START, RESULT, dict(END, completed=0)], [START, RESULT, END, RESULT],
            [START, {"type": "other", "batch_id": "batch"}],
        ]
        for sequence in sequences:
            with self.subTest(sequence=sequence):
                self.response(stream(*sequence))
                with self.assertRaises(k.KTOError):
                    list(self.client.batch_events([CALL]))
        two = dict(START, calls=[START["calls"][0]] * 2)
        with self.assertRaises(k.KTOError):
            k._BatchProtocol({"first", "second"}).accept(two)
        two["calls"] = [START["calls"][0], {"call_id": "second", "invocation_id": "invocation"}]
        with self.assertRaises(k.KTOError):
            k._BatchProtocol({"first", "second"}).accept(two)

    def test_reader_enforces_bytes_deadline_and_chunk_boundaries(self):
        with mock.patch.object(k, "MAX_BATCH_EVENT_BYTES", 8):
            for raw in (b"12345678", b"12345678\n"):
                with self.assertRaisesRegex(k.KTOError, "event byte"):
                    list(k._event_lines(Response(raw), time.monotonic() + 10))
        with mock.patch.object(k, "MAX_BATCH_STREAM_BYTES", 4):
            with self.assertRaisesRegex(k.KTOError, "stream byte"):
                list(k._event_lines(Response(b"12\n34\n"), time.monotonic() + 10))
        with self.assertRaisesRegex(k.KTOError, "deadline"):
            list(k._event_lines(Response(b""), 0))
        response = mock.Mock()
        response.read1.side_effect = [b"1", b"2\n3\n", b""]
        self.assertEqual(list(k._event_lines(response, time.monotonic() + 10)), [b"12", b"3"])
        with self.assertRaisesRegex(k.KTOError, "invalid batch event JSON"):
            k._event_json(b"\xff")

    def test_request_rejects_unbounded_or_invalid_calls_before_network(self):
        cases = [None, [], [CALL] * 17, [{}], [CALL, CALL]]
        for field, value in (("call_id", ""), ("tool_id", "x" * 129), ("version", "x" * 65), ("arguments", []), ("arguments", {"n": float("nan")}), ("arguments", {"v": "x" * 65536})):
            cases.append([dict(CALL, **{field: value})])
        cases.append([dict(CALL, extra=True)])
        cases.append([dict(CALL, call_id=str(i), arguments={"v": "x" * 60000}) for i in range(5)])
        for calls in cases:
            with self.subTest(calls=str(calls)[:80]), self.assertRaises(k.KTOError):
                list(self.client.batch_events(calls))
        for timeout in (0, 121, float("inf"), "30", True):
            self.client.timeout = timeout
            with self.assertRaisesRegex(k.KTOError, "timeout"):
                list(self.client.batch_events([CALL]))
        self.client.opener.open.assert_not_called()
        self.assertFalse(k._bounded_text("\ud800", 128))
        self.assertFalse(k._bounded_text("a\0", 128))
        circular = {}; circular["self"] = circular
        with self.assertRaises(k.KTOError):
            k._batch_request([dict(CALL, arguments=circular)])


class PrefetchTest(unittest.TestCase):
    def setUp(self):
        self.client = k.KTOClient("https://tools.example.test", "token")
        self.client._post = mock.Mock()

    def test_deduplicates_projects_and_preserves_queries(self):
        second = dict(CANDIDATE, tool_id="second")
        self.client._post.side_effect = [{"tools": [dict(CANDIDATE, secret_ref="private")]}, {"tools": [CANDIDATE, second]}]
        self.assertEqual(self.client.prefetch_tools(["first", "next"], 3), [CANDIDATE, second])
        self.assertEqual(self.client._post.call_args_list[0], mock.call("/v1/search", {"query": "first", "limit": 3}, precise=True, response_limit=65536))
        self.client._post.side_effect = None
        self.client._post.return_value = {"tools": [CANDIDATE]}
        self.client._post.reset_mock()
        self.assertEqual(self.client.prefetch_tools(["first", "unused"], 1), [CANDIDATE])
        self.client._post.assert_called_once()

    def test_bounds_query_schema_response_and_versions(self):
        for queries, limit in (([], 5), (["x"] * 5, 5), ([" "], 5), (["x" * 1025], 5), (["x"], True), (["x"], 0), (None, 5)):
            with self.assertRaises(k.KTOError):
                self.client.prefetch_tools(queries, limit)
        self.client._post.assert_not_called()
        for response in ([], {}, {"tools": {}}, {"tools": [CANDIDATE] * 6}, {"tools": [{}]}, {"tools": [dict(CANDIDATE, input_schema=[])]}, {"tools": [dict(CANDIDATE, input_schema={"type": "array"})]}, {"tools": [dict(CANDIDATE, input_schema={"type": "object", "description": "x" * 16384})]}):
            self.client._post.return_value = response
            with self.assertRaises(k.KTOError):
                self.client.prefetch_tools(["query"])
        for change in ({"version": "2"}, {"input_schema": {"type": "object", "additionalProperties": False}}):
            self.client._post.side_effect = [{"tools": [CANDIDATE]}, {"tools": [dict(CANDIDATE, **change)]}]
            with self.assertRaisesRegex(k.KTOError, "version_conflict"):
                self.client.prefetch_tools(["a", "b"])

    def test_prefetch_for_prompt_uses_one_bounded_query(self):
        self.client._post.return_value = {"tools": [CANDIDATE]}
        self.assertEqual(self.client.prefetch_for_prompt("  build\tthe\nmonthly\x7freport  ", 2), [CANDIDATE])
        self.assertEqual(self.client._post.call_args, mock.call("/v1/search", {"query": "build the monthly report", "limit": 2}, precise=True, response_limit=65536))
        self.client.prefetch_for_prompt("a" * 1023 + "\u00e9" + "b")
        self.assertEqual(self.client._post.call_args[0][1]["query"], "a" * 1023)
        self.client._post.reset_mock()
        self.assertEqual(self.client.prefetch_for_prompt(" \n\x00 "), [])
        self.client._post.assert_not_called()
        with self.assertRaises(k.KTOError):
            self.client.prefetch_for_prompt(None)

    def test_durable_execute_resends_with_the_same_key_and_reports_states(self):
        self.client.durable = True
        execute = {"tool_id": "echo", "version": "1", "arguments": {}}
        receipt = {"id": "c" * 64, "state": "completed", "result": {"ok": True}}
        with mock.patch.object(self.client, "invoke_durable", side_effect=[urllib.error.URLError("reset"), OSError("broken"), receipt]) as invoke, mock.patch.object(k.time, "sleep") as sleep:
            self.assertEqual(self.client.call("tool_orchestrator_execute_tool", execute), {"result": {"ok": True}})
        keys = {c.args[3] for c in invoke.call_args_list}
        self.assertEqual((invoke.call_count, len(keys), sleep.call_count), (3, 1, 2))
        with mock.patch.object(self.client, "invoke_durable", side_effect=urllib.error.URLError("down")), mock.patch.object(k.time, "sleep"):
            with self.assertRaisesRegex(k.KTOError, "incomplete"):
                self.client.call("tool_orchestrator_execute_tool", execute)
        pending = {"id": "d" * 64, "state": "pending"}
        with mock.patch.object(self.client, "invoke_durable", return_value=pending), mock.patch.object(self.client, "resume_invocation", return_value=dict(pending, state="indeterminate")) as resume:
            self.assertEqual(self.client.call("tool_orchestrator_execute_tool", execute), {"receipt": dict(pending, state="indeterminate")})
        resume.assert_called_once_with("d" * 64)
        with self.assertRaises(k.KTOError):
            self.client.call("tool_orchestrator_execute_tool", ["not", "an", "object"])

    def test_aggregate_budget_and_no_lossy_schema_numbers(self):
        large = dict(CANDIDATE, input_schema={"type": "object", "description": "x" * 16000})
        self.client._post.return_value = {"tools": [dict(large, tool_id=str(i)) for i in range(5)]}
        selected = self.client.prefetch_tools(["a"])
        self.assertEqual(len(selected), 3)
        self.assertLess(len(k._compact({"tools": selected})), 48 * 1024)
        for number in (decimal.Decimal("0.123456789012345678901"), decimal.Decimal("1e9999")):
            candidate = dict(CANDIDATE, input_schema={"type": "object", "properties": {"n": {"enum": [number]}}})
            with self.assertRaisesRegex(k.KTOError, "lossy"):
                k._prefetch_candidate(candidate)
        candidate = dict(CANDIDATE, input_schema={"type": "object", "enum": [decimal.Decimal("0.5"), 9007199254740993]})
        self.assertEqual(k._prefetch_candidate(candidate)[0]["input_schema"]["enum"], [0.5, 9007199254740993])
        for invalid in ({key: value for key, value in CANDIDATE.items() if key != "input_schema"}, dict(CANDIDATE, description="\ud800")):
            with self.assertRaises(k.KTOError):
                k._prefetch_candidate(invalid)


class ClientHTTPFeaturesTest(unittest.TestCase):
    setUpClass = classmethod(fixture.ClientTest.setUpClass.__func__)
    tearDownClass = classmethod(fixture.ClientTest.tearDownClass.__func__)
    setUp = fixture.ClientTest.setUp
    def test_batch_events_over_actual_http(self):
        Script.replies = [(200, stream(START, RESULT, END).getvalue())]
        self.assertEqual(list(self.kto.batch_events([CALL])), [START, RESULT, END])
        self.assertEqual(Script.seen[0]["headers"]["authorization"], "Bearer user-token")
        self.assertEqual(Script.seen[0]["body"], {"calls": [CALL]})

    def test_prefetch_uses_actual_user_context_and_precise_parser(self):
        Script.replies = [reply({"tools": [CANDIDATE]})]
        self.assertEqual(self.kto.prefetch_tools(["echo"]), [CANDIDATE])
        self.assertEqual(Script.seen[0]["headers"]["authorization"], "Bearer user-token")
        Script.replies = [(200, b'{"tools":[{"tool_id":"x","name":"x","description":"x","version":"1","input_schema":{"type":"object","minimum":0.123456789012345678901}}]}')]
        with self.assertRaisesRegex(k.KTOError, "lossy"):
            self.kto.prefetch_tools(["echo"])
        Script.replies = [(200, b"x" * 65537), reply([], 403)]
        with self.assertRaisesRegex(k.KTOError, "result_too_large"):
            self.kto.prefetch_tools(["echo"])
        with self.assertRaisesRegex(k.KTOError, "403: tool call failed"):
            self.kto.prefetch_tools(["echo"])

    def test_durable_invocation_reuses_the_key_and_reads_receipts(self):
        receipt = "a" * 64
        key = self.kto.new_idempotency_key()
        self.assertRegex(key, r"^[0-9]+\.[A-Za-z0-9_-]{43}$")
        self.assertNotEqual(key, self.kto.new_idempotency_key())
        Script.replies = [reply({"id": receipt, "state": "completed", "result": {"ok": True}}), reply({"id": receipt, "state": "pending"}, 202), reply({"id": receipt, "state": "completed"}), reply({"id": receipt, "state": "running"})]
        self.assertEqual(self.kto.invoke_durable("echo", "1", {"message": "hi"}, key)["state"], "completed")
        sent = Script.seen[0]
        self.assertEqual((sent["method"], sent["path"], sent["headers"]["idempotency-key"], sent["headers"]["authorization"]), ("POST", "/v1/invocations", key, "Bearer user-token"))
        self.assertEqual(sent["body"], {"tool_id": "echo", "version": "1", "arguments": {"message": "hi"}})
        self.assertEqual(self.kto.invoke_durable("echo", "1", {"message": "hi"}, key)["state"], "pending")
        self.assertEqual(self.kto.invocation(receipt)["state"], "completed")
        self.assertEqual(self.kto.resume_invocation(receipt)["state"], "running")
        self.assertEqual([(s["method"], s["path"]) for s in Script.seen[2:]], [("GET", "/v1/invocations/" + receipt), ("POST", "/v1/invocations/" + receipt + "/resume")])
        self.assertNotIn("idempotency-key", Script.seen[2]["headers"])
        for args in (("echo", "1", {}, "nodot"), ("echo", "1", {}, "1." + "x" * 21), ("echo", "1", {}, None), ("", "1", {}, key), ("echo", "1", [], key)):
            with self.assertRaises(k.KTOError):
                self.kto.invoke_durable(*args)
        for bad in ("../x", "A" * 64, None):
            with self.assertRaises(k.KTOError):
                self.kto.invocation(bad)
        Script.replies = [reply({"error_code": "conflict"}, 409)]
        with self.assertRaisesRegex(k.KTOError, "409"):
            self.kto.invoke_durable("echo", "1", {"message": "changed"}, key)

    def test_execute_switches_to_receipts_on_a_durable_coordinator(self):
        receipt = "b" * 64
        execute = {"tool_id": "echo", "version": "1", "arguments": {"message": "hi"}}
        Script.replies = [reply({"code": "inbox_request_unavailable"}, 404), reply({"id": receipt, "state": "completed", "result": {"ok": 1}}), reply({"id": receipt, "state": "completed", "result": {"ok": 2}})]
        self.assertEqual(self.kto.call("tool_orchestrator_execute_tool", execute), {"result": {"ok": 1}})
        self.assertTrue(self.kto.durable)
        self.assertEqual(self.kto.call("tool_orchestrator_execute_tool", execute), {"result": {"ok": 2}})
        self.assertEqual([s["path"] for s in Script.seen], ["/v1/execute", "/v1/invocations", "/v1/invocations"])
        self.assertNotEqual(Script.seen[1]["headers"]["idempotency-key"], Script.seen[2]["headers"]["idempotency-key"])

    def test_execute_stays_direct_on_an_ordinary_server(self):
        execute = {"tool_id": "echo", "version": "1", "arguments": {}}
        Script.replies = [reply({"result": {"ok": True}}), reply({"code": "forbidden", "message": "denied"}, 403)]
        self.assertEqual(self.kto.call("tool_orchestrator_execute_tool", execute), {"result": {"ok": True}})
        with self.assertRaisesRegex(k.KTOError, "forbidden"):
            self.kto.call("tool_orchestrator_execute_tool", execute)
        self.assertIsNone(self.kto.durable)
        self.kto.durable = False
        Script.replies = [reply({"code": "inbox_request_unavailable"}, 404)]
        with self.assertRaisesRegex(k.KTOError, "inbox_request_unavailable"):
            self.kto.call("tool_orchestrator_execute_tool", execute)

    def test_redirect_is_not_followed_with_bearer(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading
        seen = []
        class Redirect(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass
            def do_POST(self):
                seen.append(self.path)
                self.send_response(302)
                self.send_header("Location", self.server.destination)
                self.send_header("Content-Length", "0")
                self.end_headers()
        server = ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
        server.destination = self.url + "must-not-receive-token"
        thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
        try:
            client = k.KTOClient("http://127.0.0.1:%d" % server.server_address[1], "token")
            with self.assertRaisesRegex(k.KTOError, "302"):
                client.call("tool_orchestrator_execute_tool", {})
            self.assertEqual(seen, ["/v1/execute"])
            self.assertEqual(Script.seen, [])
        finally:
            server.shutdown(); server.server_close(); thread.join()
