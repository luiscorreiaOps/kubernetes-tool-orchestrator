"""Unit tests for kto_client.py against a scripted local HTTP server (no network)."""
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

import kto_client
from kto_client import KTOClient, KTOError

META_TOOLS = [{"name": "tool_orchestrator_search_tools", "description": "Search", "inputSchema": {"type": "object"}}]


class Script(BaseHTTPRequestHandler):
    """Answers with the next scripted (status, body bytes) and records each request."""

    replies = []
    seen = []

    def log_message(self, *_args):
        pass

    def _answer(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length)) if length else None
        Script.seen.append({"method": self.command, "path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body})
        status, raw = Script.replies.pop(0)
        self.send_response(status)
        if self.path == "/v1/execute-batch/events":
            self.send_header("Content-Type", "application/x-ndjson")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    do_GET = _answer
    do_POST = _answer


def reply(value, status=200):
    return status, json.dumps(value).encode()


class ClientTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Script)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.url = "http://127.0.0.1:%d/" % cls.server.server_address[1]

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        Script.replies = []
        Script.seen = []
        self.kto = KTOClient(self.url, "user-token", agent_id="sales", session_id="chat-1")

    def test_headers_carry_token_agent_and_session(self):
        Script.replies = [reply({"tools": []})]
        self.kto.call("tool_orchestrator_search_tools", {"query": "refunds"})
        headers = Script.seen[0]["headers"]
        self.assertEqual(headers["authorization"], "Bearer user-token")
        self.assertEqual(headers["x-product-agent-id"], "sales")
        self.assertEqual(headers["x-chat-session-id"], "chat-1")
        self.assertEqual(Script.seen[0]["path"], "/v1/search")

    def test_optional_headers_are_omitted(self):
        self.assertNotIn("X-Product-Agent-ID", KTOClient(self.url, "t").headers)
        self.assertNotIn("X-Chat-Session-ID", KTOClient(self.url, "t").headers)

    def test_meta_tools_are_runtime_neutral(self):
        Script.replies = [reply({"jsonrpc": "2.0", "id": 1, "result": {"tools": META_TOOLS}})]
        self.assertEqual(self.kto.meta_tools(), [{"name": "tool_orchestrator_search_tools", "description": "Search", "input_schema": {"type": "object"}}])
        self.assertEqual(Script.seen[0]["body"], {"jsonrpc": "2.0", "id": 1, "method": "tools/list"})

    def test_routes(self):
        Script.replies = [reply({"ok": 1}), reply({"ok": 2})]
        self.assertEqual(self.kto.call("tool_orchestrator_execute_tool", {"tool_id": "x"}), {"ok": 1})
        self.assertEqual(self.kto.call("tool_orchestrator_read_result", {"result_ref": "r"}), {"ok": 2})
        self.assertEqual([s["path"] for s in Script.seen], ["/v1/execute", "/v1/results/read"])

    def test_pulse_meta_tool(self):
        Script.replies = [reply({"result": {"content": [{"type": "text", "text": json.dumps({"state": "up"})}]}})]
        self.assertEqual(self.kto.call("tool_orchestrator_pulse", {"group": "chat"}), {"state": "up"})
        self.assertEqual(Script.seen[0]["body"]["params"], {"name": "tool_orchestrator_pulse", "arguments": {"group": "chat"}})

    def test_mcp_errors(self):
        Script.replies = [
            reply({"error": {"code": -32602, "message": "bad group", "data": {"code": "invalid_arguments"}}}),
            reply({"error": {"code": -32601, "message": "unknown"}}),
        ]
        with self.assertRaisesRegex(KTOError, "invalid_arguments: bad group"):
            self.kto.call("tool_orchestrator_pulse", {})
        with self.assertRaisesRegex(KTOError, "-32601: unknown"):
            self.kto.call("tool_orchestrator_pulse", {})

    def test_unknown_meta_tool(self):
        with self.assertRaisesRegex(KTOError, "unknown meta-tool other"):
            self.kto.call("other", {})

    def test_http_errors(self):
        Script.replies = [reply({"code": "forbidden", "message": "not bound"}, 403), (502, b"<html>"), (500, b"")]
        with self.assertRaisesRegex(KTOError, "forbidden: not bound"):
            self.kto.call("tool_orchestrator_execute_tool", {})
        with self.assertRaisesRegex(KTOError, "502: tool call failed"):
            self.kto.call("tool_orchestrator_execute_tool", {})
        with self.assertRaisesRegex(KTOError, "500: tool call failed"):
            self.kto.call("tool_orchestrator_execute_tool", {})

    def test_invalid_and_oversized_responses(self):
        Script.replies = [(200, b"not json"), (200, b"[1, 2]")]
        with self.assertRaisesRegex(KTOError, "bad_response"):
            self.kto.call("tool_orchestrator_execute_tool", {})
        with mock.patch.object(kto_client, "MAX_RESPONSE_BYTES", 4):
            with self.assertRaisesRegex(KTOError, "result_too_large"):
                self.kto.call("tool_orchestrator_execute_tool", {})

    def test_pulse_helpers(self):
        Script.replies = [reply({"resources": []}), reply({"resources": []}), reply({"recommended": "m1"}), reply({"accepted": 1}), reply({"accepted": 1})]
        self.kto.pulse()
        self.kto.pulse(group="chat")
        self.assertEqual(self.kto.recommend("chat"), {"recommended": "m1"})
        self.kto.report("m1", "ok", 12.7)
        self.assertEqual([s["path"] for s in Script.seen], ["/v1/pulse", "/v1/pulse?group=chat", "/v1/pulse/recommend?group=chat", "/v1/pulse/report"])
        self.assertEqual(Script.seen[3]["body"], {"samples": [{"resource_id": "m1", "outcome": "ok", "latency_ms": 12}]})
        Script.replies.insert(0, reply({"exhausted": False}))
        self.assertEqual(self.kto.budget(), {"exhausted": False})
        self.assertEqual(Script.seen[4]["path"], "/v1/budget")
        Script.seen.pop()
        self.kto.report("m1", "ok", 900, input_tokens=1200, output_tokens=300, cost_micros=4500)
        self.assertEqual(Script.seen[4]["body"], {"samples": [{"resource_id": "m1", "outcome": "ok", "latency_ms": 900, "input_tokens": 1200, "output_tokens": 300, "cost_micros": 4500}]})


if __name__ == "__main__":
    unittest.main()
