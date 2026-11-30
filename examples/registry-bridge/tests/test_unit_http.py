"""Unit tests of the I/O edges: the HTTP layer, MCP discovery over loopback
HTTP and main() (fakes only, no cloud calls). From
examples/registry-bridge:

    python3 -m unittest discover -s tests -p 'test_unit*.py'
"""

import contextlib
import http.client
import io
import json
import os
import runpy
import secrets
import socket
import tempfile
import threading
import time
import unittest
from unittest import mock

import botocore.exceptions
from support import Scripted, bridge, serve, stop
from test_unit import (
    OWNER,
    SEARCH_ID,
    TOKEN_OTHER,
    TOKEN_OWNER,
    FakeDiscovery,
    FakeDynamo,
    base_config,
    seed,
    subject,
)

SERVICE_TOKEN = "service-" + secrets.token_hex(16)
DISCOVERY_BODY = {"version": "3", "items": [{"tool_name": "search", "description": "Search", "input_schema": {"type": "object"}}, {"tool_name": "search"}, {"tool_name": ""}, "junk"]}


def quiet():
    return contextlib.redirect_stderr(io.StringIO())


class DiscoveryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = serve(Scripted)
        cls.base_url = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        stop(cls.server)

    def setUp(self):
        Scripted.routes = {"/mcp/mcp-tickets/tools": (200, {}, json.dumps(DISCOVERY_BODY).encode())}
        Scripted.seen = []
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def discovery(self, **changes):
        return bridge.Discovery(base_config(discovery={"base_url": self.base_url + "/", "allow_http": True, "cache_seconds": 60, **changes}))

    def failure(self, discovery, mcp_id="mcp-tickets", bearer="Bearer user"):
        with self.assertRaises(bridge.Denied) as caught:
            discovery.tools(mcp_id, "3", bearer)
        return caught.exception.status, caught.exception.code

    def test_user_bearer_and_cache(self):
        discovery = self.discovery()
        out = discovery.tools("mcp-tickets", "3", "Bearer user")
        self.assertEqual(out["version"], "3")
        self.assertEqual(out["items"], {"search": {"tool_name": "search", "display_name": None, "description": "Search", "input_schema": {"type": "object"}, "schema_fingerprint": None}})
        self.assertIs(discovery.tools("mcp-tickets", "3", "Bearer user"), out)
        self.assertEqual(Scripted.seen, [("/mcp/mcp-tickets/tools", "Bearer user")])
        Scripted.routes["/mcp/mcp-tickets/tools"] = (200, {}, b'{"version":"3","items":[]}')
        self.assertEqual(discovery.tools("mcp-tickets", "3", "Bearer other")["items"], {})
        self.assertEqual(len(Scripted.seen), 2)
        self.assertEqual(self.failure(discovery, bearer=""), (401, "runtime_proof_required"))
        self.assertEqual(self.failure(discovery, "mcp-other", bearer=""), (401, "runtime_proof_required"))

    def test_server_ids_are_quoted(self):
        Scripted.routes = {"/mcp/a%2Fb/tools": (200, {}, json.dumps(DISCOVERY_BODY).encode())}
        self.assertIn("search", self.discovery().tools("a/b", "3", "Bearer user")["items"])

    def test_service_token(self):
        token_file = os.path.join(self.tmp.name, "token")
        discovery = self.discovery(auth="service", service_token_file=token_file)
        self.assertEqual(self.failure(discovery), (503, "discovery_service_token_missing"))
        with open(token_file, "w") as handle:
            handle.write(SERVICE_TOKEN)
        self.assertIn("search", discovery.tools("mcp-tickets", "3", "")["items"])
        self.assertEqual(Scripted.seen[-1][1], "Bearer " + SERVICE_TOKEN)
        self.assertEqual(self.failure(self.discovery(auth="service")), (503, "discovery_service_token_missing"))

    def test_http_failures(self):
        too_large = b" " * (bridge.MAX_DISCOVERY_RESPONSE_BYTES + 1)
        cases = [
            ((401, {}, b"{}"), (403, "discovery_denied")),
            ((403, {}, b"{}"), (403, "discovery_denied")),
            ((500, {}, b"{}"), (503, "discovery_unavailable")),
            ((302, {"Location": "http://example.invalid/"}, b"{}"), (503, "discovery_unavailable")),
            ((203, {}, b"{}"), (503, "discovery_unavailable")),
            ((200, {}, too_large), (503, "discovery_response_too_large")),
            ((200, {}, b"{not json"), (503, "discovery_invalid_response")),
            ((200, {}, b"[]"), (503, "discovery_invalid_response")),
            ((200, {}, b'{"items": {}}'), (503, "discovery_invalid_response")),
        ]
        for answer, expected in cases:
            Scripted.routes = {"/mcp/mcp-tickets/tools": answer}
            with self.subTest(status=answer[0], body=answer[2][:20]):
                self.assertEqual(self.failure(self.discovery()), expected)

    def test_unreachable(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        discovery = bridge.Discovery(base_config(discovery={"base_url": f"http://127.0.0.1:{port}", "allow_http": True, "timeout_seconds": 1}))
        self.assertEqual(self.failure(discovery), (503, "discovery_unavailable"))


class HTTPTest(unittest.TestCase):
    """The bridge behind its HTTP server, with fake DynamoDB, discovery and Lambda."""

    @classmethod
    def setUpClass(cls):
        os.environ.update({"UNIT_TOKEN_OWNER": TOKEN_OWNER, "UNIT_TOKEN_OTHER": TOKEN_OTHER})
        cls.tmp = tempfile.TemporaryDirectory()
        cls.token_file = os.path.join(cls.tmp.name, "token")
        with open(cls.token_file, "w") as handle:
            handle.write(SERVICE_TOKEN)
        cls.dynamo = FakeDynamo()
        cls.calls = []

        def invoker(function, payload, context):
            cls.calls.append(function["name"])
            return 200, None, b'{"ok": true}'

        config = base_config(execution={"mode": "function"})
        cls.server = bridge.BridgeServer(("127.0.0.1", 0), bridge.Bridge(config, cls.dynamo, FakeDiscovery(), invoker), bridge.SecretFile(cls.token_file))
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        stop(cls.server)
        cls.server.bridge.pool.shutdown()
        cls.tmp.cleanup()

    def test_request_read_deadline(self):
        with mock.patch.object(bridge.Handler, "timeout", 0.15):
            with socket.create_connection(self.server.server_address, timeout=2) as connection:
                headers = ("POST /bindings HTTP/1.0\r\nContent-Type: application/json\r\n"
                           "Content-Length: 5\r\nAuthorization: Bearer " + SERVICE_TOKEN + "\r\n\r\n")
                connection.sendall(headers.encode() + b"{}")
                with connection.makefile("rb") as response:
                    self.assertIn(b"400", response.readline())
        health = http.client.HTTPConnection(*self.server.server_address, timeout=2)
        try:
            health.request("GET", "/healthz")
            self.assertEqual(health.getresponse().status, 200)
        finally:
            health.close()

    def setUp(self):
        seed(self.dynamo)

    def call(self, path, body=None, method="POST", headers=None, raw=None, service=SERVICE_TOKEN):
        connection = http.client.HTTPConnection(*self.server.server_address, timeout=5)
        sent = {"Content-Type": "application/json"}
        if service:
            sent["Authorization"] = "Bearer " + service
        sent.update(headers or {})
        payload = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        with quiet():
            connection.request(method, path, body=payload, headers=sent)
            response = connection.getresponse()
            data = response.read()
        connection.close()
        return response.status, (json.loads(data) if data else None)

    def test_healthz(self):
        self.assertEqual(self.call("/healthz", method="GET", service=None), (200, {"status": "ok"}))
        self.assertEqual(self.call("/healthz?probe=1", {}), (405, {"error": "method_not_allowed"}))

    def test_routing(self):
        self.assertEqual(self.call("/unknown", {}), (404, {"error": "not_found"}))
        for method in ("GET", "PUT", "PATCH", "DELETE"):
            with self.subTest(method=method):
                self.assertEqual(self.call("/bindings", subject(), method=method), (405, {"error": "method_not_allowed"}))
        self.assertEqual(self.call("/execute", method="GET"), (405, {"error": "method_not_allowed"}))

    def test_service_token(self):
        self.assertEqual(self.call("/bindings", subject(), service=None), (401, {"error": "service_token_rejected"}))
        self.assertEqual(self.call("/bindings", subject(), service="wrong-" + SERVICE_TOKEN), (401, {"error": "service_token_rejected"}))

    def test_body_validation(self):
        cases = [
            ({"headers": {"Content-Type": "text/plain"}}, (415, "json_required")),
            ({"headers": {"Content-Length": "many"}, "raw": b"{}"}, (411, "length_required")),
            ({"raw": b" " * (bridge.MAX_BODY_BYTES + 1)}, (413, "body_too_large")),
            ({"raw": b"{not json"}, (400, "invalid_json")),
            ({"raw": b"\xff"}, (400, "invalid_json")),
            ({"body": ["list"]}, (400, "invalid_json")),
        ]
        for kwargs, (status, code) in cases:
            with self.subTest(code=code):
                self.assertEqual(self.call("/bindings", **kwargs), (status, {"error": code}))

    def test_provider_endpoints(self):
        proof = {"X-Runtime-Authorization": "Bearer " + TOKEN_OWNER}
        status, body = self.call("/identity", {"requested_agent_id": "support-assistant", "requested_session_id": "chat-1"}, headers=proof)
        self.assertEqual((status, body), (200, subject()))
        status, body = self.call("/bindings", subject(), headers=proof)
        self.assertEqual(status, 200)
        self.assertIn({"tool_id": SEARCH_ID, "remote_name": "http-tools___tickets.search"}, body["tools"])
        status, definition = self.call("/definition", {"subject": subject(), "tool_id": SEARCH_ID})
        self.assertEqual((status, definition["target"]), (200, "function-tools"))
        status, metadata = self.call("/metadata", {"subject": subject(), "tool_ids": [SEARCH_ID]})
        self.assertEqual(metadata, [{k: definition[k] for k in ("tool_id", "name", "description", "version")}])
        context = {"subject": subject(), "tool_id": SEARCH_ID, "tool_version": definition["version"], "target_ref": "function-tools", "remote_name": definition["remote_name"], "effect": "read", "arguments": {}, "delegation": None}
        self.assertEqual(self.call("/authorize", context, headers=proof), (200, {"allowed": True}))
        self.assertEqual(self.call("/credential", context, headers=proof), (404, {"error": "not_found"}))  # function network mode issues none

    def test_execute(self):
        headers = {"X-Tenant-ID": "default", "X-Actor-ID": OWNER, "X-Agent-ID": "support-assistant", "X-Session-ID": "chat-1"}
        body = {"name": "http-tools___tickets.search", "arguments": {"query": "x"}}
        self.assertEqual(self.call("/execute", body, headers=headers, service=None), (200, {"ok": True}))
        self.assertEqual(self.calls[-1], "http-tools")
        big = {"name": "http-tools___tickets.search", "arguments": {"query": "x" * bridge.MAX_BODY_BYTES}}
        self.assertEqual(self.call("/execute", big, headers=headers, service=None), (200, {"ok": True}))  # the execute envelope is larger

    def test_errors_hide_details(self):
        for error, status in ((RuntimeError("secret detail"), 500), (botocore.exceptions.EndpointConnectionError(endpoint_url="http://dynamodb"), 503)):
            with self.subTest(error=type(error).__name__), mock.patch.object(self.dynamo, "get", side_effect=error), quiet() as err:
                connection = http.client.HTTPConnection(*self.server.server_address, timeout=5)
                connection.request("POST", "/bindings", body=json.dumps(subject()), headers={"Content-Type": "application/json", "Authorization": "Bearer " + SERVICE_TOKEN})
                response = connection.getresponse()
                self.assertEqual((response.status, json.loads(response.read())), (status, {"error": "internal"}))
                connection.close()
            self.assertIn('"event": "internal_error"', err.getvalue())
            self.assertNotIn("secret detail", err.getvalue())

    def test_inflight_limit(self):
        server = bridge.BridgeServer(("127.0.0.1", 0), self.server.bridge, bridge.SecretFile(self.token_file), max_inflight=1)
        try:
            self.assertTrue(server._slots.acquire(blocking=False))
            ours, theirs = socket.socketpair()
            with theirs:
                server.process_request(ours, ("127.0.0.1", 0))
                self.assertTrue(theirs.recv(128).startswith(b"HTTP/1.0 503 Service Unavailable"))
            server._slots.release()
        finally:
            server.server_close()


    def test_rate_limit_answers_429_with_retry_after(self):
        server = bridge.BridgeServer(("127.0.0.1", 0), self.server.bridge, bridge.SecretFile(self.token_file), rate_limiter=bridge.ClientRateLimiter(0.01, 1))
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            statuses = []
            for path in ("/missing", "/execute", "/healthz"):
                connection = http.client.HTTPConnection(*server.server_address, timeout=5)
                connection.request("GET", path)
                response = connection.getresponse()
                statuses.append((response.status, response.getheader("Retry-After")))
                connection.close()
            self.assertEqual(statuses, [(404, None), (429, "100"), (200, None)])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(10)


class RateLimiterTest(unittest.TestCase):
    def test_bucket_refills_isolates_and_stays_bounded(self):
        now = [100.0]
        limiter = bridge.ClientRateLimiter(1, 2, max_clients=2, clock=lambda: now[0])
        self.assertEqual((limiter.take("a"), limiter.take("a")), (0, 0))
        self.assertAlmostEqual(limiter.take("a"), 1.0)
        self.assertEqual(limiter.take("b"), 0)
        limiter.take("c")
        self.assertEqual(len(limiter), 2)
        self.assertGreater(limiter.take("a"), 0)
        now[0] += 10
        self.assertEqual(limiter.take("d"), 0)
        self.assertEqual(len(limiter), 1)

    def test_bounded_env(self):
        with mock.patch.dict(os.environ, {"X_LIMIT": "4"}):
            self.assertEqual(bridge.bounded_env("X_LIMIT", 1, 4), 4)
        with mock.patch.dict(os.environ, {"X_LIMIT": "5"}), self.assertRaises(ValueError):
            bridge.bounded_env("X_LIMIT", 1, 4)


class MainTest(unittest.TestCase):
    def test_requires_configuration(self):
        with mock.patch.dict(os.environ, {"BRIDGE_CONFIG": "", "BRIDGE_TOKEN_FILE": ""}), quiet() as err:
            self.assertEqual(bridge.main(), 2)
            with self.assertRaises(SystemExit) as caught:
                runpy.run_path(bridge.__file__, run_name="__main__")
        self.assertEqual(caught.exception.code, 2)
        self.assertIn("BRIDGE_CONFIG", err.getvalue())

    def test_serves_until_signal(self):
        with tempfile.TemporaryDirectory() as tmp:
            config_file, token_file = os.path.join(tmp, "config.json"), os.path.join(tmp, "token")
            with open(config_file, "w") as handle:
                json.dump({"tenant_id": "default", "runtime_proof": {"mode": "static"}, "aws": {"region": "us-east-1"}, "discovery": {"base_url": "https://discovery.example"}}, handle)
            with open(token_file, "w") as handle:
                handle.write(SERVICE_TOKEN)
            servers, real = [], bridge.BridgeServer

            def make_server(*args):
                servers.append(real(*args))
                return servers[-1]

            env = {"BRIDGE_CONFIG": config_file, "BRIDGE_TOKEN_FILE": token_file, "BRIDGE_LISTEN": "127.0.0.1:0", "BRIDGE_MAX_INFLIGHT": "3"}
            result = []
            with mock.patch.dict(os.environ, env), mock.patch.object(bridge, "BridgeServer", side_effect=make_server), mock.patch.object(bridge.signal, "signal") as register, quiet() as err:
                thread = threading.Thread(target=lambda: result.append(bridge.main()))
                thread.start()
                deadline = time.monotonic() + 10
                while register.call_count < 2 and time.monotonic() < deadline:
                    time.sleep(0.01)
                connection = http.client.HTTPConnection(*servers[0].server_address, timeout=5)
                connection.request("GET", "/healthz")
                self.assertEqual(connection.getresponse().status, 200)
                connection.close()
                handlers = {call.args[0]: call.args[1] for call in register.call_args_list}
                self.assertEqual(set(handlers), {bridge.signal.SIGTERM, bridge.signal.SIGINT})
                handlers[bridge.signal.SIGINT](bridge.signal.SIGINT, None)
                thread.join(10)
            self.assertEqual(result, [0])
            self.assertIn('"event": "stopped"', err.getvalue())
            self.assertIn('"execution": "gateway"', err.getvalue())
            self.assertEqual(servers[0]._slots._initial_value, 3)


if __name__ == "__main__":
    unittest.main()
