"""End-to-end test: DynamoDB Local + bridge + the real KTO binary.

From examples/registry-bridge (needs docker, Go and boto3):

    python3 -m unittest discover -s tests -p 'test_e2e.py'

Set KTO_BINARY to a prebuilt `tool-orchestrator` binary to skip `go build`.
Runs the aws backend against amazon/dynamodb-local (in-memory), with a fake MCP
discovery endpoint, a fake MCP gateway with a request interceptor (initialize
answers 2025-06-18, tools/call answers as text/event-stream) and a fake Lambda
invoker. No cloud account is used.
"""

import base64
import http.client
import io
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, HERE)
import bridge

DYNAMODB_IMAGE = "amazon/dynamodb-local:3.3.2"
OWNER, OTHER = "00u1owner0000example", "00u1other0000example"
OWNER_TOKEN, OTHER_TOKEN = "owner-" + secrets.token_hex(16), "other-" + secrets.token_hex(16)
SERVICE_TOKEN = "service-" + secrets.token_hex(16)
AGENT = "support-assistant"
SEARCH, CLOSE, KB, PUBLISHED, BADSIG = (str(uuid.uuid4()) for _ in range(5))
GATEWAY_NAME = re.compile(r"^[A-Za-z0-9.-]+___[A-Za-z0-9._-]+$")
TICKETS_TOOLS = {
    "mcp_id": "mcp-tickets",
    "version": "3",
    "items": [
        {"tool_name": "search", "display_name": "Search", "description": "Search tickets in the ticket tracker", "input_schema": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}, "schema_fingerprint": "f1a2b3c4d5e6f7a8b9"},
        {"tool_name": "get_ticket", "display_name": "Get ticket", "description": "Get one ticket by key", "input_schema": {"type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"]}, "schema_fingerprint": "0a1b2c3d4e5f"},
        {"tool_name": "delete_ticket", "description": "Not bound", "input_schema": {"type": "object"}},
    ],
}
ORDER_SCHEMA = {"type": "object", "properties": {"sku": {"type": "string", "example": "A-1"}, "quantity": {"type": "integer", "minimum": 1}}, "required": ["sku", "quantity"], "additionalProperties": False}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def available() -> str:
    if shutil.which("docker") is None:
        return "docker not found"
    try:
        subprocess.run(["docker", "info"], check=True, capture_output=True, timeout=20)
    except (OSError, subprocess.SubprocessError):
        return "docker daemon not reachable"
    if not os.environ.get("KTO_BINARY") and shutil.which("go") is None:
        return "go not found and KTO_BINARY unset"
    try:
        import boto3  # noqa: F401
    except ImportError:
        return "boto3 not installed"
    return ""


class Fakes(BaseHTTPRequestHandler):
    """Fake MCP discovery (GET /mcp/{id}/tools) and MCP gateway (POST/DELETE /gateway)."""

    calls: ClassVar[list] = []
    discovery_auth: ClassVar[list] = []

    def log_message(self, *_args):
        pass

    def _json(self, status, payload, headers=None):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/mcp/mcp-tickets/tools" and self.headers.get("Authorization") in ("Bearer " + OWNER_TOKEN, "Bearer " + OTHER_TOKEN):
            Fakes.discovery_auth.append(self.headers.get("Authorization"))
            self._json(200, TICKETS_TOOLS)
        else:
            self._json(404, {})

    def do_DELETE(self):
        self._json(200, {})

    def do_POST(self):
        if self.path != "/gateway":
            return self._json(404, {})
        token = self.headers.get("X-User-Token")
        if token not in (OWNER_TOKEN, OTHER_TOKEN) or self.headers.get("x-agent-id") != AGENT:
            return self._json(401, {"error": "interceptor rejected"})
        message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method = message.get("method")
        if method == "initialize":
            return self._json(200, {"jsonrpc": "2.0", "id": message["id"], "result": {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "fake-gateway", "version": "1"}}}, {"Mcp-Session-Id": "s-" + secrets.token_hex(4)})
        if method == "notifications/initialized":
            self.send_response(202)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return None
        if method != "tools/call":  # passthrough methods
            return self._json(200, {"jsonrpc": "2.0", "id": message.get("id"), "result": {}})
        name = message["params"]["name"]
        if not GATEWAY_NAME.match(name) or self.headers.get("MCP-Protocol-Version") != "2025-06-18":
            return self._json(400, {})
        Fakes.calls.append({"name": name, "arguments": message["params"]["arguments"], "user_token": token, "agent": self.headers.get("x-agent-id")})
        result = {"content": [{"type": "text", "text": f"ok {name}"}], "structuredContent": {"tool": name}, "isError": False}
        notification = json.dumps({"jsonrpc": "2.0", "method": "notifications/progress", "params": {"progress": 1}})
        response = json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": result})
        body = f"event: message\ndata: {notification}\n\nevent: message\ndata: {response}\n\n".encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        return None


class FakeLambda:
    """A boto3 Lambda client stand-in: the real LambdaInvoker encodes the call."""

    def __init__(self, invocations):
        self.invocations = invocations

    def invoke(self, **request):
        event = json.loads(request["Payload"])
        context = json.loads(base64.b64decode(request["ClientContext"]))
        self.invocations.append({"function": request["FunctionName"], "event": event, "client_context": context})
        body = json.dumps({"tool": context["custom"]["tool_name"], "echo": event}).encode()
        return {"StatusCode": 200, "Payload": io.BytesIO(body)}


SKIP_REASON = available()


@unittest.skipIf(SKIP_REASON, SKIP_REASON)
class EndToEndTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import boto3

        cls.tmp = tempfile.TemporaryDirectory()
        cls.processes = []
        cls.servers = []
        os.environ.update({"AWS_ACCESS_KEY_ID": "local", "AWS_SECRET_ACCESS_KEY": "local", "AWS_DEFAULT_REGION": "us-east-1", "E2E_OWNER_TOKEN": OWNER_TOKEN, "E2E_OTHER_TOKEN": OTHER_TOKEN})
        cls.container = subprocess.run(["docker", "run", "-d", "--rm", "-p", "127.0.0.1::8000", DYNAMODB_IMAGE, "-jar", "DynamoDBLocal.jar", "-inMemory"], check=True, capture_output=True, text=True).stdout.strip()
        try:
            port = subprocess.run(["docker", "port", cls.container, "8000/tcp"], check=True, capture_output=True, text=True).stdout.split(":")[-1].strip()
            cls.endpoint = f"http://127.0.0.1:{port}"
            cls.dynamodb = boto3.client("dynamodb", endpoint_url=cls.endpoint, region_name="us-east-1")
            cls.wait(lambda: cls.dynamodb.list_tables())
            cls.seed()
            cls.fakes = cls.serve(Fakes)
            cls.kto = os.environ.get("KTO_BINARY") or cls.build_kto()
            cls.token_file = cls.write("service-token", SERVICE_TOKEN)
            cls.invocations = []
            cls.gateway_bridge = cls.start_bridge({"mode": "gateway"})
            cls.function_bridge = cls.start_bridge({"mode": "function", "function": {"client_context": {"tool_name": "{gateway_tool_name}", "userSub": "{sub}"}}})
            gateway_target = {"mcp-gateway": {"kind": "mcp", "url": f"http://127.0.0.1:{cls.fakes}/gateway", "credential_headers": ["X-User-Token"]}}
            cls.kto_gateway = cls.start_kto(cls.gateway_bridge, gateway_target, credentials=True)
            function_target = {"function-tools": {"kind": "http", "url": f"http://127.0.0.1:{cls.function_bridge}/execute"}}
            cls.kto_function = cls.start_kto(cls.function_bridge, function_target, credentials=False)
        except BaseException:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls):
        for process in cls.processes:
            process.terminate()
            process.wait(timeout=10)
        for server in cls.servers:
            server.shutdown()
            server.server_close()
        subprocess.run(["docker", "rm", "-f", cls.container], capture_output=True, check=False)
        cls.tmp.cleanup()

    # ---- setup helpers ----------------------------------------------------------

    @staticmethod
    def wait(check, timeout=60):
        deadline = time.monotonic() + timeout
        while True:
            try:
                return check()
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.3)

    @classmethod
    def write(cls, name, content):
        path = os.path.join(cls.tmp.name, name)
        with open(path, "w") as handle:
            handle.write(content)
        os.chmod(path, 0o600)
        return path

    @classmethod
    def build_kto(cls):
        out = os.path.join(cls.tmp.name, "tool-orchestrator")
        subprocess.run(["go", "build", "-o", out, "./cmd/tool-orchestrator"], cwd=REPO, check=True)
        return out

    @classmethod
    def serve(cls, handler):
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        cls.servers.append(server)
        return server.server_address[1]

    @classmethod
    def put(cls, table, item):
        from boto3.dynamodb.types import TypeSerializer

        serializer = TypeSerializer()
        cls.dynamodb.put_item(TableName=table, Item={k: serializer.serialize(v) for k, v in item.items()})

    @classmethod
    def seed(cls):
        def table(name, keys, gsi=None):
            attributes = {k for k, _ in keys} | ({k for k, _ in gsi[1]} if gsi else set())
            request = {
                "TableName": name,
                "KeySchema": [{"AttributeName": k, "KeyType": t} for k, t in keys],
                "AttributeDefinitions": [{"AttributeName": a, "AttributeType": "S"} for a in sorted(attributes)],
                "BillingMode": "PAY_PER_REQUEST",
            }
            if gsi:
                request["GlobalSecondaryIndexes"] = [{"IndexName": gsi[0], "KeySchema": [{"AttributeName": k, "KeyType": t} for k, t in gsi[1]], "Projection": {"ProjectionType": "ALL"}}]
            cls.dynamodb.create_table(**request)

        table("tools", [("tool_id", "HASH")], ("name-index", [("name", "HASH")]))
        table("agents", [("id", "HASH")], ("name-index", [("name", "HASH")]))
        table("user-mcp", [("id", "HASH")])
        table("tool-access", [("PK", "HASH"), ("SK", "RANGE")], ("resource-index", [("GSI1PK", "HASH"), ("GSI1SK", "RANGE")]))

        def tool(tool_id, name, signature, active=True, description=None):
            cls.put("tools", {"tool_id": tool_id, "name": name, "display_name": name, "description": description or f"{name} tool", "function_signature": signature, "requires_credentials": False, "credential_schema": {"type": "object"}, "is_active": active})

        tool(SEARCH, "tickets.search", "tickets.search(query: str) -> list", description="Search support tickets with a query")
        tool(CLOSE, "tickets.close", "tickets.close(key: str) -> dict", active=False)
        tool(KB, "kb.search", "kb.search(text: str) -> list")
        tool(PUBLISHED, "orders.lookup", "orders.lookup(order_id: str) -> dict", description="Look up an order by its ID")
        tool(BADSIG, "reports.run", "reports.run(*args) -> dict")
        cls.put(
            "agents",
            {
                "id": AGENT,
                "name": AGENT,
                "tool_ids": [SEARCH, CLOSE, KB, BADSIG],
                "mcp_bindings": [
                    {"mcp_id": "mcp-tickets", "tool_names": ["search", "get_ticket"], "version": "3", "state": "ready"},
                    {"mcp_id": "mcp-wiki", "tool_names": ["lookup"], "version": "1", "state": "installing"},
                    {"mcp_id": "orders-api", "tool_names": ["create_order", "lookup_order"]},
                ],
            },
        )
        cls.put(
            "user-mcp",
            {
                "id": "orders-api",
                "owner": OWNER,
                "visibility": "private",
                "operations": [
                    {"tool_name": "create_order", "description": "Create an order for a SKU", "input_schema": ORDER_SCHEMA},
                    {"tool_name": "lookup_order", "description": "Look up an order", "input_schema": {"type": "object"}, "published_tool_id": PUBLISHED},
                ],
            },
        )

        def grant(principal, name):
            cls.put("tool-access", {"PK": principal, "SK": f"RES#{name}", "GSI1PK": f"RES#{name}", "GSI1SK": principal})

        for name in ("http-tools___tickets.search", "http-tools___tickets.close", "http-tools___reports.run", "mcp-wiki___lookup"):
            grant(f"USER#{OWNER}", name)
            grant(f"AGENT#{AGENT}", name)
        for name in ("mcp-tickets___search", "mcp-tickets___get_ticket"):
            grant("ROLE#support", name)
            grant(f"AGENT#{AGENT}", name)
        grant(f"AGENT#{AGENT}", "http-tools___kb.search")  # agent row only: denied
        grant("PUBLIC#all", "http-tools___orders.lookup")

    @classmethod
    def start_bridge(cls, execution):
        config = bridge.load_config(
            {
                "tenant_id": "default",
                "runtime_proof": {
                    "mode": "static",
                    "identities": [
                        {"token_env": "E2E_OWNER_TOKEN", "tenant_id": "default", "actor_id": OWNER, "chat_session_id": "chat-1", "groups": ["support"]},
                        {"token_env": "E2E_OTHER_TOKEN", "tenant_id": "default", "actor_id": OTHER, "chat_session_id": "chat-1", "groups": []},
                    ],
                },
                "aws": {"region": "us-east-1", "endpoint_url": cls.endpoint},
                "tables": {"user_mcp": {"name": "user-mcp"}},
                "discovery": {"base_url": f"http://127.0.0.1:{cls.fakes}", "allow_http": True},
                "access": {"cache_seconds": 0},
                "cache": {"tool_seconds": 0},
                "execution": execution,
            }
        )

        lam = bridge.load_backend("aws").LambdaInvoker(FakeLambda(cls.invocations))
        server = bridge.BridgeServer(("127.0.0.1", 0), bridge.build_bridge(config, invoker=lam), bridge.SecretFile(cls.token_file))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        cls.servers.append(server)
        return server.server_address[1]

    @classmethod
    def start_kto(cls, bridge_port, targets, credentials):
        port = free_port()
        provider = {"kind": "http", "endpoint": f"http://127.0.0.1:{bridge_port}", "token_file": cls.token_file}
        config = {
            "mode": "tool-api",
            "listen": f"127.0.0.1:{port}",
            "concurrency": 4,
            "queue_size": 8,
            "timeout_seconds": 30,
            "auth": {
                "kind": "env",
                "identities": [
                    {"token_env": "E2E_OWNER_TOKEN", "subject": {"tenant_id": "default", "actor_id": OWNER, "agent_id": AGENT, "session_id": "chat-1"}},
                    {"token_env": "E2E_OTHER_TOKEN", "subject": {"tenant_id": "default", "actor_id": OTHER, "agent_id": AGENT, "session_id": "chat-2"}},
                ],
            },
            "registry": provider,
            "targets": targets,
        }
        if credentials:
            config["credentials"] = provider
        path = cls.write(f"kto-{port}.json", json.dumps(config))
        process = subprocess.Popen([cls.kto, path], env=dict(os.environ), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        cls.processes.append(process)
        cls.wait(lambda: cls.request(port, "GET", "/healthz", token=None)[0] == 200 or (_ for _ in ()).throw(OSError()), timeout=30)
        return port

    @staticmethod
    def request(port, method, path, body=None, token=OWNER_TOKEN):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=40)
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        connection.request(method, path, body=json.dumps(body) if body is not None else None, headers=headers)
        response = connection.getresponse()
        data = response.read()
        connection.close()
        return response.status, (json.loads(data) if data else None)

    def catalog(self, port, token=OWNER_TOKEN):
        status, body = self.request(port, "GET", "/v1/catalog", token=token)
        self.assertEqual(status, 200, body)
        return {t["tool_id"]: t for t in body["tools"]}

    def search(self, port, query, token=OWNER_TOKEN):
        status, body = self.request(port, "POST", "/v1/search", {"query": query, "limit": 5}, token=token)
        self.assertEqual(status, 200, body)
        return {t["tool_id"]: t for t in body["tools"]}

    def execute(self, port, tool_id, arguments, token=OWNER_TOKEN, version=None):
        if version is None:
            version = self.catalog(port, token)[tool_id]["version"]
        return self.request(port, "POST", "/v1/execute", {"tool_id": tool_id, "version": version, "arguments": arguments}, token=token)

    # ---- tests ---------------------------------------------------------------

    def test_01_catalog_filters_binding_access_state_and_ownership(self):
        expected = {SEARCH, "mcp:mcp-tickets:search", "mcp:mcp-tickets:get_ticket", PUBLISHED, "mcp:orders-api:create_order"}
        for port in (self.kto_gateway, self.kto_function):
            catalog = self.catalog(port)
            # Not served: inactive (CLOSE), agent-only access row (KB), quarantined
            # signature (BADSIG), non-ready binding (mcp-wiki), unbound discovery tool,
            # and the published operation's private entry (served once as PUBLISHED).
            self.assertEqual(set(catalog), expected)
            self.assertEqual(catalog["mcp:mcp-tickets:search"]["version"], "3+f1a2b3c4d5e6f7a8")
            self.assertEqual(catalog[SEARCH]["name"], "tickets.search")
        # Another user: no private server, no role grants; the public row remains.
        self.assertEqual(set(self.catalog(self.kto_gateway, OTHER_TOKEN)), {PUBLISHED})

    def test_02_search_returns_converted_and_stored_schemas(self):
        found = self.search(self.kto_gateway, "search support tickets query")
        self.assertEqual(found[SEARCH]["input_schema"], {"type": "object", "properties": {"query": {"type": "string"}}, "additionalProperties": False, "required": ["query"]})
        self.assertEqual(found["mcp:mcp-tickets:search"]["input_schema"]["required"], ["query"])
        owned = self.search(self.kto_gateway, "create order sku")
        self.assertEqual(owned["mcp:orders-api:create_order"]["input_schema"], ORDER_SCHEMA)
        self.assertNotIn("mcp:orders-api:create_order", self.search(self.kto_gateway, "create order sku", token=OTHER_TOKEN))

    def test_03_gateway_execution(self):
        Fakes.calls.clear()
        cases = [(SEARCH, {"query": "status = open"}, "http-tools___tickets.search"), ("mcp:mcp-tickets:get_ticket", {"key": "SUP-1"}, "mcp-tickets___get_ticket"), ("mcp:orders-api:create_order", {"sku": "A-1", "quantity": 2}, "orders-api___create_order"), (PUBLISHED, {"order_id": "o-1"}, "http-tools___orders.lookup")]
        for tool_id, arguments, name in cases:
            status, body = self.execute(self.kto_gateway, tool_id, arguments)
            self.assertEqual(status, 200, body)
            self.assertEqual(body["result"]["structuredContent"], {"tool": name})
        self.assertEqual([c["name"] for c in Fakes.calls], [c[2] for c in cases])
        for call, case in zip(Fakes.calls, cases):
            self.assertEqual((call["arguments"], call["user_token"], call["agent"]), (case[1], OWNER_TOKEN, AGENT))
        # KTO validates arguments against the served schema before any call.
        status, _ = self.execute(self.kto_gateway, "mcp:orders-api:create_order", {"sku": "A-1"})
        self.assertEqual(status, 400)

    def test_04_private_tool_denied_to_other_user(self):
        owner_version = self.catalog(self.kto_gateway)["mcp:orders-api:create_order"]["version"]
        status, body = self.execute(self.kto_gateway, "mcp:orders-api:create_order", {"sku": "A-1", "quantity": 1}, token=OTHER_TOKEN, version=owner_version)
        self.assertEqual(status, 403, body)

    def test_05_function_execution(self):
        self.invocations.clear()
        status, body = self.execute(self.kto_function, SEARCH, {"query": "x"})
        self.assertEqual(status, 200, body)
        self.assertEqual(body["result"], {"tool": "http-tools___tickets.search", "echo": {"query": "x"}})
        status, body = self.execute(self.kto_function, "mcp:mcp-tickets:search", {"query": "y"})
        self.assertEqual(status, 200, body)
        self.assertEqual(
            self.invocations,
            [
                {"function": "http-tools", "event": {"query": "x"}, "client_context": {"custom": {"tool_name": "http-tools___tickets.search", "userSub": OWNER}}},
                {"function": "mcp-tools", "event": {"query": "y"}, "client_context": {"custom": {"tool_name": "mcp-tickets___search", "userSub": OWNER}}},
            ],
        )

    def test_06_version_change_forces_rediscovery(self):
        old = self.catalog(self.kto_gateway)[SEARCH]["version"]
        self.dynamodb.update_item(TableName="tools", Key={"tool_id": {"S": SEARCH}}, UpdateExpression="SET description = :d", ExpressionAttributeValues={":d": {"S": "Search support tickets (v2)"}})
        try:
            status, body = self.execute(self.kto_gateway, SEARCH, {"query": "x"}, version=old)
            self.assertEqual(status, 409, body)
            self.assertIn("version_conflict", json.dumps(body))
            self.assertNotEqual(self.catalog(self.kto_gateway)[SEARCH]["version"], old)
        finally:
            self.dynamodb.update_item(TableName="tools", Key={"tool_id": {"S": SEARCH}}, UpdateExpression="SET description = :d", ExpressionAttributeValues={":d": {"S": "Search support tickets with a query"}})


if __name__ == "__main__":
    unittest.main()
