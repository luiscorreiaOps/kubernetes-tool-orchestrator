"""Unit tests of the Azure backend: Cosmos DB store over fake container
proxies and the Azure Functions invoker against a loopback HTTP server (no
Azure calls, the Azure SDKs need not be installed). From examples/registry-bridge:

    python3 -m unittest discover -s tests -p 'test_unit*.py'
"""

import contextlib
import io
import json
import os
import secrets
import sys
import tempfile
import types
import unittest
import urllib.error
from http.server import BaseHTTPRequestHandler
from typing import ClassVar
from unittest import mock

from support import bridge, serve, stop
from test_unit import base_config

azure = bridge.load_backend("azure")
FUNCTION_KEY = "fk-" + secrets.token_hex(20)
ENTRA_TOKEN = "entra-" + secrets.token_hex(16)


def quiet():
    return contextlib.redirect_stderr(io.StringIO())


def azure_config(mode="gateway", functions=None, cosmos=None, **overrides):
    settings = {
        "cosmos": {"endpoint": "https://account.documents.example:443/", "database": "registry", **(cosmos or {})},
        "functions": {"auth": "entra", "scope": "api://tools/.default", "allow_http": True, **(functions or {})},
    }
    execution = {"mode": mode, "function": {"functions": {"http": {"name": "http-tools", "url": "http://127.0.0.1:9/api/http"}, "mcp": {"name": "mcp-tools", "url": "http://127.0.0.1:9/api/mcp"}}}}
    return base_config(backend="azure", azure=settings, execution=execution, **overrides)


class NotFound(Exception):
    status_code = 404


class Pages:
    """What `query_items(...).by_page()` returns: an iterator of pages with a continuation token."""

    def __init__(self, pages):
        self._pages = iter(pages)
        self._left = len(pages)
        self.continuation_token = None

    def __iter__(self):
        return self

    def __next__(self):
        page = next(self._pages)
        self._left -= 1
        self.continuation_token = "more" if self._left else None
        return iter(page)


class Paged(list):
    def __init__(self, pages):
        super().__init__(item for page in pages for item in page)
        self.pages = pages

    def by_page(self):
        return Pages(self.pages)


class FakeContainer:
    def __init__(self, items=None, pages=None, error=None):
        self.items = items or {}
        self.pages = pages or []
        self.error = error
        self.calls = []

    def read_item(self, item, partition_key):
        self.calls.append(("read", item, partition_key))
        if self.error:
            raise self.error
        if item not in self.items:
            raise NotFound()
        return self.items[item]

    def query_items(self, query, **options):
        self.calls.append(("query", query, options))
        return Paged(self.pages)


class FakeDatabase:
    def __init__(self, containers):
        self.containers = containers
        self.opened = []

    def get_container_client(self, name):
        self.opened.append(name)
        return self.containers[name]


class ConfigTest(unittest.TestCase):
    def test_defaults_and_partition_keys(self):
        config = azure_config(cosmos={"containers": {"tools": {"partition_key": "/tool_id"}}})
        self.assertEqual(config["backend"], "azure")
        self.assertEqual(config["azure"]["functions"]["context_header"], "X-Tool-Context")
        self.assertEqual(azure.partition_keys(config), {"tool-access": "/PK", "tools": "/tool_id"})
        azure_config("function", functions={"auth": "function_key", "key_file": "/var/run/bridge/function-key"})

    def test_rejected(self):
        cases = {
            "endpoint": {"cosmos": {"endpoint": "http://account"}},
            "database": {"cosmos": {"database": ""}},
            "partition path": {"cosmos": {"containers": {"tools": {"partition_key": "/a/b"}}}},
            "partition settings": {"cosmos": {"containers": {"tools": "/id"}}},
            "access partition": {"cosmos": {"containers": {"tool-access": {"partition_key": "/SK"}}}},
            "page size": {"cosmos": {"page_size": 0}},
            "url": {"mode": "function", "functions": {"allow_http": False}},
            "scope": {"mode": "function", "functions": {"scope": ""}},
            "key file": {"mode": "function", "functions": {"auth": "function_key"}},
            "auth": {"mode": "function", "functions": {"auth": "anonymous"}},
            "header": {"mode": "function", "functions": {"context_header": "Authorization"}},
            "header name": {"mode": "function", "functions": {"context_header": "X Tool"}},
            "header type": {"mode": "function", "functions": {"context_header": None}},
        }
        for name, case in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                azure_config(case.get("mode", "gateway"), functions=case.get("functions"), cosmos=case.get("cosmos"))


class CosmosStoreTest(unittest.TestCase):
    def store(self, proxies, **cosmos):
        return azure.CosmosStore(FakeDatabase(proxies), azure_config(cosmos=cosmos))

    def test_consume_ticket_creates_once(self):
        from azure.cosmos.exceptions import CosmosResourceExistsError

        container = mock.Mock()
        store = self.store({"tickets": container})
        with mock.patch.object(azure.time, "time", return_value=100):
            self.assertTrue(store.consume_ticket("tickets", "invocation", 130))
            container.create_item.assert_called_once_with({"id": "invocation", "ttl": 90})
            container.create_item.side_effect = CosmosResourceExistsError(status_code=409)
            self.assertFalse(store.consume_ticket("tickets", "invocation", 130))

    def test_point_read(self):
        agents = FakeContainer({"a": {"id": "a", "tools": [1, 2.5], "_rid": "r", "_etag": "e", "_ts": 1, "_self": "s", "_attachments": "x"}})
        store = self.store({"agents": agents})
        self.assertEqual(store.get("agents", {"id": "a"}), {"id": "a", "tools": [1, 2.5]})
        self.assertIsNone(store.get("agents", {"id": "missing"}))
        self.assertEqual(agents.calls[0], ("read", "a", "a"))
        self.assertEqual(store.database.opened, ["agents"])  # container proxies are reused
        agents.error = RuntimeError("throttled")
        with self.assertRaises(RuntimeError):
            store.get("agents", {"id": "a"})

    def test_query_by_partition_attribute(self):
        tools = FakeContainer(pages=[[{"tool_id": "t1", "name": "x", "_lsn": 3}]])
        store = self.store({"tools": tools}, containers={"tools": {"partition_key": "/tool_id"}})
        self.assertEqual(store.get("tools", {"tool_id": "t1"}, consistent=False), {"tool_id": "t1", "name": "x"})
        _, query, options = tools.calls[0]
        self.assertEqual(query, "SELECT * FROM c WHERE c[@attribute] = @value")
        self.assertEqual(options, {"parameters": [{"name": "@attribute", "value": "tool_id"}, {"name": "@value", "value": "t1"}], "max_item_count": 2, "partition_key": "t1"})

    def test_cross_partition_query(self):
        tools = FakeContainer(pages=[[]])
        store = self.store({"tools": tools})
        self.assertIsNone(store.get("tools", {"tool_id": "t1"}))
        self.assertTrue(tools.calls[0][2]["enable_cross_partition_query"])
        self.assertNotIn("partition_key", tools.calls[0][2])

    def test_duplicate_key_is_not_served(self):
        store = self.store({"tools": FakeContainer(pages=[[{"tool_id": "t1"}], [{"tool_id": "t1"}]])})
        with quiet() as err:
            self.assertIsNone(store.get("tools", {"tool_id": "t1"}))
        self.assertIn("store_key_not_unique", err.getvalue())

    def test_sort_keys(self):
        access = FakeContainer(pages=[["RES#a", 1], ["RES#b"]])
        store = self.store({"tool-access": access}, page_size=50)
        self.assertEqual(store.sort_keys("tool-access", "PK", "USER#u", "SK", "RES#"), {"RES#a", "RES#b"})
        _, query, options = access.calls[0]
        self.assertEqual(query, "SELECT VALUE c[@sort] FROM c WHERE c[@partition] = @value AND STARTSWITH(c[@sort], @prefix)")
        self.assertEqual(options["partition_key"], "USER#u")
        self.assertEqual(options["max_item_count"], 50)
        self.assertEqual({p["name"]: p["value"] for p in options["parameters"]}, {"@sort": "SK", "@partition": "PK", "@value": "USER#u", "@prefix": "RES#"})

    def test_sort_keys_page_limit(self):
        store = self.store({"tool-access": FakeContainer(pages=[["RES#0"], ["RES#1"], ["RES#2"]])})
        with quiet() as err:
            self.assertEqual(store.sort_keys("tool-access", "PK", "u", "SK", "RES#", max_pages=2), {"RES#0", "RES#1"})
        self.assertIn("access_query_truncated", err.getvalue())


class FunctionHost(BaseHTTPRequestHandler):
    """Answers POST with `reply = (status, headers, body)`; records requests."""

    reply: ClassVar[tuple] = (200, {}, b"{}")
    seen: ClassVar[list] = []

    def log_message(self, *_args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        type(self).seen.append({"path": self.path, "headers": dict(self.headers), "body": body})
        status, headers, payload = type(self).reply
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class FakeCredential:
    def __init__(self):
        self.scopes = []

    def get_token(self, *scopes):
        self.scopes.append(scopes)
        return types.SimpleNamespace(token=ENTRA_TOKEN, expires_on=0)


class FunctionsInvokerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = serve(FunctionHost)
        cls.url = f"http://127.0.0.1:{cls.server.server_address[1]}/api/http-tools"

    @classmethod
    def tearDownClass(cls):
        stop(cls.server)

    def setUp(self):
        FunctionHost.seen.clear()
        FunctionHost.reply = (200, {}, b'{"ok": true}')

    def invoker(self, **functions):
        return azure.FunctionsInvoker(azure_config("function", functions=functions), FakeCredential())

    def test_entra_call(self):
        invoker = self.invoker()
        status, error, raw = invoker({"name": "http-tools", "url": self.url}, b'{"q":"x"}', {"tool_name": "http-tools___tickets.search", "who": "é"})
        self.assertEqual((status, error, raw), (200, None, b'{"ok": true}'))
        request = FunctionHost.seen[0]
        self.assertEqual((request["path"], request["body"]), ("/api/http-tools", b'{"q":"x"}'))
        self.assertEqual(request["headers"]["Authorization"], "Bearer " + ENTRA_TOKEN)
        self.assertEqual(json.loads(request["headers"]["X-Tool-Context"]), {"tool_name": "http-tools___tickets.search", "who": "é"})
        self.assertNotIn("x-functions-key", {k.lower() for k in request["headers"]})
        self.assertEqual(invoker.credential.scopes, [("api://tools/.default",)])
        self.assertEqual(invoker.timeout, 32)

    def test_function_key(self):
        with tempfile.TemporaryDirectory() as tmp:
            key_file = os.path.join(tmp, "key")
            invoker = self.invoker(auth="function_key", key_file=key_file, context_header="X-Context")
            with self.assertRaises(bridge.Denied) as caught:
                invoker({"name": "f", "url": self.url}, b"{}", {})
            self.assertEqual((caught.exception.status, caught.exception.code), (503, "function_key_unavailable"))
            with open(key_file, "w") as handle:
                handle.write(FUNCTION_KEY + "\n")
            invoker({"name": "f", "url": self.url}, b"{}", {"a": 1})
        headers = {k.lower(): v for k, v in FunctionHost.seen[0]["headers"].items()}  # names are case-insensitive
        self.assertEqual((headers["x-functions-key"], headers["x-context"]), (FUNCTION_KEY, '{"a":1}'))
        self.assertNotIn("authorization", headers)

    def test_context_limit(self):
        with self.assertRaises(bridge.Denied) as caught:
            self.invoker()({"name": "f", "url": self.url}, b"{}", {"args": "x" * 5000})
        self.assertEqual(caught.exception.code, "client_context_too_large")
        self.assertEqual(FunctionHost.seen, [])

    def test_error_status_is_a_function_error(self):
        for status in (500, 302):
            FunctionHost.reply = (status, {"Location": "http://127.0.0.1:9/"}, b'{"errorType": "Boom"}')
            with self.subTest(status=status):
                self.assertEqual(self.invoker()({"name": "f", "url": self.url}, b"{}", {}), (status, f"HTTP{status}", b'{"errorType": "Boom"}'))

    def test_bounded_result(self):
        FunctionHost.reply = (200, {}, b"x" * (bridge.MAX_RESULT_BYTES + 10))
        self.assertEqual(len(self.invoker()({"name": "f", "url": self.url}, b"{}", {})[2]), bridge.MAX_RESULT_BYTES + 1)

    def test_network_errors(self):
        invoker = self.invoker()
        for reason, expected in ((TimeoutError(), TimeoutError), (ConnectionRefusedError(), urllib.error.URLError)):
            with self.subTest(reason=type(reason).__name__), mock.patch.object(invoker._opener, "open", side_effect=urllib.error.URLError(reason)), self.assertRaises(expected):
                invoker({"name": "f", "url": self.url}, b"{}", {})

    def test_through_the_bridge(self):
        FunctionHost.reply = (500, {}, b'{"errorType": "ValueError"}')
        store = azure.CosmosStore(FakeDatabase({}), azure_config())
        config = azure_config("function")
        invoker = azure.FunctionsInvoker(config, FakeCredential())
        unwrapper = bridge.Bridge(config, store, None, invoker)
        with quiet() as err, self.assertRaises(bridge.Denied) as caught:
            unwrapper.unwrap("http-tools", *invoker({"name": "http-tools", "url": self.url}, b"{}", {}))
        self.assertEqual((caught.exception.status, caught.exception.code), (502, "tool_failed"))
        self.assertIn('"kind": "HTTP500"', err.getvalue())
        self.assertEqual(unwrapper.upstream_modules, ("azure",))


class FactoryTest(unittest.TestCase):
    """make_store/make_invoker with stand-in SDK modules."""

    def setUp(self):
        self.clients = []
        clients = self.clients

        class CosmosClient:
            def __init__(self, url, credential, **options):
                clients.append((url, credential, options))

            def get_database_client(self, name):
                return FakeDatabase({"name": name})

        cosmos = types.ModuleType("azure.cosmos")
        cosmos.CosmosClient = CosmosClient
        identity = types.ModuleType("azure.identity")
        identity.DefaultAzureCredential = FakeCredential
        package = types.ModuleType("azure")
        self.modules = mock.patch.dict(sys.modules, {"azure": package, "azure.cosmos": cosmos, "azure.identity": identity})
        self.modules.start()
        self.addCleanup(self.modules.stop)

    def test_make_store(self):
        store = azure.make_store(azure_config(cosmos={"consistency_level": "Session", "timeout_seconds": 3}))
        url, credential, options = self.clients[0]
        self.assertEqual(url, "https://account.documents.example:443/")
        self.assertIsInstance(credential, FakeCredential)
        self.assertEqual(options, {"consistency_level": "Session", "connection_timeout": 3, "read_timeout": 3, "retry_total": 2})
        self.assertEqual(store.database.containers, {"name": "registry"})

    def test_make_invoker(self):
        self.assertIsInstance(azure.make_invoker(azure_config("function")).credential, FakeCredential)
        self.assertIsNone(azure.make_invoker(azure_config("function", functions={"auth": "function_key", "key_file": "/k"})).credential)

    def test_build_bridge(self):
        built = bridge.build_bridge(azure_config("function"))
        self.assertIsInstance(built.store, azure.CosmosStore)
        self.assertIsInstance(built.invoker, azure.FunctionsInvoker)


if __name__ == "__main__":
    unittest.main()
