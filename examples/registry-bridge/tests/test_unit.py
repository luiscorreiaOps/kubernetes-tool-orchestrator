"""Unit tests (no network, no AWS). From examples/registry-bridge:

    python3 -m unittest discover -s tests -p 'test_unit.py'

boto3 must be importable (requirements.txt).
"""

import json
import os
import secrets
import sys
import unittest
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import bridge

OWNER = "00u1owner0000example"
OTHER = "00u1other0000example"
TOKEN_OWNER = "owner-" + secrets.token_hex(16)
TOKEN_OTHER = "other-" + secrets.token_hex(16)
SEARCH_ID = str(uuid.uuid4())
INACTIVE_ID = str(uuid.uuid4())
PUBLISHED_ID = str(uuid.uuid4())


class FakeDynamo:
    """The store interface over dicts: tables[name][key] = item; grants[PK] = {SK, ...}."""

    upstream_modules = ("botocore",)

    def __init__(self):
        self.tables = {"tools": {}, "agents": {}, "user-mcp": {}}
        self.grants: dict[str, set[str]] = {}
        self.queries = []
        self.consumed = set()
        self.ticket_lock = bridge.threading.Lock()

    def get(self, table, key, consistent=True):
        return self.tables[table].get(next(iter(key.values())))

    def consume_ticket(self, table, key, expires_at):
        with self.ticket_lock:
            if key in self.consumed:
                return False
            self.consumed.add(key)
            return True

    def sort_keys(self, table, partition_attribute, value, sort_attribute, prefix, max_pages=10):
        self.queries.append(value)
        return {sk for sk in self.grants.get(value, set()) if sk.startswith(prefix)}


class FakeDiscovery:
    def __init__(self, tools=None, version="3"):
        self.version = version
        self.items = tools or {}

    def tools(self, mcp_id, version, bearer):
        return {"version": self.version, "items": self.items}


def base_config(**overrides):
    raw = {
        "tenant_id": "default",
        "runtime_proof": {
            "mode": "static",
            "identities": [
                {"token_env": "UNIT_TOKEN_OWNER", "tenant_id": "default", "actor_id": OWNER, "chat_session_id": "chat-1", "groups": ["support"]},
                {"token_env": "UNIT_TOKEN_OTHER", "tenant_id": "default", "actor_id": OTHER, "chat_session_id": "chat-1", "groups": []},
            ],
        },
        "tables": {"user_mcp": {"name": "user-mcp"}},
        "discovery": {"base_url": "http://127.0.0.1:9", "allow_http": True},
        "access": {"cache_seconds": 0},
        "cache": {"tool_seconds": 0},
    }
    return bridge.load_config(bridge.merge(raw, overrides))


def subject(actor=OWNER, agent="support-assistant"):
    return {"tenant_id": "default", "actor_id": actor, "agent_id": agent, "session_id": "chat-1"}


def seed(dynamo):
    dynamo.tables["tools"] = {
        SEARCH_ID: {"tool_id": SEARCH_ID, "name": "tickets.search", "description": "Search support tickets", "function_signature": "tickets.search(query: str) -> list", "is_active": True},
        INACTIVE_ID: {"tool_id": INACTIVE_ID, "name": "tickets.close", "description": "Close a ticket", "function_signature": "tickets.close(id: str) -> dict", "is_active": False},
        PUBLISHED_ID: {"tool_id": PUBLISHED_ID, "name": "orders.lookup", "description": "Look up an order", "function_signature": "orders.lookup(order_id: str) -> dict", "is_active": True},
    }
    dynamo.tables["agents"] = {
        "support-assistant": {
            "id": "support-assistant",
            "tool_ids": [SEARCH_ID, INACTIVE_ID],
            "mcp_bindings": [
                {"mcp_id": "mcp-tickets", "tool_names": ["search", "get_ticket"], "version": "3", "state": "ready"},
                {"mcp_id": "mcp-wiki", "tool_names": ["lookup"], "version": "1", "state": "pending"},
                {"mcp_id": "orders-api", "tool_names": ["create_order", "lookup_order"]},
            ],
        }
    }
    schema = {"type": "object", "properties": {"sku": {"type": "string"}, "quantity": {"type": "integer", "minimum": 1}}, "required": ["sku", "quantity"]}
    dynamo.tables["user-mcp"] = {
        "orders-api": {
            "id": "orders-api",
            "owner": OWNER,
            "visibility": "private",
            "operations": [
                {"tool_name": "create_order", "description": "Create an order", "input_schema": schema},
                {"tool_name": "lookup_order", "description": "Look up an order", "input_schema": schema, "published_tool_id": PUBLISHED_ID},
            ],
        }
    }
    names = ["http-tools___tickets.search", "http-tools___tickets.close", "mcp-tickets___search", "mcp-tickets___get_ticket", "mcp-wiki___lookup", "http-tools___orders.lookup"]
    dynamo.grants = {f"USER#{OWNER}": {f"RES#{n}" for n in names}, "AGENT#support-assistant": {f"RES#{n}" for n in names}}


class SignatureTest(unittest.TestCase):
    def test_simple(self):
        self.assertEqual(
            bridge.signature_to_schema("tickets.search(query: str) -> list"),
            {"type": "object", "properties": {"query": {"type": "string"}}, "additionalProperties": False, "required": ["query"]},
        )

    def test_types_defaults_and_optional(self):
        schema = bridge.signature_to_schema(
            "f(a: int, b: float = 1.5, c: bool = False, d: List[str] = [], e: Optional[int] = None, f: str | None = None, g: Dict[str, int] = {}, h: Literal['x', 'y'] = 'x', i: Any = None, j: Optional[str] = None, k: list[int] = []) -> dict"
        )
        p = schema["properties"]
        self.assertEqual(schema["required"], ["a"])
        self.assertEqual(p["a"], {"type": "integer"})
        self.assertEqual(p["b"], {"type": "number", "default": 1.5})
        self.assertEqual(p["c"], {"type": "boolean", "default": False})
        self.assertEqual(p["d"], {"type": "array", "items": {"type": "string"}, "default": []})
        self.assertEqual(p["e"], {"anyOf": [{"type": "integer"}, {"type": "null"}]})
        self.assertEqual(p["f"], {"anyOf": [{"type": "string"}, {"type": "null"}]})
        self.assertEqual(p["g"], {"type": "object", "additionalProperties": {"type": "integer"}, "default": {}})
        self.assertEqual(p["h"], {"enum": ["x", "y"], "default": "x"})
        self.assertEqual(p["i"], {})
        self.assertEqual(p["k"], {"type": "array", "items": {"type": "integer"}, "default": []})

    def test_optional_without_default_is_not_required(self):
        self.assertNotIn("required", bridge.signature_to_schema("f(x: Optional[str]) -> None"))
        self.assertNotIn("required", bridge.signature_to_schema("f(x: str | None)"))

    def test_unknown_type_and_untyped(self):
        schema = bridge.signature_to_schema("f(when: datetime, raw) -> Ticket")
        self.assertEqual(schema["properties"]["when"], {"description": "Value of type datetime"})
        self.assertEqual(schema["properties"]["raw"], {})
        self.assertEqual(schema["required"], ["when", "raw"])

    def test_kwargs_self_and_no_params(self):
        self.assertTrue(bridge.signature_to_schema("f(self, a: str, **extra) -> None")["additionalProperties"])
        self.assertEqual(bridge.signature_to_schema("ping() -> str"), {"type": "object", "properties": {}, "additionalProperties": False})

    def test_quarantined(self):
        for bad in ("", "not a signature", "f(a: str", "f(*args) -> None", "f(a, a)", "f(a: str): pass\nimport os\ndef g(", "x" * 5000, None, "f(a: Literal[len]) -> None"):
            with self.subTest(bad=bad), self.assertRaises(bridge.SignatureError):
                bridge.signature_to_schema(bad)

    def test_schema_normalization(self):
        self.assertEqual(bridge.normalize_schema('{"type":"object","properties":{}}'), {"type": "object", "properties": {}})
        self.assertNotIn("$schema", bridge.normalize_schema({"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object"}))
        for bad in ({"type": "string"}, {"type": "object", "properties": {"a": {"$ref": "#/definitions/a"}}}, {"type": "object", "prefixItems": []}, "not json"):
            with self.subTest(bad=bad), self.assertRaises(bridge.SignatureError):
                bridge.normalize_schema(bad)


class TemplateTest(unittest.TestCase):
    def test_render(self):
        values = {"arguments": {"q": "x"}, "sub": "u1", "gateway_tool_name": "a___b"}
        self.assertEqual(bridge.render_template("{arguments}", values), {"q": "x"})
        self.assertEqual(bridge.render_template({"custom": {"name": "{gateway_tool_name}", "who": "user:{sub}", "raw": "{{literal}}"}}, values), {"custom": {"name": "a___b", "who": "user:u1", "raw": "{literal}"}})
        self.assertEqual(bridge.render_template(["{sub}", 1, None], values), ["u1", 1, None])

    def test_key_expansion(self):
        keys = bridge.expand_key_templates(["USER#{sub}", "ROLE#{group}", "CUSTOM#{custom_id}"], {"sub": ["u1"], "group": ["a", "b", "a"], "custom_id": []}, 64)
        self.assertEqual(keys, ["USER#u1", "ROLE#a", "ROLE#b"])
        self.assertEqual(len(bridge.expand_key_templates(["ROLE#{group}"], {"group": [str(i) for i in range(100)]}, 10)), 10)

    def test_config_rejects_unknown_placeholders(self):
        with self.assertRaises(ValueError):
            base_config(execution={"function": {"payload": {"x": "{password}"}}})
        with self.assertRaises(ValueError):
            base_config(access={"subject_templates": ["USER#{email}"]})
        with self.assertRaises(ValueError):
            base_config(execution={"function": {"timeout_seconds": 60}})
        with self.assertRaises(ValueError):
            bridge.load_config({"tenant_id": "t", "discovery": {"base_url": "http://plain"}})


class AccessRuleTest(unittest.TestCase):
    def setUp(self):
        self.dynamo = FakeDynamo()
        seed(self.dynamo)
        self.dynamo.grants = {}
        self.bridge = bridge.Bridge(base_config(), self.dynamo, FakeDiscovery(), None)
        self.identity = bridge.Identity("default", OWNER, ("support",))

    def names(self):
        return self.bridge.granted_names(self.identity, "support-assistant", "")

    def test_rule(self):
        self.assertEqual(bridge.access_allowed({"a", "b"}, {"b", "c"}, {"p"}), {"b", "p"})

    def test_user_only_denied(self):
        self.dynamo.grants = {f"USER#{OWNER}": {"RES#x___y"}}
        self.assertEqual(self.names(), set())

    def test_role_only_denied(self):
        self.dynamo.grants = {"ROLE#support": {"RES#x___y"}}
        self.assertEqual(self.names(), set())

    def test_agent_only_denied(self):
        self.dynamo.grants = {"AGENT#support-assistant": {"RES#x___y"}}
        self.assertEqual(self.names(), set())

    def test_user_and_agent_allowed(self):
        self.dynamo.grants = {f"USER#{OWNER}": {"RES#x___y"}, "AGENT#support-assistant": {"RES#x___y"}}
        self.assertEqual(self.names(), {"x___y"})

    def test_role_and_agent_allowed(self):
        self.dynamo.grants = {"ROLE#support": {"RES#x___y"}, "AGENT#support-assistant": {"RES#x___y", "RES#other___z"}}
        self.assertEqual(self.names(), {"x___y"})

    def test_custom_and_agent_allowed(self):
        self.identity = bridge.Identity("default", OWNER, (), "c-7")
        self.dynamo.grants = {"CUSTOM#c-7": {"RES#x___y"}, "AGENT#support-assistant": {"RES#x___y"}}
        self.assertEqual(self.names(), {"x___y"})

    def test_public_allowed(self):
        self.dynamo.grants = {"PUBLIC#all": {"RES#x___y"}}
        self.assertEqual(self.names(), {"x___y"})

    def test_prefix_is_required(self):
        self.dynamo.grants = {"PUBLIC#all": {"OTHER#x___y"}}
        self.assertEqual(self.names(), set())


class BindingTest(unittest.TestCase):
    def setUp(self):
        self.dynamo = FakeDynamo()
        seed(self.dynamo)
        discovery = FakeDiscovery(
            {
                "search": {"tool_name": "search", "description": "Search tickets", "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}}, "schema_fingerprint": "abc123"},
                "get_ticket": {"tool_name": "get_ticket", "description": "Get one ticket", "input_schema": {"type": "object", "properties": {"id": {"type": "string"}}}},
            }
        )
        self.bridge = bridge.Bridge(base_config(), self.dynamo, discovery, None)

    def bindings(self, actor=OWNER, groups=()):
        return self.bridge.bindings(subject(actor), bridge.Identity("default", actor, tuple(groups)), "Bearer x")

    def test_owner_bindings(self):
        tools = {t["tool_id"]: t["remote_name"] for t in self.bindings()["tools"]}
        self.assertEqual(
            tools,
            {
                SEARCH_ID: "http-tools___tickets.search",
                PUBLISHED_ID: "http-tools___orders.lookup",  # published operation: catalog ID, once
                "mcp:mcp-tickets:search": "mcp-tickets___search",
                "mcp:mcp-tickets:get_ticket": "mcp-tickets___get_ticket",
                "mcp:orders-api:create_order": "orders-api___create_order",  # private, owner only
            },
        )

    def test_other_user_sees_neither_private_nor_unauthorized(self):
        self.dynamo.grants["AGENT#support-assistant"].add("RES#orders-api___create_order")
        self.dynamo.grants[f"USER#{OTHER}"] = {"RES#orders-api___create_order", "RES#mcp-tickets___search"}
        tools = {t["tool_id"] for t in self.bindings(OTHER)["tools"]}
        self.assertEqual(tools, {"mcp:mcp-tickets:search"})

    def test_published_operation_follows_catalog_access_for_everyone(self):
        self.dynamo.grants["PUBLIC#all"] = {"RES#http-tools___orders.lookup"}
        self.assertEqual({t["tool_id"] for t in self.bindings(OTHER)["tools"]}, {PUBLISHED_ID})

    def test_access_rule_for_private_when_configured(self):
        self.bridge = bridge.Bridge(base_config(tables={"user_mcp": {"name": "user-mcp", "access_rule_for_private": True}}), self.dynamo, self.bridge.discovery, None)
        self.assertNotIn("mcp:orders-api:create_order", {t["tool_id"] for t in self.bindings()["tools"]})

    def test_revision_changes_with_bindings(self):
        before = self.bindings()["revision"]
        self.dynamo.tables["agents"]["support-assistant"]["tool_ids"] = [INACTIVE_ID]
        self.assertNotEqual(self.bindings()["revision"], before)

    def test_definitions(self):
        identity = bridge.Identity("default", OWNER)
        search = self.bridge.definition(subject(), identity, SEARCH_ID, "Bearer x")
        self.assertEqual(search["input_schema"], {"type": "object", "properties": {"query": {"type": "string"}}, "additionalProperties": False, "required": ["query"]})
        self.assertEqual((search["target"], search["secret_ref"], search["effect"]), ("mcp-gateway", "user-token", "read"))
        mcp = self.bridge.definition(subject(), identity, "mcp:mcp-tickets:search", "Bearer x")
        self.assertEqual(mcp["version"], "3+abc123")
        owned = self.bridge.definition(subject(), identity, "mcp:orders-api:create_order", "Bearer x")
        self.assertEqual(owned["input_schema"]["required"], ["sku", "quantity"])
        with self.assertRaises(bridge.Denied):
            self.bridge.definition(subject(OTHER), bridge.Identity("default", OTHER), "mcp:orders-api:create_order", "")
        with self.assertRaises(bridge.Denied):
            self.bridge.definition(subject(), identity, "mcp:mcp-wiki:lookup", "Bearer x")

    def test_version_hash(self):
        identity = bridge.Identity("default", OWNER)
        first = self.bridge.definition(subject(), identity, SEARCH_ID, "")["version"]
        self.assertRegex(first, r"^[0-9a-f]{16}$")
        self.dynamo.tables["tools"][SEARCH_ID]["updated_at"] = "2026-01-01"
        self.assertEqual(self.bridge.definition(subject(), identity, SEARCH_ID, "")["version"], first)
        self.dynamo.tables["tools"][SEARCH_ID]["description"] = "Search tickets by text"
        self.assertNotEqual(self.bridge.definition(subject(), identity, SEARCH_ID, "")["version"], first)

    def test_stored_input_schema_wins(self):
        self.dynamo.tables["tools"][SEARCH_ID]["input_schema"] = json.dumps({"type": "object", "properties": {"text": {"type": "string"}}})
        definition = self.bridge.definition(subject(), bridge.Identity("default", OWNER), SEARCH_ID, "")
        self.assertEqual(definition["input_schema"], {"type": "object", "properties": {"text": {"type": "string"}}})

    def test_quarantined_signature_not_bound(self):
        self.dynamo.tables["tools"][SEARCH_ID]["function_signature"] = "tickets.search(*args)"
        self.assertNotIn(SEARCH_ID, {t["tool_id"] for t in self.bindings()["tools"]})

    def test_write_effect(self):
        self.bridge = bridge.Bridge(base_config(effects={"write_tools": ["orders-api___create_order"]}), self.dynamo, self.bridge.discovery, None)
        owned = self.bridge.definition(subject(), bridge.Identity("default", OWNER), "mcp:orders-api:create_order", "")
        self.assertEqual(owned["effect"], "write")


class CredentialTest(unittest.TestCase):
    def setUp(self):
        os.environ.update({"UNIT_TOKEN_OWNER": TOKEN_OWNER, "UNIT_TOKEN_OTHER": TOKEN_OTHER})
        self.dynamo = FakeDynamo()
        seed(self.dynamo)
        self.bridge = bridge.Bridge(base_config(), self.dynamo, FakeDiscovery(), None)

    def request(self, **changes):
        definition = self.bridge.definition(subject(), bridge.Identity("default", OWNER), SEARCH_ID, "")
        body = {"subject": subject(), "tool_id": SEARCH_ID, "tool_version": definition["version"], "target_ref": "mcp-gateway", "remote_name": definition["remote_name"], "secret_ref": "user-token", "delegation": None}
        body.update(changes)
        return body

    def test_user_token_for_gateway_only(self):
        out = bridge.credential(self.bridge, self.request(), "Bearer " + TOKEN_OWNER)
        self.assertEqual(out, {"credential": TOKEN_OWNER, "tool_bound": True, "permission_intersection": True})
        for changes in ({"secret_ref": "other"}, {"target_ref": "other"}, {"tool_version": "0"}):
            with self.subTest(changes=changes), self.assertRaises(bridge.Denied):
                bridge.credential(self.bridge, self.request(**changes), "Bearer " + TOKEN_OWNER)
        with self.assertRaises(bridge.Denied):
            bridge.credential(self.bridge, self.request(), "Bearer " + TOKEN_OTHER)  # proof for another user
        with self.assertRaises(bridge.Denied):
            bridge.credential(self.bridge, self.request(), "")


class FunctionExecuteTest(unittest.TestCase):
    def setUp(self):
        self.dynamo = FakeDynamo()
        seed(self.dynamo)
        self.calls = []
        self.reply = (200, None, json.dumps({"statusCode": 200, "body": json.dumps({"ok": True})}).encode())

        def invoker(function, payload, context):
            self.calls.append((function["name"], json.loads(payload), context, function.get("qualifier")))
            return self.reply

        config = base_config(execution={"mode": "function", "function": {"client_context": {"tool_name": "{gateway_tool_name}", "userSub": "{sub}"}, "response": {"result_path": "body"}}})
        self.bridge = bridge.Bridge(config, self.dynamo, FakeDiscovery(), invoker)
        self.headers = {"X-Tenant-ID": "default", "X-Actor-ID": OWNER, "X-Agent-ID": "support-assistant", "X-Session-ID": "chat-1", "X-Tool-Invocation-ID": "inv-1"}

    def test_http_tool(self):
        result = self.bridge.execute(self.headers, {"name": "http-tools___tickets.search", "arguments": {"query": "printer"}})
        self.assertEqual(result, {"ok": True})
        self.assertEqual(self.calls, [("http-tools", {"query": "printer"}, {"tool_name": "http-tools___tickets.search", "userSub": OWNER}, None)])

    def test_owned_mcp_tool_uses_mcp_function(self):
        self.bridge.execute(self.headers, {"name": "orders-api___create_order", "arguments": {"sku": "a", "quantity": 1}})
        self.assertEqual(self.calls[0][0], "mcp-tools")

    def test_denials(self):
        with self.assertRaises(bridge.Denied):
            self.bridge.execute(dict(self.headers, **{"X-Actor-ID": OTHER}), {"name": "orders-api___create_order", "arguments": {}})
        with self.assertRaises(bridge.Denied):
            self.bridge.execute(self.headers, {"name": "mcp-wiki___lookup", "arguments": {}})
        with self.assertRaises(bridge.Denied):
            self.bridge.execute(self.headers, {"name": "http-tools___tickets.search", "arguments": [], "extra": 1})

    def test_function_error(self):
        self.reply = (200, "Unhandled", json.dumps({"errorType": "ValueError", "errorMessage": "secret detail"}).encode())
        with self.assertRaises(bridge.Denied) as caught:
            self.bridge.execute(self.headers, {"name": "http-tools___tickets.search", "arguments": {"query": "x"}})
        self.assertEqual(caught.exception.status, 502)
        self.bridge.config["execution"]["function"]["response"]["function_error"] = "result"
        self.assertEqual(self.bridge.execute(self.headers, {"name": "http-tools___tickets.search", "arguments": {"query": "x"}}), {"error": {"type": "ValueError"}})

    def test_gateway_mode_has_no_execute(self):
        gateway = bridge.Bridge(base_config(), self.dynamo, FakeDiscovery(), None)
        with self.assertRaises(bridge.Denied):
            gateway.execute(self.headers, {"name": "x", "arguments": {}})


if __name__ == "__main__":
    unittest.main()
