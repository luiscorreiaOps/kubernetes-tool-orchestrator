"""Unit tests of the bridge rules: records, bindings, access, definitions,
execution tickets, function execution and the provider endpoints (fakes only).
From examples/registry-bridge:

    python3 -m unittest discover -s tests -p 'test_unit*.py'
"""

import contextlib
import copy
import hashlib
import hmac
import io
import json
import os
import tempfile
import time
import unittest
from unittest import mock

from support import b64, bridge
from test_unit import (
    OTHER,
    OWNER,
    PUBLISHED_ID,
    SEARCH_ID,
    TOKEN_OTHER,
    TOKEN_OWNER,
    FakeDiscovery,
    FakeDynamo,
    base_config,
    seed,
    subject,
)

OWNER_BEARER = "Bearer " + TOKEN_OWNER
SEARCH_NAME = "http-tools___tickets.search"
TICKETS = {
    "search": {"tool_name": "search", "description": "Search tickets", "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}}, "schema_fingerprint": "abc123"},
    "get_ticket": {"tool_name": "get_ticket", "display_name": "Get one ticket", "input_schema": {"type": "object"}},
}


class CountingDynamo(FakeDynamo):
    def __init__(self):
        super().__init__()
        self.gets = []

    def get(self, table, key, consistent=True):
        self.gets.append((table, next(iter(key.values()))))
        return super().get(table, key, consistent)


def quiet():
    return contextlib.redirect_stderr(io.StringIO())


class BridgeTestCase(unittest.TestCase):
    def setUp(self):
        os.environ.update({"UNIT_TOKEN_OWNER": TOKEN_OWNER, "UNIT_TOKEN_OTHER": TOKEN_OTHER})
        self.dynamo = CountingDynamo()
        seed(self.dynamo)
        self.discovery = FakeDiscovery(dict(TICKETS))
        self.bridge = self.make()

    def make(self, invoker=None, **overrides):
        return bridge.Bridge(base_config(**overrides), self.dynamo, self.discovery, invoker)

    def identity(self, actor=OWNER, groups=()):
        return bridge.Identity("default", actor, tuple(groups))

    def denied(self, function, *args, **kwargs):
        with self.assertRaises(bridge.Denied) as caught:
            function(*args, **kwargs)
        return caught.exception.status, caught.exception.code

    def tool_ids(self, actor=OWNER, groups=()):
        return {t["tool_id"] for t in self.bridge.bindings(subject(actor), self.identity(actor, groups), "")["tools"]}


class ProofAndRecordsTest(BridgeTestCase):
    def test_verify_proof(self):
        self.assertEqual(self.denied(self.bridge.verify_proof, "", [subject()], True), (401, "runtime_proof_required"))
        self.assertIsNone(self.bridge.verify_proof("", [subject()], False))
        self.assertEqual(self.denied(self.bridge.verify_proof, "Basic x", [subject()], False), (401, "runtime_proof_malformed"))
        self.assertEqual(self.denied(self.bridge.verify_proof, "Bearer " + "x" * 8200, [subject()], False), (401, "runtime_proof_malformed"))
        self.assertEqual(self.denied(self.bridge.verify_proof, OWNER_BEARER, [subject(OTHER)], True), (403, "runtime_proof_subject_mismatch"))
        proven = self.bridge.verify_proof(OWNER_BEARER, [subject()], True)
        self.assertEqual(proven, bridge.Identity("default", OWNER, ("support",), chat_session_id="chat-1"))
        self.assertIs(self.bridge.identity_of(subject(), proven), proven)
        self.assertEqual(self.bridge.identity_of(subject(), None), proven)  # remembered per sub
        self.assertEqual(self.bridge.identity_of(subject(OTHER), None), bridge.Identity("default", OTHER))

    def test_tenant_and_agent(self):
        self.assertEqual(self.denied(self.bridge.check_tenant, dict(subject(), tenant_id="other")), (403, "unknown_tenant"))
        self.assertEqual(self.denied(self.bridge.agent, "missing"), (403, "unknown_agent"))
        self.bridge = self.make(tables={"agents": {"active_path": "status.active"}})
        self.assertEqual(self.denied(self.bridge.agent, "support-assistant"), (403, "agent_inactive"))
        self.dynamo.tables["agents"]["support-assistant"]["status"] = {"active": True}
        self.assertEqual(self.bridge.agent("support-assistant")["id"], "support-assistant")

    def test_tool_cache(self):
        self.bridge = self.make(cache={"tool_seconds": 60})
        self.assertIsNone(self.bridge.tool_item("missing", consistent=False))
        self.assertIsNone(self.bridge.tool_item("missing", consistent=False))  # negative entry cached
        self.assertEqual(self.bridge.tool_item(SEARCH_ID, consistent=False)["name"], "tickets.search")
        self.bridge.tool_item(SEARCH_ID, consistent=False)
        self.assertEqual(self.dynamo.gets, [("tools", "missing"), ("tools", SEARCH_ID)])
        self.bridge.tool_item(SEARCH_ID, consistent=True)  # strongly consistent reads skip the cache
        self.assertEqual(len(self.dynamo.gets), 3)

    def test_quarantine_logged_once(self):
        with quiet() as err:
            for _ in range(3):
                self.bridge.quarantine("t", "reason", "f1")
            self.bridge.quarantine("t", "reason", "f2")
        self.assertEqual(err.getvalue().count("tool_quarantined"), 2)

    def test_names(self):
        self.assertIsNone(self.bridge.http_name("t", None))
        self.assertIsNone(self.bridge.http_name("t", {"name": ""}))
        self.assertIsNone(self.bridge.http_name("t", {"name": "x" * 120}))  # rendered name over 128 bytes
        self.assertIsNone(self.bridge.mcp_name("m", "x" * 130))
        self.bridge = self.make(naming={"mcp_targets": {"mcp-tickets": "tickets-target"}})
        self.assertEqual(self.bridge.mcp_name("mcp-tickets", "search"), "tickets-target___search")

    def test_effects(self):
        candidate = bridge.Candidate(kto_id="id", name="n___t", kind="http", tool_name="t")
        self.bridge = self.make(tool_fields={"effect": "access.kind"}, effects={"default": "read", "write_tools": ["t"]})
        self.assertEqual(self.bridge.effect_of(candidate, {"access": {"kind": "read"}}), "read")
        self.assertEqual(self.bridge.effect_of(candidate, {"access": {"kind": True}}), "write")
        self.assertEqual(self.bridge.effect_of(bridge.Candidate(kto_id="x", name="y", kind="http"), {"access": {"kind": "other"}}), "read")
        self.assertEqual(self.bridge.effect_of(candidate, {}), "write")  # listed in write_tools
        self.assertEqual(self.bridge.effect_of(candidate), "write")


class DefinitionTest(BridgeTestCase):
    def http(self, **item_changes):
        item = {**self.dynamo.tables["tools"][SEARCH_ID], **item_changes}
        candidate = bridge.Candidate(kto_id=SEARCH_ID, name=SEARCH_NAME, kind="http", tool_id=SEARCH_ID, tool_name="tickets.search")
        with quiet():
            return self.bridge.http_definition(candidate, item)

    def test_http_definition_rejections(self):
        candidate = bridge.Candidate(kto_id=SEARCH_ID, name=SEARCH_NAME, kind="http", tool_id=SEARCH_ID)
        self.assertIsNone(self.bridge.http_definition(candidate, None))
        self.assertIsNone(self.http(is_active="true"))
        self.assertIsNone(self.http(name="tickets.find"))  # renamed after binding
        self.assertIsNone(self.http(description="", display_name=None, function_signature=None, input_schema={"type": "object"}))
        self.assertIsNone(self.http(input_schema='{"type": "array"}'))

    def test_http_description_fallbacks(self):
        self.assertEqual(self.http(description="", display_name="Ticket search")["description"], "Ticket search")
        self.assertEqual(self.http(description=None)["description"], "tickets.search(query: str) -> list")
        self.assertEqual(len(self.http(description="d" * 2000)["description"]), bridge.MAX_DESCRIPTION_BYTES)
        self.bridge = self.make(tool_fields={"input_schema": None})
        self.assertIn("query", self.http(input_schema={"type": "object"})["input_schema"]["properties"])

    def owned(self, tool="create_order", mcp_id="orders-api"):
        candidate = bridge.Candidate(kto_id=f"mcp:{mcp_id}:{tool}", name=f"{mcp_id}___{tool}", kind="mcp", source="owned", tool_name=tool, mcp_id=mcp_id, mcp_tool=tool)
        with quiet():
            return self.bridge.owned_definition(candidate)

    def test_owned_definition(self):
        operations = self.dynamo.tables["user-mcp"]["orders-api"]["operations"]
        self.assertEqual(self.owned()["description"], "Create an order")
        self.assertIsNone(self.owned("lookup_order"))  # published: served under the catalog ID
        self.assertIsNone(self.owned("missing"))
        operations[0]["description"] = ""
        operations[0].pop("input_schema")
        definition = self.owned()
        self.assertEqual((definition["description"], definition["input_schema"]), ("create_order", {"type": "object", "properties": {}, "additionalProperties": False}))
        operations[0]["input_schema"] = {"type": "string"}
        self.assertIsNone(self.owned())
        operations[0]["input_schema"] = {"type": "object"}
        self.dynamo.tables["user-mcp"]["m" * 100] = {"id": "m" * 100, "operations": [{"tool_name": "t" * 100}]}
        self.assertIsNone(self.owned("t" * 100, "m" * 100))  # KTO tool ID over 128 bytes
        self.dynamo.tables["user-mcp"]["orders-api"]["operations"] = "broken"
        self.assertIsNone(self.owned())
        self.bridge = self.make(tables={"user_mcp": {"name": None}})
        self.assertIsNone(self.owned())

    def mcp(self, tool="search", version="3", mcp_id="mcp-tickets"):
        candidate = bridge.Candidate(kto_id=f"mcp:{mcp_id}:{tool}", name=f"{mcp_id}___{tool}", kind="mcp", source="discovery", tool_name=tool, mcp_id=mcp_id, mcp_tool=tool, mcp_version=version)
        with quiet():
            return self.bridge.mcp_definition(candidate, "")

    def test_mcp_definition(self):
        self.assertEqual(self.mcp()["version"], "3+abc123")
        definition = self.mcp("get_ticket")
        self.assertEqual((definition["description"], definition["version"]), ("Get one ticket", "3+" + bridge.short_hash({"type": "object"})))
        self.assertIsNone(self.mcp(version="2"))
        self.assertIsNone(self.mcp("missing"))
        self.discovery.items["bad"] = {"input_schema": {"type": "array"}}
        self.assertIsNone(self.mcp("bad"))
        self.discovery.items["silent"] = {"input_schema": {"type": "object"}}
        self.assertIsNone(self.mcp("silent"))
        long_version = "9" * 60
        self.discovery.version = long_version
        self.assertRegex(self.mcp(version=long_version)["version"], r"^[0-9a-f]{16}$")
        self.bridge = self.make(discovery={"base_url": "http://127.0.0.1:9", "allow_http": True, "require_version_match": False})
        self.assertEqual(self.mcp(version="7")["version"], "7+abc123")

    def test_definitions_skip_unservable(self):
        candidates = [
            bridge.Candidate(kto_id=SEARCH_ID, name=SEARCH_NAME, kind="http", tool_id=SEARCH_ID, tool_name="tickets.search"),
            bridge.Candidate(kto_id="missing", name="http-tools___missing", kind="http", tool_id="missing"),
            bridge.Candidate(kto_id="mcp:mcp-tickets:gone", name="mcp-tickets___gone", kind="mcp", source="discovery", mcp_id="mcp-tickets", mcp_tool="gone", mcp_version="3"),
        ]
        with quiet():
            self.assertEqual(set(self.bridge.definitions(candidates, "", consistent=True)), {SEARCH_ID})


class BindingTest(BridgeTestCase):
    def agent(self, **changes):
        self.dynamo.tables["agents"]["support-assistant"].update(changes)

    def test_invalid_binding_records_are_skipped(self):
        self.agent(tool_ids="not-a-list", mcp_bindings={"mcp_id": "x"})
        with quiet() as err:
            self.assertEqual(self.tool_ids(), set())
        self.assertEqual(err.getvalue().count("agent_bindings_invalid"), 2)
        self.agent(tool_ids=["mcp:legacy", SEARCH_ID, SEARCH_ID], mcp_bindings=["x", {"mcp_id": "bad id!", "tool_names": ["a"]}, {"mcp_id": "mcp-tickets", "tool_names": "search"}])
        self.assertEqual(self.tool_ids(), {SEARCH_ID})

    def test_mcp_bindings(self):
        self.agent(mcp_bindings=[{"mcp_id": "m1", "tool_names": ["a", "a", "", "b\n", "c"], "version": 4}, {"mcp_id": "m2", "tool_names": [], "version": 1.5, "state": "ready"}])
        self.assertEqual(self.bridge.mcp_bindings(self.dynamo.tables["agents"]["support-assistant"]), [("m1", "4", None, ["a", "c"]), ("m2", "", "ready", [])])
        self.agent(mcp_bindings=[{}] * (bridge.MAX_MCP_BINDINGS + 1))
        with quiet():
            self.assertEqual(self.bridge.mcp_bindings(self.dynamo.tables["agents"]["support-assistant"]), [])

    def test_candidates_edge_cases(self):
        self.bridge = self.make(naming={"mcp_targets": {"orders-api": "o" * 40}})
        owned = self.dynamo.tables["user-mcp"]["orders-api"]
        owned["operations"].append({"tool_name": "t" * 100})  # gateway name over 128 bytes
        self.agent(
            tool_ids=[SEARCH_ID],
            mcp_bindings=[
                {"mcp_id": "mcp-tickets", "tool_names": ["search"], "version": "3", "state": "ready"},
                {"mcp_id": "m" * 60, "tool_names": ["x" * 80], "version": "1", "state": "ready"},  # gateway name over 128 bytes
                {"mcp_id": "mcp-old", "tool_names": ["search"], "version": "", "state": "ready"},
                {"mcp_id": "orders-api", "tool_names": ["create_order", "missing", "t" * 100], "state": "ready"},
                {"mcp_id": "orders-api", "tool_names": ["create_order"], "state": "deleting"},
            ],
        )
        candidates, exempt = self.bridge.agent_candidates(self.dynamo.tables["agents"]["support-assistant"], OWNER)
        self.assertEqual([c.kto_id for c in candidates], [SEARCH_ID, "mcp:mcp-tickets:search", "mcp:orders-api:create_order"])
        self.assertEqual(exempt, {"mcp:orders-api:create_order"})

    def test_duplicate_gateway_names(self):
        self.bridge = self.make(naming={"mcp": "http-tools___{mcp_tool_name}"})
        self.agent(tool_ids=[SEARCH_ID], mcp_bindings=[{"mcp_id": "mcp-tickets", "tool_names": ["tickets.search"], "version": "3", "state": "ready"}])
        with quiet() as err:
            candidates, _ = self.bridge.agent_candidates(self.dynamo.tables["agents"]["support-assistant"], OWNER)
        self.assertEqual([c.kto_id for c in candidates], [SEARCH_ID])
        self.assertIn("duplicate_gateway_name", err.getvalue())

    def test_public_server_and_user_mcp_disabled(self):
        self.dynamo.tables["user-mcp"]["orders-api"]["visibility"] = "public"
        self.assertNotIn("mcp:orders-api:create_order", self.tool_ids(OTHER))  # public servers follow the access rule
        self.dynamo.grants[f"USER#{OTHER}"] = {"RES#orders-api___create_order"}
        self.dynamo.grants["AGENT#support-assistant"].add("RES#orders-api___create_order")
        self.assertIn("mcp:orders-api:create_order", self.tool_ids(OTHER))
        self.bridge = self.make(tables={"user_mcp": {"name": None}})
        self.assertNotIn("mcp:orders-api:create_order", self.tool_ids())

    def test_access_modes_and_cache(self):
        self.dynamo.grants = {}
        self.assertEqual(self.tool_ids(), {"mcp:orders-api:create_order"})  # private, owner-checked
        self.bridge = self.make(access={"mode": "agent_only"})
        self.assertEqual(len(self.tool_ids()), 5)
        self.assertCountEqual(self.dynamo.queries, [f"USER#{OWNER}", "AGENT#support-assistant", "PUBLIC#all"])
        self.bridge = self.make(access={"cache_seconds": 60, "public_keys": [], "subject_templates": []})
        self.tool_ids()
        self.tool_ids()
        self.assertEqual(self.dynamo.queries[3:], ["AGENT#support-assistant"])

    def test_bindings_truncated(self):
        tools = {f"t{i:03d}": {"name": f"tool.{i:03d}", "description": "d", "function_signature": "f() -> None", "is_active": True} for i in range(bridge.MAX_BINDINGS + 1)}
        self.dynamo.tables["tools"] = tools
        self.agent(tool_ids=list(tools), mcp_bindings=[])
        self.bridge = self.make(access={"mode": "agent_only"})
        with quiet() as err:
            out = self.bridge.bindings(subject(), self.identity(), "")
        self.assertEqual(len(out["tools"]), bridge.MAX_BINDINGS)
        self.assertEqual(out["tools"][-1]["tool_id"], "t127")
        self.assertIn("bindings_truncated", err.getvalue())

    def test_definition_errors(self):
        self.assertEqual(self.denied(self.bridge.definition, subject(), self.identity(), 7, ""), (400, "invalid_tool_id"))
        self.assertEqual(self.denied(self.bridge.definition, subject(), self.identity(), "unbound", ""), (404, "tool_not_bound"))
        del self.discovery.items["get_ticket"]
        with quiet():
            self.assertEqual(self.denied(self.bridge.definition, subject(), self.identity(), "mcp:mcp-tickets:get_ticket", ""), (404, "tool_not_served"))
        definition = self.bridge.definition(subject(), self.identity(), SEARCH_ID, "")
        body = {"tool_id": SEARCH_ID, "tool_version": definition["version"], "target_ref": definition["target"], "remote_name": definition["remote_name"], "effect": "write"}
        self.assertEqual(self.denied(self.bridge.check_tool_context, subject(), self.identity(), body, "", effect=True), (409, "tool_effect_changed"))
        self.assertEqual(self.bridge.check_tool_context(subject(), self.identity(), body, ""), definition)


class TicketTest(BridgeTestCase):
    def setUp(self):
        super().setUp()
        self.tmp = tempfile.TemporaryDirectory()
        self.key_file = os.path.join(self.tmp.name, "key")
        self.key = b"k" * 32
        with open(self.key_file, "wb") as handle:
            handle.write(self.key)
        self.bridge = self.make(execution={"mode": "function", "function": {"auth": {"mode": "ticket", "key_file": self.key_file, "replay_store": "tickets"}}})
        self.definition = self.bridge.definition(subject(), self.identity(), SEARCH_ID, "")
        self.candidate = self.bridge.bound(subject(), self.identity())[SEARCH_ID]
        self.arguments = {"query": "x"}
        self.scope = (self.arguments, "inv-1")

    def tearDown(self):
        self.tmp.cleanup()

    def forge(self, claims, version="v2", key=None):
        payload = b64(json.dumps(claims).encode()) if not isinstance(claims, str) else claims
        signature = b64(hmac.new(key or self.key, f"{version}.{payload}".encode(), hashlib.sha256).digest())
        return f"Bearer {version}.{payload}.{signature}"

    def test_round_trip(self):
        ticket = self.bridge.mint_ticket(subject(), self.definition, self.candidate, *self.scope)
        claims = self.bridge.verify_ticket("Bearer " + ticket, subject(), SEARCH_NAME, *self.scope)
        self.assertEqual((claims["tid"], claims["ver"], claims["rn"]), (SEARCH_ID, self.definition["version"], SEARCH_NAME))
        self.assertLessEqual(claims["exp"], int(time.time()) + 60)

    def test_rejections(self):
        good = self.bridge.verify_ticket("Bearer " + self.bridge.mint_ticket(subject(), self.definition, self.candidate, *self.scope), subject(), SEARCH_NAME, *self.scope)
        cases = [
            ("", (401, "ticket_required")),
            ("Bearer " + "x" * 4096, (401, "ticket_required")),
            ("Bearer a.b", (401, "ticket_rejected")),
            ("Bearer v2.e30.!!!!", (401, "ticket_rejected")),
            (self.forge(good, key=b"z" * 32), (401, "ticket_rejected")),
            (self.forge(good, version="v1"), (401, "ticket_rejected")),
            (self.forge("bm90IGpzb24"), (401, "ticket_rejected")),
            (self.forge(["claims"]), (401, "ticket_expired")),
            (self.forge({**good, "exp": "never"}), (401, "ticket_expired")),
            (self.forge({**good, "exp": int(time.time()) - 1}), (401, "ticket_expired")),
            (self.forge({**good, "ses": "other"}), (403, "ticket_context_mismatch")),
            (self.forge({**good, "inv": "different"}), (403, "ticket_invocation_mismatch")),
            (self.forge({**good, "arg": "different"}), (403, "ticket_invocation_mismatch")),
            (self.forge({**good, "target": "different"}), (403, "ticket_invocation_mismatch")),
        ]
        for authorization, expected in cases:
            with self.subTest(expected=expected, authorization=authorization[:40]):
                self.assertEqual(self.denied(self.bridge.verify_ticket, authorization, subject(), SEARCH_NAME, *self.scope), expected)
        self.assertEqual(self.denied(self.bridge.verify_ticket, self.forge(good), subject(), "other___tool", *self.scope), (403, "ticket_context_mismatch"))

    def test_key_unavailable(self):
        os.remove(self.key_file)
        self.assertEqual(self.denied(self.bridge.mint_ticket, subject(), self.definition, self.candidate, *self.scope), (503, "ticket_key_unavailable"))
        self.assertEqual(self.denied(self.bridge.verify_ticket, "Bearer x", subject(), SEARCH_NAME, *self.scope), (503, "ticket_key_unavailable"))


class ExecuteTest(BridgeTestCase):
    def setUp(self):
        super().setUp()
        self.calls = []
        self.reply = (200, None, b'{"ok": true}')
        self.raises = None
        self.headers = {"X-Tenant-ID": "default", "X-Actor-ID": OWNER, "X-Agent-ID": "support-assistant", "X-Session-ID": "chat-1", "X-Tool-Invocation-ID": "inv-1"}
        self.bridge = self.function_bridge()

    def invoker(self, function, payload, context):
        self.calls.append({"name": function["name"], "payload": json.loads(payload), "context": context, "qualifier": function.get("qualifier")})
        if self.raises:
            raise self.raises
        return self.reply

    def function_bridge(self, **lam):
        return self.make(invoker=self.invoker, execution={"mode": "function", "function": lam})

    def execute(self, name=SEARCH_NAME, arguments=None, **headers):
        return self.bridge.execute({**self.headers, **headers}, {"name": name, "arguments": {"query": "x"} if arguments is None else arguments})

    def test_payload_templates(self):
        self.bridge = self.function_bridge(
            payload={"tool": "{tool_id}", "who": "{sub}@{tenant_id}", "args": "{arguments}", "ids": ["{agent_id}", "{session_id}", "{invocation_id}", "{mcp_id}"]},
            functions={"http": {"name": "http-tools", "qualifier": "live"}},
        )
        self.assertEqual(self.execute(**{"X-Tool-Invocation-ID": "bad\x00id"}), {"ok": True})
        self.assertEqual(self.calls[0]["payload"], {"tool": SEARCH_ID, "who": f"{OWNER}@default", "args": {"query": "x"}, "ids": ["support-assistant", "chat-1", "", ""]})
        self.assertEqual(self.calls[0]["qualifier"], "live")

    def test_request_validation(self):
        self.assertEqual(self.denied(self.execute, **{"X-Agent-ID": ""}), (400, "invalid_subject"))
        self.assertEqual(self.denied(self.execute, **{"X-Tenant-ID": "other"}), (403, "unknown_tenant"))
        self.assertEqual(self.denied(self.execute, name=""), (400, "invalid_execute_request"))
        self.assertEqual(self.denied(self.execute, name="unknown___tool"), (403, "tool_not_bound"))
        self.dynamo.tables["tools"][SEARCH_ID]["function_signature"] = "tickets.search(*args)"
        with quiet():
            self.assertEqual(self.denied(self.execute), (403, "tool_not_served"))
        self.assertEqual(self.calls, [])

    def test_mcp_tool_needs_no_registry_definition(self):
        self.assertEqual(self.execute("mcp-tickets___search"), {"ok": True})
        self.assertEqual(self.calls[0]["name"], "mcp-tools")

    def test_ticket_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            key_file = os.path.join(tmp, "key")
            with open(key_file, "wb") as handle:
                handle.write(b"k" * 32)
            self.bridge = self.function_bridge(auth={"mode": "ticket", "key_file": key_file, "replay_store": "tickets"})
            definition = self.bridge.definition(subject(), self.identity(), SEARCH_ID, "")
            ticket = "Bearer " + self.bridge.mint_ticket(subject(), definition, self.bridge.bound(subject(), self.identity())[SEARCH_ID], {"query": "x"}, "inv-1")
            self.assertEqual(self.denied(self.execute, arguments={"query": "different"}, Authorization=ticket), (403, "ticket_invocation_mismatch"))
            self.assertEqual(self.execute(Authorization=ticket), {"ok": True})
            replica = self.function_bridge(auth={"mode": "ticket", "key_file": key_file, "replay_store": "tickets"})
            self.assertEqual(self.denied(replica.execute, {**self.headers, "Authorization": ticket}, {"name": SEARCH_NAME, "arguments": {"query": "x"}}), (409, "ticket_already_consumed"))
            self.assertEqual(self.denied(self.execute), (401, "ticket_required"))
            current = self.bridge.bound(subject(), self.identity())[SEARCH_ID]
            with mock.patch.object(self.bridge, "bound", return_value={}):
                self.assertEqual(self.denied(self.execute, Authorization=ticket), (403, "tool_not_bound"))
            with mock.patch.object(self.bridge, "bound", return_value={SEARCH_ID: bridge.Candidate(SEARCH_ID, current.name, current.kind, "changed")}):
                self.assertEqual(self.denied(self.execute, Authorization=ticket), (409, "tool_changed"))
            claims = self.bridge.verify_ticket(ticket, subject(), SEARCH_NAME, {"query": "x"}, "inv-1")
            with mock.patch.object(self.bridge, "verify_ticket", return_value={**claims, "exp": 0}):
                self.assertEqual(self.denied(self.execute, Authorization=ticket), (401, "ticket_expired"))
            self.dynamo.tables["tools"][SEARCH_ID]["description"] = "changed"
            self.assertEqual(self.denied(self.execute, Authorization=ticket), (409, "tool_changed"))
            mcp_ticket = "Bearer " + self.bridge.mint_ticket(subject(), {"tool_id": "mcp:mcp-tickets:search", "version": "3+abc123", "remote_name": "mcp-tickets___search"}, self.bridge.bound(subject(), self.identity())["mcp:mcp-tickets:search"], {"query": "x"}, "inv-2")
            self.assertEqual(self.execute("mcp-tickets___search", Authorization=mcp_ticket, **{"X-Tool-Invocation-ID": "inv-2"}), {"ok": True})

    def test_invoker_denial_passes_through(self):
        self.raises = bridge.Denied(502, "client_context_too_large")  # a backend limit
        with quiet() as err:
            self.assertEqual(self.denied(self.execute), (502, "client_context_too_large"))
        self.assertNotIn("function_invoke_failed", err.getvalue())

    def test_invoke_failures(self):
        class ReadTimeoutError(Exception):
            pass

        for error, status in ((ReadTimeoutError(), 504), (RuntimeError(), 502)):
            self.raises = error
            with self.subTest(error=type(error).__name__), quiet() as err:
                self.assertEqual(self.denied(self.execute), (status, "tool_unavailable"))
            self.assertIn("function_invoke_failed", err.getvalue())


class UnwrapTest(BridgeTestCase):
    def unwrap(self, raw, status=200, error=None, **response):
        config = copy.deepcopy(self.bridge.config)
        config["execution"]["function"]["response"].update(response)
        unwrapper = bridge.Bridge(config, self.dynamo, self.discovery, None)
        with quiet():
            return unwrapper.unwrap("f", status, error, raw)

    def failed(self, *args, **kwargs):
        return self.denied(self.unwrap, *args, **kwargs)

    def test_results(self):
        self.assertIsNone(self.unwrap(b""))
        self.assertEqual(self.unwrap(b'"{\\"a\\": 1}"'), {"a": 1})
        self.assertEqual(self.unwrap(b'"not json"'), "not json")
        self.assertEqual(self.unwrap(b'"{\\"a\\": 1}"', parse_json_string=False), '{"a": 1}')
        body = json.dumps({"statusCode": 201, "error": None, "body": {"id": 1}}).encode()
        self.assertEqual(self.unwrap(body, result_path="body", status_path="statusCode", error_path="error"), {"id": 1})

    def test_failures(self):
        self.assertEqual(self.failed(b"x" * (bridge.MAX_RESULT_BYTES + 1)), (502, "tool_result_too_large"))
        self.assertEqual(self.failed(b"{not json"), (502, "tool_invalid_result"))
        self.assertEqual(self.failed(b"{}", status=500), (502, "tool_failed"))
        self.assertEqual(self.failed(b"{}", error="Unhandled"), (502, "tool_failed"))
        self.assertEqual(self.failed(b'{"statusCode": 404}', status_path="statusCode"), (502, "tool_failed"))
        self.assertEqual(self.failed(b'{"statusCode": "200"}', status_path="statusCode"), (502, "tool_failed"))
        self.assertEqual(self.failed(b'{"error": "boom"}', error_path="error"), (502, "tool_failed"))
        self.assertEqual(self.failed(b'{"other": 1}', result_path="body"), (502, "tool_invalid_result"))
        self.assertEqual(self.failed(b"[1]", result_path="body"), (502, "tool_invalid_result"))

    def test_function_error_as_result(self):
        self.assertEqual(self.unwrap(b'["trace"]', error="Unhandled", function_error="result"), {"error": {"type": "FunctionError"}})
        self.assertEqual(self.unwrap(json.dumps({"errorType": "E" * 200}).encode(), error="Handled", function_error="result"), {"error": {"type": "E" * 128}})


class EndpointTest(BridgeTestCase):
    def request(self, tool_id=SEARCH_ID, **changes):
        definition = self.bridge.definition(subject(), self.identity(), tool_id, OWNER_BEARER)
        body = {"subject": subject(), "tool_id": tool_id, "tool_version": definition["version"], "target_ref": definition["target"], "remote_name": definition["remote_name"], "effect": definition["effect"], "secret_ref": "user-token", "delegation": None, "arguments": {}}
        body.update(changes)
        return body

    def test_identity(self):
        body = {"requested_agent_id": "support-assistant", "requested_session_id": "chat-9"}
        self.assertEqual(self.denied(bridge.identity, self.bridge, body, OWNER_BEARER), (403, "runtime_proof_subject_mismatch"))
        body["requested_session_id"] = "chat-1"
        self.assertEqual(bridge.identity(self.bridge, body, OWNER_BEARER), subject())
        self.assertEqual(self.bridge.identity_of(subject(), None).groups, ("support",))
        self.assertEqual(self.denied(bridge.identity, self.bridge, body, ""), (401, "runtime_proof_required"))
        self.assertEqual(self.denied(bridge.identity, self.bridge, dict(body, requested_agent_id="ghost"), OWNER_BEARER), (403, "unknown_agent"))
        self.bridge = self.make(tenant_id="elsewhere", runtime_proof={"identities": [{"token_env": "UNIT_TOKEN_OWNER", "tenant_id": "default", "actor_id": OWNER, "chat_session_id": "chat-1"}]})
        self.assertEqual(self.denied(bridge.identity, self.bridge, body, OWNER_BEARER), (403, "unknown_tenant"))

    def test_registry_reads(self):
        self.assertEqual(len(bridge.bindings(self.bridge, subject(), OWNER_BEARER)["tools"]), 5)
        self.assertEqual(self.denied(bridge.bindings, self.bridge, subject(), "Bearer " + TOKEN_OTHER), (403, "runtime_proof_subject_mismatch"))
        out = bridge.metadata(self.bridge, {"subject": subject(), "tool_ids": [PUBLISHED_ID, {"x": 1}, "unbound", "mcp:mcp-tickets:search", PUBLISHED_ID]}, "")
        self.assertEqual([m["tool_id"] for m in out], [PUBLISHED_ID, "mcp:mcp-tickets:search"])
        self.assertEqual(set(out[0]), {"tool_id", "name", "description", "version"})
        for tool_ids in ("x", ["x"] * (bridge.MAX_BINDINGS + 1)):
            with self.subTest(tool_ids=str(tool_ids)[:20]):
                self.assertEqual(self.denied(bridge.metadata, self.bridge, {"subject": subject(), "tool_ids": tool_ids}, ""), (400, "invalid_tool_ids"))
        self.assertEqual(bridge.definition(self.bridge, {"subject": subject(), "tool_id": SEARCH_ID}, OWNER_BEARER)["tool_id"], SEARCH_ID)

    def test_authorize(self):
        self.assertEqual(bridge.authorize(self.bridge, self.request(), OWNER_BEARER), {"allowed": True})
        self.assertEqual(self.denied(bridge.authorize, self.bridge, self.request(), ""), (401, "runtime_proof_required"))
        parent = subject(agent="parent")
        self.assertEqual(self.denied(bridge.authorize, self.bridge, self.request(delegation=[parent, parent]), OWNER_BEARER), (403, "delegation_mismatch"))
        self.assertEqual(self.denied(bridge.authorize, self.bridge, self.request(delegation=[parent, subject()]), OWNER_BEARER), (403, "unknown_agent"))
        for policy, allowed in (("deny", False), ("allow_bound", True)):
            self.bridge = self.make(effects={"write_tools": [SEARCH_NAME]}, kto={"write_policy": policy})
            with self.subTest(policy=policy):
                self.assertEqual(bridge.authorize(self.bridge, self.request(), OWNER_BEARER), {"allowed": allowed})

    def test_credential(self):
        self.assertEqual(bridge.credential(self.bridge, self.request(), OWNER_BEARER)["credential"], TOKEN_OWNER)
        parent = subject(agent="parent")
        self.assertEqual(self.denied(bridge.credential, self.bridge, self.request(delegation=[subject(), parent]), OWNER_BEARER), (403, "delegation_mismatch"))
        with mock.patch.object(self.bridge.proof, "verify", return_value=bridge.Identity("default", OWNER, chat_session_id="chat-1")):
            self.assertEqual(self.denied(bridge.credential, self.bridge, self.request(), "Bearer "), (403, "credential_not_issued"))
        function_network = self.make(execution={"mode": "function"})
        self.assertEqual(self.denied(bridge.credential, function_network, self.request(), OWNER_BEARER), (404, "not_found"))

    def test_ticket_credential(self):
        with tempfile.TemporaryDirectory() as tmp:
            key_file = os.path.join(tmp, "key")
            with open(key_file, "wb") as handle:
                handle.write(b"k" * 32)
            self.bridge = self.make(execution={"mode": "function", "function": {"auth": {"mode": "ticket", "key_file": key_file, "replay_store": "tickets"}}})
            self.assertEqual(self.denied(bridge.credential, self.bridge, self.request(secret_ref="execution-ticket"), OWNER_BEARER), (400, "invocation_arguments_required"))
            request = self.request(secret_ref="execution-ticket", arguments={"query": "x"}, invocation_id="inv-1")
            out = bridge.credential(self.bridge, request, OWNER_BEARER)
            self.assertTrue(out["credential"].startswith("v2."))
            self.assertEqual(self.bridge.verify_ticket("Bearer " + out["credential"], subject(), SEARCH_NAME, {"query": "x"}, "inv-1")["tid"], SEARCH_ID)
            tool = self.bridge.definition(subject(), self.identity(), SEARCH_ID, OWNER_BEARER)
            with mock.patch.object(self.bridge, "check_tool_context", return_value={**tool, "effect": "write"}):
                self.assertEqual(self.denied(bridge.credential, self.bridge, request, OWNER_BEARER), (403, "credential_not_issued"))
            tool["injected_arguments"] = {"allowed_kb_ids": ["team-a"]}
            with mock.patch.object(self.bridge, "check_tool_context", return_value=tool):
                for args in ({}, {"allowed_kb_ids": ["team-b"]}):
                    self.assertEqual(self.denied(bridge.credential, self.bridge, dict(request, arguments=args), OWNER_BEARER), (403, "credential_not_issued"))
                approved = dict(request, arguments={"allowed_kb_ids": ["team-a"]})
                self.assertIn("credential", bridge.credential(self.bridge, approved, OWNER_BEARER))
                with mock.patch.object(self.bridge, "bound", return_value={}):
                    self.assertEqual(self.denied(bridge.credential, self.bridge, approved, OWNER_BEARER), (403, "credential_not_issued"))
            self.assertEqual(self.denied(bridge.credential, self.bridge, dict(request, arguments={"query": float("nan")}), OWNER_BEARER), (400, "invalid_ticket_arguments"))


if __name__ == "__main__":
    unittest.main()
