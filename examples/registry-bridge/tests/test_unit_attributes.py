"""Organizational attributes (business unit, squad, knowledge bases) and
per-user injected arguments. From examples/registry-bridge:

    python3 -m unittest discover -s tests -p 'test_unit*.py'
"""

import json
import os
import unittest

from support import Scripted, serve, stop
from test_unit import OTHER, OWNER, SEARCH_ID, TOKEN_OTHER, TOKEN_OWNER, FakeDiscovery, FakeDynamo, base_config, seed, subject

import bridge

OWNER_BEARER = "Bearer " + TOKEN_OWNER
SEARCH_NAME = "http-tools___tickets.search"
ME = {"org": {"bu": "payments", "squads": ["checkout", "risk", True, {"x": 1}]}, "kbs": ["kb-1", "kb-2"]}


class Routes(Scripted):
    routes = {}
    seen = []


class AttributesTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = serve(Routes)
        cls.url = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        stop(cls.server)

    def setUp(self):
        os.environ.update({"UNIT_TOKEN_OWNER": TOKEN_OWNER, "UNIT_TOKEN_OTHER": TOKEN_OTHER})
        Routes.routes = {"/me": (200, {"Content-Type": "application/json"}, json.dumps(ME).encode())}
        Routes.seen = []
        self.dynamo = FakeDynamo()
        seed(self.dynamo)

    def config(self, **overrides):
        attributes = {"url": self.url + "/me", "allow_http": True, "fields": {"bu": "org.bu", "squad": "org.squads", "kb_ids": "kbs"}}
        return base_config(attributes=attributes, **overrides)

    def make(self, **overrides):
        return bridge.Bridge(self.config(**overrides), self.dynamo, FakeDiscovery({}), None)

    def denied(self, function, *args):
        with self.assertRaises(bridge.Denied) as caught:
            function(*args)
        return caught.exception.status, caught.exception.code


class ConfigTest(AttributesTestCase):
    def test_rejects_invalid_attribute_settings(self):
        for attributes in (
            {"url": self.url, "allow_http": True, "fields": {"Bad": "x"}},
            {"url": self.url, "allow_http": True, "fields": {"sub": "x"}},
            {"url": self.url, "allow_http": True, "fields": {"bu": ""}},
            {"url": self.url, "allow_http": True, "fields": "bu"},
            {"url": self.url, "allow_http": True, "fields": {f"a{i}": "x" for i in range(17)}},
            {"url": self.url, "fields": {"bu": "x"}},
            {"url": None, "fields": {"bu": "x"}},
            {"url": self.url, "allow_http": True, "timeout_seconds": 0},
            {"url": self.url, "allow_http": True, "cache_seconds": 601},
        ):
            with self.assertRaises(ValueError, msg=attributes):
                base_config(attributes=attributes)

    def test_rejects_invalid_injections_and_unknown_placeholders(self):
        for injected in ({SEARCH_ID: {"allowed": "unknown"}}, {SEARCH_ID: {"bad-name": "bu"}}, {SEARCH_ID: {}}, {SEARCH_ID: "bu"}, {f"t{i}": {"a": "bu"} for i in range(65)}, ["bu"]):
            with self.assertRaises(ValueError, msg=injected):
                self.config(injected_arguments=injected)
        with self.assertRaises(ValueError):
            base_config(access={"subject_templates": ["BU#{bu}"]})
        self.config(access={"subject_templates": ["USER#{sub}", "BU#{bu}", "SQUAD#{squad}"]})


class FetchTest(AttributesTestCase):
    def test_values_cache_and_per_user_memory(self):
        attributes = bridge.Attributes(self.config())
        values = attributes.get(OWNER, OWNER_BEARER)
        self.assertEqual(values, {"bu": ["payments"], "squad": ["checkout", "risk"], "kb_ids": ["kb-1", "kb-2"]})
        self.assertEqual(attributes.get(OWNER, OWNER_BEARER), values)
        self.assertEqual(attributes.get(OWNER, ""), values)  # remembered for calls without a bearer
        self.assertIsNone(attributes.get(OTHER, ""))
        self.assertEqual(Routes.seen, [("/me", OWNER_BEARER)])
        self.assertEqual(bridge.attribute_values(7), ["7"])
        self.assertEqual(bridge.attribute_values(["x" * 200, None, "ok"]), ["ok"])

    def test_failures_are_controlled(self):
        cases = {
            "/denied": ((401, {}, b"{}"), (403, "attributes_denied")),
            "/down": ((500, {}, b"{}"), (503, "attributes_unavailable")),
            "/empty": ((204, {}, b""), (503, "attributes_unavailable")),
            "/huge": ((200, {}, b"x" * (bridge.MAX_ATTRIBUTE_RESPONSE_BYTES + 1)), (503, "attributes_response_too_large")),
            "/garbage": ((200, {}, b"<html>"), (503, "attributes_invalid_response")),
        }
        for path, (route, expected) in cases.items():
            Routes.routes[path] = route
            config = base_config(attributes={"url": self.url + path, "allow_http": True, "fields": {"bu": "org.bu"}})
            self.assertEqual(self.denied(bridge.Attributes(config).get, OWNER, OWNER_BEARER), expected, path)
        offline = base_config(attributes={"url": "http://127.0.0.1:9/me", "allow_http": True, "fields": {"bu": "org.bu"}})
        self.assertEqual(self.denied(bridge.Attributes(offline).get, OWNER, OWNER_BEARER), (503, "attributes_unavailable"))


class AccessAndInjectionTest(AttributesTestCase):
    def test_business_unit_and_squad_grant_access(self):
        self.dynamo.grants = {"BU#payments": {f"RES#{SEARCH_NAME}"}, "AGENT#support-assistant": {f"RES#{SEARCH_NAME}"}}
        b = self.make(access={"subject_templates": ["USER#{sub}", "BU#{bu}", "SQUAD#{squad}"]})
        self.assertEqual(b.granted_names(bridge.Identity("default", OWNER), "support-assistant", OWNER_BEARER), {SEARCH_NAME})
        self.assertIn("SQUAD#risk", self.dynamo.queries)
        plain = self.make()
        self.assertEqual(plain.access_attributes, set())
        self.assertEqual(plain.granted_names(bridge.Identity("default", OTHER), "support-assistant", ""), set())

    def test_injected_arguments_are_per_user_and_hidden_from_the_model(self):
        b = self.make(injected_arguments={SEARCH_ID: {"allowed_kb_ids": "kb_ids", "business_unit": "bu"}})
        identity = bridge.Identity("default", OWNER)
        plain = bridge.Bridge(base_config(), self.dynamo, FakeDiscovery({}), None).definition(subject(), identity, SEARCH_ID, "")
        self.assertNotIn("injected_arguments", plain)
        served = b.definition(subject(), identity, SEARCH_ID, OWNER_BEARER)
        self.assertEqual(served["injected_arguments"], {"allowed_kb_ids": ["kb-1", "kb-2"], "business_unit": ["payments"]})
        self.assertEqual(served["input_schema"], plain["input_schema"])
        fresh = self.make(injected_arguments={SEARCH_ID: {"allowed_kb_ids": "kb_ids"}})
        self.assertEqual(self.denied(fresh.definition, subject(), identity, SEARCH_ID, ""), (503, "attributes_unavailable"))
        no_source = bridge.Bridge(base_config(), self.dynamo, FakeDiscovery({}), None)
        no_source.config = dict(no_source.config, injected_arguments={SEARCH_ID: {"allowed_kb_ids": "kb_ids"}})
        self.assertEqual(self.denied(no_source.definition, subject(), identity, SEARCH_ID, OWNER_BEARER), (503, "attributes_unavailable"))

    def test_schema_properties_are_removed(self):
        schema = {"type": "object", "properties": {"q": {"type": "string"}, "allowed_kb_ids": {"type": "array"}}, "required": ["q", "allowed_kb_ids"]}
        self.assertEqual(bridge.without_properties(schema, {"allowed_kb_ids"}), {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]})
        self.assertEqual(bridge.without_properties({"type": "object"}, {"x"}), {"type": "object"})


class SecretAliasesTest(AttributesTestCase):
    def test_rejects_invalid_secret_aliases(self):
        for aliases in (
            ["billing-api-key"],
            {f"t{i}": {"a": {"subs": [OWNER]}} for i in range(65)},
            {"": {"a": {"subs": [OWNER]}}},
            {SEARCH_ID: ["a"]},
            {SEARCH_ID: {}},
            {SEARCH_ID: {f"a{i}": {"subs": [OWNER]} for i in range(17)}},
            {SEARCH_ID: {"Bad": {"subs": [OWNER]}}},
            {SEARCH_ID: {"key\n": {"subs": [OWNER]}}},
            {SEARCH_ID: {"a" * 64: {"subs": [OWNER]}}},
            {SEARCH_ID: {1: {"subs": [OWNER]}}},
            {SEARCH_ID: {"a": ["support"]}},
            {SEARCH_ID: {"a": {"subs": [OWNER], "roles": ["x"]}}},
            {SEARCH_ID: {"a": {"groups": "support"}}},
            {SEARCH_ID: {"a": {"groups": ["g"] * 65}}},
            {SEARCH_ID: {"a": {"groups": [""]}}},
            {SEARCH_ID: {"a": {"subs": [], "groups": []}}},
            {SEARCH_ID: {"a": {"agents": ["support-assistant"]}}},
        ):
            with self.assertRaises(ValueError, msg=aliases):
                self.config(secret_aliases=aliases)
        self.config(secret_aliases={SEARCH_ID: {"billing-api-key": {"groups": ["support"], "agents": ["support-assistant"]}, "a" * 63: {"subs": [OWNER]}}})

    def test_aliases_are_granted_per_user_group_and_agent(self):
        rules = {
            "by-sub": {"subs": [OWNER]},
            "by-group": {"groups": ["billing", "support"]},
            "by-group-on-agent": {"groups": ["support"], "agents": ["support-assistant"]},
            "other-agent-only": {"subs": [OWNER], "agents": ["other-agent"]},
            "other-group": {"groups": ["finance"]},
        }
        b = self.make(secret_aliases={SEARCH_ID: rules, "not-bound": {"x": {"subs": [OWNER]}}})
        support = bridge.Identity("default", OWNER, ("support",))
        served = b.definition(subject(), support, SEARCH_ID, OWNER_BEARER)
        self.assertEqual(served["secret_aliases"], ["by-group", "by-group-on-agent", "by-sub"])
        alone = b.definition(subject(), bridge.Identity("default", OWNER), SEARCH_ID, OWNER_BEARER)
        self.assertEqual(alone["secret_aliases"], ["by-sub"])
        none = self.make(secret_aliases={SEARCH_ID: {"other-group": {"groups": ["finance"]}}})
        self.assertNotIn("secret_aliases", none.definition(subject(), support, SEARCH_ID, OWNER_BEARER))
        self.assertNotIn("secret_aliases", self.make().definition(subject(), support, SEARCH_ID, OWNER_BEARER))


if __name__ == "__main__":
    unittest.main()
