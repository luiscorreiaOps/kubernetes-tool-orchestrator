"""Unit tests of the helpers, runtime proof, signature conversion and
configuration (no network, no AWS). From examples/registry-bridge:

    python3 -m unittest discover -s tests -p 'test_unit*.py'
"""

import contextlib
import io
import json
import os
import tempfile
import time
import unittest
from decimal import Decimal
from unittest import mock

from boto3.dynamodb.types import Binary
from support import Scripted, bridge, jwk, rsa_keypair, serve, sign, stop, unsigned

ACTOR = "00u1actor0000example"


class HelperTest(unittest.TestCase):
    def test_subject_and_chain(self):
        subject = {"tenant_id": "t", "actor_id": "a", "agent_id": "g", "session_id": "s"}
        self.assertEqual(bridge.subject_of({**subject, "extra": 1}), subject)
        for bad in (None, [], {**subject, "agent_id": ""}, {**subject, "session_id": "x\x00"}):
            with self.subTest(bad=bad), self.assertRaises(bridge.Denied):
                bridge.subject_of(bad)
        self.assertEqual(bridge.chain_of(subject, None), [subject])
        self.assertEqual(bridge.chain_of(subject, []), [subject])
        parent = {**subject, "agent_id": "parent"}
        self.assertEqual(bridge.chain_of(subject, [parent, subject]), [parent, subject])
        for delegation, status in (("x", 400), ([subject] * 6, 400), ([{**subject, "session_id": "other"}], 403)):
            with self.subTest(delegation=delegation), self.assertRaises(bridge.Denied) as caught:
                bridge.chain_of(subject, delegation)
            self.assertEqual(caught.exception.status, status)

    def test_get_path(self):
        value = {"a": {"b": 1}}
        self.assertIs(bridge.get_path(value, ""), value)
        self.assertIs(bridge.get_path(value, None), value)
        self.assertEqual(bridge.get_path(value, "a.b"), 1)
        self.assertIsNone(bridge.get_path(value, "a.c"))
        self.assertIsNone(bridge.get_path(value, "a.b.c"))

    def test_truncate_utf8(self):
        self.assertEqual(bridge.truncate_utf8("abc", 3), "abc")
        self.assertEqual(bridge.truncate_utf8("héllo", 2), "h")  # never splits a character

    def test_plain(self):
        raw = {1: Decimal(2), "f": Decimal("1.5"), "s": {"b", "a"}, "l": (Decimal(3),), "b": b"\x00\x01", "bin": Binary(b"\x02")}
        self.assertEqual(bridge.plain(raw), {"1": 2, "f": 1.5, "s": ["a", "b"], "l": [3], "b": "AAE=", "bin": "Ag=="})
        self.assertIsNone(bridge.plain(None))

    def test_as_list(self):
        self.assertEqual(bridge.as_list(None), [])
        self.assertEqual(bridge.as_list(["a", 1, None, 2.5]), ["a", "1"])
        self.assertEqual(bridge.as_list("a"), ["a"])
        self.assertEqual(bridge.as_list(7), ["7"])
        self.assertEqual(bridge.as_list({"a": 1}), [])

    def test_ttl_cache(self):
        disabled = bridge.TTLCache(0)
        disabled.put("k", 1)
        self.assertIsNone(disabled.get("k"))
        cache = bridge.TTLCache(10, max_entries=2)
        cache.put("a", 1)
        cache.put("b", 2)
        self.assertEqual(cache.get("a"), 1)  # "a" becomes the most recent
        cache.put("c", 3)  # evicts "b", the least recent
        self.assertEqual((cache.get("a"), cache.get("b"), cache.get("c")), (1, None, 3))
        with mock.patch.object(bridge.time, "monotonic", return_value=time.monotonic() + 60):
            self.assertIsNone(cache.get("a"))
        self.assertNotIn("a", cache._data)

    def test_claim_groups(self):
        self.assertEqual(bridge.claim_groups({"identity": {"groups": ["nested"]}}, ["identity.groups"]), ("nested",))
        self.assertEqual(bridge.claim_groups({"identity.groups": ["literal"], "identity": {"groups": ["nested"]}}, ["identity.groups"]), ("literal",))
        claims = {"groups": ["a", "b", "a", "", 5], "roles": "c"}
        self.assertEqual(bridge.claim_groups(claims, ["groups", "roles", "missing"]), ("a", "b", "5", "c"))
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(bridge.claim_groups(claims, ["groups", "roles"], limit=2), ("a", "b"))
        self.assertIn("groups_truncated", err.getvalue())

    def test_templates(self):
        self.assertEqual(bridge.template_names(["{sub}", {"{agent_id}": ["{tool_id}"]}, 1, "{{literal}}"]), {"sub", "agent_id", "tool_id"})
        self.assertEqual(bridge.render_text("{{x}} {sub} {n}", {"sub": "u", "n": {"a": 1}}), '{x} u {"a":1}')
        self.assertEqual(bridge.render_template({"{sub}": [True, 2, "{n}"]}, {"sub": "u", "n": 3}), {"u": [True, 2, 3]})
        self.assertEqual(bridge.expand_key_templates(["A#{sub}", "B#{group}"], {"sub": ["u", "x" * 300], "group": []}, 8), ["A#u"])


class StaticProofTest(unittest.TestCase):
    def test_identities(self):
        with self.assertRaises(ValueError):
            bridge.StaticProof({"identities": [{"token_env": "X", "tenant_id": "t"}]})
        proof = bridge.StaticProof(
            {
                "identities": [
                    {"token_env": "UNIT_STATIC_A", "tenant_id": "t", "actor_id": "a", "chat_session_id": "chat-1", "groups": ["g"], "custom_id": "c-1"},
                    {"token_env": "UNIT_STATIC_B", "tenant_id": "t", "actor_id": "b", "chat_session_id": "chat-1", "custom_id": ""},
                    {"token_env": "UNIT_STATIC_SHORT", "tenant_id": "t", "actor_id": "s", "chat_session_id": "chat-1"},
                ]
            }
        )
        env = {"UNIT_STATIC_A": "a" * 24, "UNIT_STATIC_B": "b" * 24, "UNIT_STATIC_SHORT": "short"}
        with mock.patch.dict(os.environ, env):
            self.assertEqual(proof.verify("a" * 24), bridge.Identity("t", "a", ("g",), "c-1", "chat-1"))
            self.assertEqual(proof.verify("b" * 24), bridge.Identity("t", "b", (), "", "chat-1"))
            for token in ("short", "c" * 24):
                with self.subTest(token=token), self.assertRaises(bridge.Denied):
                    proof.verify(token)

    def test_verifier_modes(self):
        self.assertIsInstance(bridge.proof_verifier({"mode": "static"}), bridge.StaticProof)
        with self.assertRaises(KeyError):
            bridge.proof_verifier({})  # oidc is the default and needs an issuer
        with self.assertRaises(ValueError):
            bridge.proof_verifier({"mode": "saml"})


class OIDCProofTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.n, cls.e, cls.d = rsa_keypair()
        cls.tmp = tempfile.TemporaryDirectory()
        cls.jwks = os.path.join(cls.tmp.name, "jwks.json")
        with open(cls.jwks, "w") as handle:
            json.dump({"keys": [{"kty": "EC", "kid": "ec"}, {"kty": "RSA"}, jwk(cls.n, cls.e)]}, handle)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def verifier(self, **config):
        return bridge.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_file": self.jwks, "tenant_id": "t", **config})

    def claims(self, **changes):
        return {"iss": "https://idp.example", "aud": "kto", "sub": ACTOR, "chat_session_id": "chat-1", "exp": time.time() + 60, "groups": ["g1", "g2"], **changes}

    def test_identity_with_groups_and_custom_id(self):
        verifier = self.verifier(group_claims=["groups", "roles"], custom_id_claim="cid")
        identity = verifier.verify(sign(self.claims(roles="r1", cid="c-9", aud=["x", "kto"]), self.n, self.d))
        self.assertEqual(identity, bridge.Identity("t", ACTOR, ("g1", "g2", "r1"), "c-9", ""))
        self.assertEqual(verifier.verify(sign(self.claims(cid=12), self.n, self.d)).custom_id, "")
        self.assertEqual(self.verifier().verify(sign(self.claims(cid="c-9"), self.n, self.d)).custom_id, "")
        with mock.patch("builtins.open", side_effect=AssertionError("JWKS re-read")):
            verifier.verify(sign(self.claims(), self.n, self.d))  # keys are cached

    def test_chat_claim_configuration(self):
        # Opt-in: without chat_session_claim the token needs no chat.
        self.assertEqual(self.verifier().verify(sign(self.claims(chat_session_id=None), self.n, self.d)).chat_session_id, "")
        self.assertEqual(self.verifier(chat_session_claim="").verify(sign(self.claims(), self.n, self.d)).chat_session_id, "")
        with self.assertRaises(ValueError):
            self.verifier(chat_session_claim="x" * 65)
        verifier = self.verifier(chat_session_claim="context.chat")
        self.assertEqual(verifier.verify(sign(self.claims(context={"chat": "nested"}), self.n, self.d)).chat_session_id, "nested")
        self.assertEqual(self.verifier(chat_session_claim="chat_session_id").verify(sign(self.claims(), self.n, self.d)).chat_session_id, "chat-1")

    def test_tenant_claim(self):
        verifier = bridge.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_file": self.jwks, "tenant_claim": "org"})
        self.assertEqual(verifier.verify(sign(self.claims(org="acme"), self.n, self.d)).tenant_id, "acme")

    def test_rejections(self):
        verifier = self.verifier(leeway_seconds=0, chat_session_claim="chat_session_id")
        cases = [
            ("a.b", "runtime_proof_malformed"),
            ("!!!.e30.e30", "runtime_proof_malformed"),
            (unsigned(["RS256"], self.claims()), "runtime_proof_algorithm"),
            (unsigned({"alg": "HS256", "kid": "k1"}, self.claims()), "runtime_proof_algorithm"),
            (unsigned({"alg": "RS256", "kid": "k1"}, "claims"), "runtime_proof_algorithm"),
            (unsigned({"alg": "RS256", "kid": "k2"}, self.claims()), "runtime_proof_unknown_key"),
            (unsigned({"alg": "RS256", "kid": "k1"}, self.claims()), "runtime_proof_signature"),
            (sign(self.claims(), self.n, self.d)[:-4] + "AAAA", "runtime_proof_signature"),
            (sign(self.claims(iss="https://other"), self.n, self.d), "runtime_proof_issuer_or_audience"),
            (sign(self.claims(aud=["other"]), self.n, self.d), "runtime_proof_issuer_or_audience"),
            (sign(self.claims(exp=None), self.n, self.d), "runtime_proof_expired"),
            (sign(self.claims(exp=time.time() - 5), self.n, self.d), "runtime_proof_expired"),
            (sign(self.claims(nbf=time.time() + 60), self.n, self.d), "runtime_proof_not_yet_valid"),
            (sign(self.claims(sub=None), self.n, self.d), "runtime_proof_claims"),
            (sign(self.claims(chat_session_id=None), self.n, self.d), "runtime_proof_claims"),
        ]
        for token, code in cases:
            with self.subTest(code=code), self.assertRaises(bridge.Denied) as caught:
                verifier.verify(token)
            self.assertEqual((caught.exception.status, caught.exception.code), (401, code))
        tenantless = bridge.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_file": self.jwks, "tenant_claim": "org"})
        with self.assertRaises(bridge.Denied):
            tenantless.verify(sign(self.claims(), self.n, self.d))

    def test_config_validation(self):
        base = {"issuer": "i", "audience": "a"}
        for config in (
            {**base, "tenant_id": "t"},
            {**base, "jwks_file": "/keys"},
            {**base, "tenant_id": "t", "jwks_url": "http://idp/keys"},
            {**base, "tenant_id": "t", "jwks_url": "http://idp/keys", "allow_http_jwks": "yes"},
        ):
            with self.subTest(config=config), self.assertRaises(ValueError):
                bridge.OIDCProof(config)
        bridge.OIDCProof({**base, "tenant_id": "t", "jwks_url": "http://idp/keys", "allow_http_jwks": True})

    def test_jwks_url(self):
        server = serve(Scripted)
        try:
            Scripted.routes = {"/keys": (200, {}, json.dumps({"keys": [jwk(self.n, self.e)]}).encode()), "/big": (200, {}, b" " * 65537)}
            url = f"http://127.0.0.1:{server.server_address[1]}"
            verifier = bridge.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_url": url + "/keys", "allow_http_jwks": True, "tenant_id": "t"})
            self.assertEqual(verifier.verify(sign(self.claims(), self.n, self.d)).actor_id, ACTOR)
            oversized = bridge.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_url": url + "/big", "allow_http_jwks": True, "tenant_id": "t"})
            with self.assertRaises(bridge.Denied) as caught:
                oversized.verify(sign(self.claims(), self.n, self.d))
            self.assertEqual((caught.exception.status, caught.exception.code), (503, "jwks_too_large"))
        finally:
            stop(server)


class SecretFileTest(unittest.TestCase):
    def test_value(self):
        with tempfile.TemporaryDirectory() as tmp:
            secret = bridge.SecretFile(os.path.join(tmp, "token"))
            self.assertEqual(secret.value(), b"")  # missing file
            self.assertFalse(secret.matches("x"))
            with open(secret.path, "w") as handle:
                handle.write("short\n")
            self.assertEqual(secret.value(), b"")
            with open(secret.path, "w") as handle:
                handle.write("t" * 20 + "\r\n")
            self.assertTrue(secret.matches("t" * 20))
            self.assertFalse(secret.matches("u" * 20))
            with open(secret.path, "w") as handle:
                handle.write("t" * (bridge.MAX_SERVICE_TOKEN_BYTES + 1))
            self.assertEqual(secret.value(), b"")


class SignatureTest(unittest.TestCase):
    def schema(self, params):
        return bridge.signature_to_schema(f"f({params}) -> None")["properties"]["a"]

    def test_annotations(self):
        cases = {
            "a: typing.List[str]": {"type": "array", "items": {"type": "string"}},
            "a: 'List[int]'": {"type": "array", "items": {"type": "integer"}},
            "a: 'not valid python ('": {"description": "Value of type not valid python ("},
            "a: Union[int, str]": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
            "a: Union[int, str, None]": {"anyOf": [{"anyOf": [{"type": "integer"}, {"type": "string"}]}, {"type": "null"}]},
            "a: Union[int, int]": {"type": "integer"},
            "a: int | Any": {},
            "a: None": {"type": "null"},
            "a: NoneType | None": {"type": "null"},
            "a: Optional[Any]": {},
            "a: Optional[None]": {"type": "null"},
            "a: Annotated[int, 'meta']": {"type": "integer"},
            "a: Tuple[int, ...]": {"type": "array", "items": {"type": "integer"}},
            "a: Tuple[int]": {"type": "array", "items": {"type": "integer"}},
            "a: Tuple[int, str]": {"type": "array"},
            "a: List[Any]": {"type": "array"},
            "a: Dict[str, Any]": {"type": "object"},
            "a: Dict[str]": {"type": "object"},
            "a: Mapping[str, float]": {"type": "object", "additionalProperties": {"type": "number"}},
            "a: Callable[[int], str]": {"description": "Value of type Callable[[int], str]"},
            "a: x[int][str]": {"description": "Value of type x[int][str]"},
            "a: Literal[None, 'x']": {"enum": [None, "x"]},
        }
        for params, expected in cases.items():
            with self.subTest(params=params):
                self.assertEqual(self.schema(params), expected)

    def test_required_and_defaults(self):
        schema = bridge.signature_to_schema("f(cls, a: int, /, b: str = unknown, *, c: set = {1}, d: Optional[int], e: int = None, f: Literal[None, 'x']) -> None")
        self.assertEqual(schema["required"], ["a"])
        self.assertEqual(schema["properties"]["b"], {"type": "string"})  # not a literal: no default
        self.assertEqual(schema["properties"]["c"], {"type": "array"})  # not JSON: no default
        self.assertEqual(schema["properties"]["e"], {"type": "integer"})  # None default is not emitted

    def test_rejected(self):
        bad = [
            "f(a b)",
            "f(a) -> None:\n    pass\ndef g(b)",
            "f(" + ", ".join(f"p{i}" for i in range(bridge.MAX_SIGNATURE_PARAMS + 1)) + ")",
            "f(a: Optional[int, str])",
            "f(a: Literal[b'x'])",
            "f(a: 5)",
            "f(a: '" + "x" * 300 + "')",
            "f(a: foo())",
            "f(a: " + "List[" * 10 + "int" + "]" * 10 + ")",
        ]
        for signature in bad:
            with self.subTest(signature=signature[:60]), self.assertRaises(bridge.SignatureError):
                bridge.signature_to_schema(signature)
        nested = {"type": "array", "items": {"type": "array", "items": {"type": "integer"}}}
        self.assertEqual(self.schema("a: 'List[List[int]]'"), nested)

    def test_check_schema(self):
        deep = {"type": "object"}
        node = deep
        for _ in range(bridge.MAX_SCHEMA_DEPTH):
            node["properties"] = {"x": {"type": "object"}}
            node = node["properties"]["x"]
        many = {"type": "object", "properties": {f"p{i}": {} for i in range(bridge.MAX_SCHEMA_COLLECTION + 1)}}
        nodes = {"type": "object", "properties": {f"p{i}": {"enum": list(range(100))} for i in range(25)}}
        bad = {
            "not an object": [],
            "too large": {"type": "object", "description": "x" * bridge.MAX_SCHEMA_BYTES},
            "too deep": deep,
            "dict too large": many,
            "list too large": {"type": "object", "enum": list(range(bridge.MAX_SCHEMA_COLLECTION + 1))},
            "too many nodes": nodes,
            "nested dialect": {"type": "object", "properties": {"a": {"$schema": "https://json-schema.org/draft/2020-12/schema"}}},
            "reference": {"type": "object", "$id": "x"},
            "keyword": {"type": "object", "properties": {"a": {"prefixItems": []}}},
        }
        for name, schema in bad.items():
            with self.subTest(name), self.assertRaises(bridge.SignatureError):
                bridge.check_schema(schema)
        bridge.check_schema({"type": "object", "$comment": "ok", "properties": {"a": {"$schema": "http://json-schema.org/draft-07/schema#"}}})

    def test_normalize_schema(self):
        draft7 = {"$schema": "http://json-schema.org/draft-07/schema#", "type": "object", "properties": {"n": {"maximum": Decimal("2.5")}}}
        self.assertEqual(bridge.normalize_schema(draft7), {**draft7, "properties": {"n": {"maximum": 2.5}}})
        with self.assertRaises(bridge.SignatureError):
            bridge.normalize_schema("[1")


MINIMAL_CONFIG = {"tenant_id": "t", "discovery": {"base_url": "https://discovery.example"}}


class ConfigTest(unittest.TestCase):
    def load(self, **changes):
        return bridge.load_config(bridge.merge(MINIMAL_CONFIG, changes))

    def test_defaults(self):
        config = self.load(naming={"mcp_targets": {"a": "b"}})
        self.assertEqual(config["execution"]["mode"], "gateway")
        self.assertEqual(config["naming"]["mcp_targets"], {"a": "b"})
        self.assertEqual(bridge.merge({"naming": {"mcp_targets": {"x": "y"}}}, {"naming": {"mcp_targets": {"a": "b"}}})["naming"]["mcp_targets"], {"a": "b"})

    def test_rejected(self):
        cases = {
            "tenant": {"tenant_id": ""},
            "naming http": {"naming": {"http": "tools___{mcp_id}"}},
            "naming mcp": {"naming": {"mcp": ""}},
            "access mode": {"access": {"mode": "open"}},
            "agent template": {"access": {"agent_template": "AGENT#{sub}"}},
            "execution mode": {"execution": {"mode": "local"}},
            "function name": {"execution": {"function": {"functions": {"mcp": {"name": ""}}}}},
            "auth mode": {"execution": {"function": {"auth": {"mode": "mtls"}}}},
            "ticket TTL": {"execution": {"mode": "function", "function": {"auth": {"mode": "ticket", "key_file": "/key", "replay_store": "tickets", "ttl_seconds": 61}}}},
            "ticket key": {"execution": {"mode": "function", "function": {"auth": {"mode": "ticket"}}}},
            "function error": {"execution": {"function": {"response": {"function_error": "ignore"}}}},
            "target": {"execution": {"gateway": {"target": ""}}},
            "effect": {"effects": {"default": "delete"}},
            "write policy": {"kto": {"write_policy": "allow"}},
            "discovery auth": {"discovery": {"auth": "none"}},
            "discovery path": {"discovery": {"path": "/mcp/tools"}},
            "discovery host": {"discovery": {"base_url": "https://"}},
            "backend": {"backend": "local"},
            "aws endpoint": {"aws": {"endpoint_url": "file:///tmp/x"}},
        }
        for name, changes in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                self.load(**changes)
        self.load(execution={"function": {"auth": {"mode": "ticket"}}})  # ticket key only checked in function mode
        self.load(discovery={"base_url": "http://discovery.local", "allow_http": True})
        self.load(aws={"endpoint_url": "http://127.0.0.1:8000", "lambda_endpoint_url": None})


if __name__ == "__main__":
    unittest.main()
