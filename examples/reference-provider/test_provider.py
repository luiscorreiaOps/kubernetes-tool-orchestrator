"""Tests for the reference provider. Run from this directory:

    python3 -I -m unittest discover -s . -p test_provider.py

Starts the server on a random loopback port and exercises every endpoint.
"""

import base64
import contextlib
import copy
import hashlib
import http.client
import io
import json
import os
import runpy
import secrets
import socket
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import provider

HERE = os.path.dirname(os.path.abspath(__file__))
SERVICE_TOKEN = "service-" + secrets.token_hex(16)
ANA_TOKEN = "ana-" + secrets.token_hex(16)
BRUNO_TOKEN = "bruno-" + secrets.token_hex(16)
CRM_SECRET = "crm-" + secrets.token_hex(16)
ANA = "00u1ana0000example"
BRUNO = "00u1bruno00example"


def subject(agent="sales-assistant", actor=ANA, session="chat-1"):
    return {"tenant_id": "acme", "actor_id": actor, "agent_id": agent, "session_id": session}


def tool_context(tool_id="crm_find_customer"):
    tools = {"crm_find_customer": ("1", "find_customer", "read"), "crm_add_note": ("2", "add_note", "write")}
    version, remote, effect = tools[tool_id]
    return {"tool_id": tool_id, "tool_version": version, "target_ref": "crm-tools", "remote_name": remote, "effect": effect}


class ProviderTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.update({"EXAMPLE_RUNTIME_TOKEN_ANA": ANA_TOKEN, "EXAMPLE_RUNTIME_TOKEN_BRUNO": BRUNO_TOKEN, "EXAMPLE_CRM_API_TOKEN": CRM_SECRET})
        cls.tmp = tempfile.TemporaryDirectory()
        cls.token_file = os.path.join(cls.tmp.name, "token")
        with open(cls.token_file, "w") as handle:
            handle.write(SERVICE_TOKEN + "\n")
        os.chmod(cls.token_file, 0o600)
        with open(os.path.join(HERE, "catalog.example.json")) as handle:
            cls.base_catalog = json.load(handle)
        cls.catalog_file = os.path.join(cls.tmp.name, "catalog.json")
        cls.write_catalog(cls.base_catalog)
        cls.server = provider.ProviderServer(("127.0.0.1", 0), provider.CatalogStore(cls.catalog_file), provider.ServiceToken(cls.token_file))
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.tmp.cleanup()

    @classmethod
    def write_catalog(cls, data):
        temporary = cls.catalog_file + ".tmp"
        with open(temporary, "w") as handle:
            json.dump(data, handle)
        os.replace(temporary, cls.catalog_file)  # new inode: the store reloads

    def test_request_read_deadline(self):
        with mock.patch.object(provider.Handler, "timeout", 0.15):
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
        self.write_catalog(self.base_catalog)

    def call(self, path, body, proof=ANA_TOKEN, service=SERVICE_TOKEN, method="POST", raw=None, content_type="application/json", extra=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        headers = dict(extra or {})
        if content_type:
            headers["Content-Type"] = content_type
        if service:
            headers["Authorization"] = "Bearer " + service
        if proof:
            headers["X-Runtime-Authorization"] = "Bearer " + proof
        payload = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        connection.request(method, path, body=payload, headers=headers)
        response = connection.getresponse()
        data = response.read()
        connection.close()
        return response.status, (json.loads(data) if data else None)

    # ---- transport and service authentication --------------------------------

    def test_healthz(self):
        self.assertEqual(self.call("/healthz", None, method="GET", service=None, proof=None), (200, {"status": "ok"}))

    def test_service_token_required(self):
        self.assertEqual(self.call("/bindings", subject(), service=None)[0], 401)
        self.assertEqual(self.call("/bindings", subject(), service="wrong-" + SERVICE_TOKEN)[0], 401)

    def test_service_token_rotation(self):
        rotated = "rotated-" + secrets.token_hex(16)
        with open(self.token_file, "w") as handle:
            handle.write(rotated)
        try:
            self.assertEqual(self.call("/bindings", subject())[0], 401)
            self.assertEqual(self.call("/bindings", subject(), service=rotated)[0], 200)
        finally:
            with open(self.token_file, "w") as handle:
                handle.write(SERVICE_TOKEN + "\n")

    def test_oversized_body(self):
        self.assertEqual(self.call("/bindings", None, raw=b"{" + b" " * (provider.MAX_BODY_BYTES + 1) + b"}")[0], 413)

    def test_json_post_only(self):
        self.assertEqual(self.call("/bindings", subject(), method="GET")[0], 405)
        self.assertEqual(self.call("/bindings", subject(), method="PUT")[0], 405)
        self.assertEqual(self.call("/bindings", subject(), content_type="text/plain")[0], 415)
        self.assertEqual(self.call("/bindings", None, raw=b"{not json")[0], 400)
        self.assertEqual(self.call("/unknown", {})[0], 404)

    # ---- identity and registry ------------------------------------------------

    def test_identity(self):
        status, body = self.call("/identity", {"requested_agent_id": "sales-assistant", "requested_session_id": "chat-9"})
        self.assertEqual((status, body), (200, subject(session="chat-9")))
        # Bruno is not in bu:sales, so he cannot select the sales agent.
        self.assertEqual(self.call("/identity", {"requested_agent_id": "sales-assistant", "requested_session_id": "c"}, proof=BRUNO_TOKEN)[0], 403)
        self.assertEqual(self.call("/identity", {"requested_agent_id": "sales-assistant", "requested_session_id": "c"}, proof="x" * 30)[0], 401)
        self.assertEqual(self.call("/identity", {"requested_agent_id": "sales-assistant", "requested_session_id": ""})[0], 400)

    def test_bindings_by_group_and_actor(self):
        status, body = self.call("/bindings", subject())
        self.assertEqual(status, 200)
        self.assertEqual(body, {"revision": "3", "tools": [{"tool_id": "crm_find_customer", "remote_name": "find_customer"}, {"tool_id": "crm_add_note", "remote_name": "add_note"}]})
        self.assertEqual(self.call("/bindings", subject(actor=BRUNO), proof=BRUNO_TOKEN)[0], 403)
        self.assertEqual(self.call("/bindings", subject(agent="researcher", actor=BRUNO), proof=BRUNO_TOKEN)[0], 200)
        # A proof for another actor is rejected even when the subject is allowed.
        self.assertEqual(self.call("/bindings", subject(), proof=BRUNO_TOKEN)[0], 403)

    def test_metadata_and_definition(self):
        status, body = self.call("/metadata", {"subject": subject(), "tool_ids": ["crm_add_note", "crm_find_customer", "missing"]})
        self.assertEqual(status, 200)
        self.assertEqual([e["tool_id"] for e in body], ["crm_add_note", "crm_find_customer"])
        self.assertEqual(set(body[0]), {"tool_id", "name", "description", "version"})
        status, body = self.call("/definition", {"subject": subject(), "tool_id": "crm_find_customer"})
        self.assertEqual(status, 200)
        self.assertEqual(set(body), {"tool_id", "name", "description", "version", "input_schema", "target", "remote_name", "secret_ref", "effect"})
        self.assertEqual(self.call("/definition", {"subject": subject(agent="researcher"), "tool_id": "crm_add_note"})[0], 404)

    def test_groups(self):
        status, body = self.call("/groups", {"subject": subject()})
        self.assertEqual((status, body), (200, {"groups": [{"id": "crm", "tool_ids": ["crm_find_customer", "crm_add_note"]}]}))
        self.assertEqual(self.call("/groups", {"subject": subject()}, proof=None)[0], 401)

    # ---- credentials -----------------------------------------------------------

    def test_credential(self):
        request = {"subject": subject(), **tool_context(), "secret_ref": "crm-api", "delegation": None}
        request.pop("effect")
        status, body = self.call("/credential", request)
        self.assertEqual((status, body), (200, {"credential": CRM_SECRET, "tool_bound": True, "permission_intersection": True}))
        self.assertEqual(self.call("/credential", request, proof=None)[0], 401)
        changed = dict(request, tool_version="0")
        self.assertEqual(self.call("/credential", changed)[0], 409)

    def test_delegated_credential_needs_every_link(self):
        child = subject(agent="researcher")
        request = {"subject": child, **tool_context(), "secret_ref": "crm-api", "delegation": [subject(), child]}
        request.pop("effect")
        self.assertEqual(self.call("/credential", request)[0], 200)
        catalog = copy.deepcopy(self.base_catalog)
        catalog["tenants"]["acme"]["credentials"][0]["agents"] = ["sales-assistant"]
        self.write_catalog(catalog)
        self.assertEqual(self.call("/credential", request)[0], 403)

    # ---- policy ----------------------------------------------------------------

    def test_authorize_read_and_write(self):
        read = {"subject": subject(), **tool_context(), "arguments": {"query": "x"}, "delegation": None}
        self.assertEqual(self.call("/authorize", read), (200, {"allowed": True}))
        write = {"subject": subject(), **tool_context("crm_add_note"), "arguments": {}, "delegation": None}
        self.assertEqual(self.call("/authorize", write), (200, {"allowed": False}))
        catalog = copy.deepcopy(self.base_catalog)
        catalog["tenants"]["acme"]["actor_groups"][ANA].append("squad:crm-admins")
        self.write_catalog(catalog)
        self.assertEqual(self.call("/authorize", write), (200, {"allowed": True}))
        self.assertEqual(self.call("/authorize", dict(write, effect="read"))[0], 409)
        self.assertEqual(self.call("/authorize", write, proof=None)[0], 401)

    def test_cache_policy(self):
        request = {"subject": subject(), **tool_context(), "arguments": {"query": "x"}, "delegation": None}
        self.assertEqual(self.call("/cache-policy", request)[0], 403)
        catalog = copy.deepcopy(self.base_catalog)
        catalog["tenants"]["acme"]["public_cache"] = {"crm_find_customer": 5000}
        self.write_catalog(catalog)
        self.assertEqual(self.call("/cache-policy", request), (200, {"classification": "public", "authorization_revision": "3", "ttl_ms": 5000}))

    def test_task_policy(self):
        status, body = self.call("/task-policy", {"subject": subject()})
        self.assertEqual(status, 200)
        self.assertEqual(body, {"allowed": True, "allowed_agents": ["researcher"], "max_tasks": 4, "max_depth": 1, "max_calls": 8, "parallelism": 2, "timeout_ms": 20000})
        self.assertEqual(self.call("/task-policy", {"subject": subject(agent="researcher")})[0], 403)

    def test_internet_policy_and_guardrail(self):
        status, body = self.call("/internet-policy", {"subject": subject(), "delegation": None})
        self.assertEqual(status, 200)
        self.assertTrue(body["verified"])
        policy = body["chain"][0]["policy"]
        self.assertEqual(set(policy), set(provider.INTERNET_POLICY_DEFAULTS))
        chain = body["chain"]
        ok = self.call("/internet-guardrail", {"chain": chain, "stage": "query", "content": "pricing page"})
        self.assertEqual(ok, (200, {"allowed": True, "public_data": False, "external_disclosure_approved": True}))
        blocked = self.call("/internet-guardrail", {"chain": chain, "stage": "query", "content": "the CONFIDENTIAL plan"})
        self.assertEqual(blocked, (200, {"allowed": False, "public_data": False, "external_disclosure_approved": False}))
        page = self.call("/internet-guardrail", {"chain": chain, "stage": "page", "content": "hello"})
        self.assertFalse(page[1]["public_data"])
        self.assertEqual(self.call("/internet-guardrail", {"chain": chain, "stage": "other", "content": "x"})[0], 400)
        self.assertEqual(self.call("/internet-guardrail", {"chain": chain, "stage": "query", "content": "x"}, proof=BRUNO_TOKEN)[0], 403)

    # ---- request validation ----------------------------------------------------

    def test_healthz_get_only(self):
        self.assertEqual(self.call("/healthz", {}, service=None, proof=None), (405, {"error": "method_not_allowed"}))

    def test_length_required(self):
        self.assertEqual(self.call("/bindings", None, raw=b"{}", extra={"Content-Length": "two"}), (411, {"error": "length_required"}))

    def test_body_must_be_an_object(self):
        self.assertEqual(self.call("/bindings", ["not", "an", "object"]), (400, {"error": "invalid_json"}))
        self.assertEqual(self.call("/bindings", None, raw=b"\xff\xfe"), (400, {"error": "invalid_json"}))

    def test_every_method_is_routed(self):
        for method in ("PATCH", "DELETE"):
            with self.subTest(method=method):
                self.assertEqual(self.call("/bindings", subject(), method=method), (405, {"error": "method_not_allowed"}))
        self.assertEqual(self.call("/bindings?debug=1", subject())[0], 200)

    def test_internal_error_hides_details(self):
        catalog = copy.deepcopy(self.base_catalog)
        catalog["tenants"]["acme"]["task_policies"]["sales-assistant"]["max_tasks"] = "many"
        self.write_catalog(catalog)
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(self.call("/task-policy", {"subject": subject()}), (500, {"error": "internal"}))
        self.assertIn('"event": "internal_error"', err.getvalue())
        self.assertNotIn("many", err.getvalue())

    def test_inflight_limit(self):
        self.assertTrue(self.server._slots.acquire(blocking=False))
        held = [self.server._slots.acquire(blocking=False) for _ in range(63)]
        try:
            ours, theirs = socket.socketpair()
            with theirs:
                self.server.process_request(ours, ("127.0.0.1", 0))
                self.assertTrue(theirs.recv(128).startswith(b"HTTP/1.0 503 Service Unavailable"))
        finally:
            for _ in range(1 + sum(held)):
                self.server._slots.release()

    def test_unhashable_tool_ids_are_ignored(self):
        status, body = self.call("/metadata", {"subject": subject(), "tool_ids": [{"x": 1}, "crm_add_note"]})
        self.assertEqual((status, [e["tool_id"] for e in body]), (200, ["crm_add_note"]))
        self.assertEqual(self.call("/metadata", {"subject": subject(), "tool_ids": "crm_add_note"})[0], 400)
        self.assertEqual(self.call("/metadata", {"subject": subject(), "tool_ids": ["x"] * (provider.MAX_TOOL_IDS + 1)})[0], 400)

    def test_guardrail_rejects_malformed_chain(self):
        for chain in ([1], [], "x", [{"subject": subject()}] * (provider.MAX_CHAIN + 1)):
            with self.subTest(chain=chain):
                self.assertEqual(self.call("/internet-guardrail", {"chain": chain, "stage": "query", "content": "x"})[0], 400)
        self.assertEqual(self.call("/internet-guardrail", {"chain": [{"subject": subject()}], "stage": "query", "content": 1})[0], 400)

    def test_guardrail_public_data_and_fetch(self):
        catalog = copy.deepcopy(self.base_catalog)
        catalog["tenants"]["acme"]["internet"]["default"]["public_cache"] = True
        catalog["tenants"]["acme"]["internet"]["default"]["blocked_terms"] = ["  ", "Secret Project"]
        self.write_catalog(catalog)
        chain = [{"subject": subject()}]
        self.assertEqual(self.call("/internet-guardrail", {"chain": chain, "stage": "search_result", "content": "ok"})[1], {"allowed": True, "public_data": True, "external_disclosure_approved": False})
        self.assertEqual(self.call("/internet-guardrail", {"chain": chain, "stage": "fetch_destination", "content": "https://docs.example.com"})[1]["external_disclosure_approved"], True)
        self.assertEqual(self.call("/internet-guardrail", {"chain": chain, "stage": "page", "content": "about the secret project"})[1]["allowed"], False)

    def test_guardrail_without_internet_policy(self):
        catalog = copy.deepcopy(self.base_catalog)
        del catalog["tenants"]["acme"]["internet"]["default"]
        self.write_catalog(catalog)
        self.assertEqual(self.call("/internet-guardrail", {"chain": [{"subject": subject()}], "stage": "query", "content": "x"}), (403, {"error": "internet_disabled"}))
        self.assertEqual(self.call("/internet-policy", {"subject": subject(), "delegation": None}), (403, {"error": "internet_disabled"}))

    def test_internet_policy_per_agent_and_delegation(self):
        catalog = copy.deepcopy(self.base_catalog)
        catalog["tenants"]["acme"]["internet"]["agents"] = {"researcher": {"id": "research", "result_limit": 2}}
        self.write_catalog(catalog)
        child = subject(agent="researcher")
        status, body = self.call("/internet-policy", {"subject": child, "delegation": [subject(), child]})
        self.assertEqual(status, 200)
        self.assertEqual([link["policy"]["id"] for link in body["chain"]], ["acme-default", "research"])
        self.assertEqual(self.call("/internet-policy", {"subject": child, "delegation": [child, subject()]}), (403, {"error": "delegation_mismatch"}))

    def test_delegation_validation(self):
        read = {"subject": subject(), **tool_context(), "arguments": {}}
        other_session = subject(agent="researcher", session="chat-2")
        cases = [
            ("not-a-list", 400, "invalid_delegation"),
            ([subject()] * (provider.MAX_CHAIN + 1), 400, "invalid_delegation"),
            ([{"tenant_id": "acme"}], 400, "invalid_subject"),
            ([subject(), other_session], 403, "delegation_mismatch"),
            ([subject(agent="researcher"), subject(agent="researcher")], 403, "delegation_mismatch"),
        ]
        for delegation, status, code in cases:
            with self.subTest(delegation=delegation):
                self.assertEqual(self.call("/authorize", dict(read, delegation=delegation)), (status, {"error": code}))
        self.assertEqual(self.call("/authorize", dict(read, delegation=[]))[0], 200)
        self.assertEqual(self.call("/cache-policy", dict(read, delegation=[subject(agent="researcher"), subject(agent="researcher")])), (403, {"error": "delegation_mismatch"}))

    def test_credential_rejections(self):
        request = {"subject": subject(), **tool_context(), "secret_ref": "crm-api", "delegation": None}
        request.pop("effect")
        child = subject(agent="researcher")
        self.assertEqual(self.call("/credential", dict(request, delegation=[subject(), child])), (403, {"error": "delegation_mismatch"}))
        self.assertEqual(self.call("/credential", dict(request, secret_ref="other")), (409, {"error": "secret_ref_changed"}))
        catalog = copy.deepcopy(self.base_catalog)
        catalog["tenants"]["acme"]["credentials"][0]["source"] = {"env": "EXAMPLE_UNSET_CREDENTIAL"}
        self.write_catalog(catalog)
        self.assertEqual(self.call("/credential", request), (503, {"error": "credential_unavailable"}))
        write = dict(request, **{k: v for k, v in tool_context("crm_add_note").items() if k != "effect"})
        self.assertEqual(self.call("/credential", write)[0], 200)  # Ana is in squad:crm
        self.assertEqual(self.call("/credential", dict(write, subject=subject(actor=BRUNO)), proof=BRUNO_TOKEN)[0], 403)

    def test_cache_policy_rejects_writes_and_long_ttl(self):
        catalog = copy.deepcopy(self.base_catalog)
        catalog["tenants"]["acme"]["public_cache"] = {"crm_find_customer": 60_000, "crm_add_note": 5000}
        self.write_catalog(catalog)
        read = {"subject": subject(), **tool_context(), "arguments": {}, "delegation": None}
        self.assertEqual(self.call("/cache-policy", read), (403, {"error": "not_public"}))
        write = {"subject": subject(), **tool_context("crm_add_note"), "arguments": {}, "delegation": None}
        self.assertEqual(self.call("/cache-policy", write), (403, {"error": "not_public"}))

    def test_task_policy_clamps_to_kto_limits(self):
        catalog = copy.deepcopy(self.base_catalog)
        catalog["tenants"]["acme"]["task_policies"]["sales-assistant"] = {"allowed_agents": ["researcher", "missing"], "max_tasks": 1000, "max_depth": -3, "max_calls": 0}
        self.write_catalog(catalog)
        status, body = self.call("/task-policy", {"subject": subject()})
        self.assertEqual(status, 200)
        self.assertEqual(body, {"allowed": True, "allowed_agents": ["researcher"], "max_tasks": 32, "max_depth": 0, "max_calls": 1, "parallelism": 1, "timeout_ms": 1})

    def test_identity_requires_bearer(self):
        self.assertEqual(self.call("/identity", {"requested_agent_id": "sales-assistant", "requested_session_id": "c"}, proof=None), (401, {"error": "runtime_proof_required"}))
        self.assertEqual(self.call("/identity", {"requested_agent_id": "sales-assistant", "requested_session_id": "c"}, extra={"X-Runtime-Authorization": "Basic abc"}, proof=None)[0], 401)

    def test_malformed_runtime_proof(self):
        self.assertEqual(self.call("/bindings", subject(), proof=None, extra={"X-Runtime-Authorization": "Token abc"}), (401, {"error": "runtime_proof_malformed"}))
        self.assertEqual(self.call("/bindings", subject(), proof="x" * 9000), (401, {"error": "runtime_proof_malformed"}))
        self.assertEqual(self.call("/bindings", subject(), proof=None)[0], 200)  # optional on registry reads

    def test_unknown_tenant_and_agent(self):
        self.assertEqual(self.call("/bindings", dict(subject(), tenant_id="other"), proof=None), (403, {"error": "unknown_tenant"}))
        self.assertEqual(self.call("/bindings", subject(agent="ghost")), (403, {"error": "unknown_agent"}))

    def test_catalog_reload_failure_keeps_last_good(self):
        self.assertEqual(self.call("/bindings", subject())[0], 200)
        broken = copy.deepcopy(self.base_catalog)
        broken["tenants"]["acme"]["tools"] = ["not", "a", "map"]  # AttributeError while validating
        for case, data in (("tools is not a map", broken), ("no tenants", {"tenants": {}})):
            with self.subTest(case):
                self.write_catalog(data)
                with contextlib.redirect_stderr(io.StringIO()) as err:
                    self.assertEqual(self.call("/bindings", subject())[0], 200)
                    self.assertEqual(self.call("/bindings", subject())[0], 200)
                self.assertEqual(err.getvalue().count("catalog_reload_failed"), 1)
        with open(self.catalog_file, "w") as handle:
            handle.write("{broken")
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(self.call("/bindings", subject())[0], 200)

    # ---- OIDC runtime proof ----------------------------------------------------

    def test_oidc_proof(self):
        n, e, d = rsa_keypair()
        jwks = os.path.join(self.tmp.name, "jwks.json")
        with open(jwks, "w") as handle:
            json.dump({"keys": [{"kty": "RSA", "kid": "k1", "n": b64(n.to_bytes((n.bit_length() + 7) // 8, "big")), "e": b64(e.to_bytes(3, "big"))}]}, handle)
        verifier = provider.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_file": jwks, "tenant_id": "acme"})
        claims = {"iss": "https://idp.example", "aud": "kto", "sub": ANA, "exp": time.time() + 60}
        self.assertEqual(verifier.verify(sign(claims, n, d)), ("acme", ANA))
        for bad in ({**claims, "aud": "other"}, {**claims, "exp": time.time() - 3600}, {**claims, "iss": "https://evil"}):
            bad_token = sign(bad, n, d)
            with self.assertRaises(provider.Denied):
                verifier.verify(bad_token)
        token = sign(claims, n, d)
        tampered = token.rsplit(".", 1)[0].replace(token.split(".")[1], b64(json.dumps({**claims, "sub": BRUNO}).encode())) + "." + token.rsplit(".", 1)[1]
        with self.assertRaises(provider.Denied):
            verifier.verify(tampered)

    def test_oidc_jwks_url_scheme(self):
        base = {"issuer": "https://idp.example", "audience": "kto", "tenant_id": "acme"}
        provider.OIDCProof({**base, "jwks_url": "https://idp.example/keys"})
        provider.OIDCProof({**base, "jwks_url": "http://jwks.idp.svc/keys", "allow_http_jwks": True})
        for config in (
            {**base, "jwks_url": "http://jwks.idp.svc/keys"},
            {**base, "jwks_url": "http://jwks.idp.svc/keys", "allow_http_jwks": False},
            {**base, "jwks_url": "http://jwks.idp.svc/keys", "allow_http_jwks": "true"},
            {**base, "jwks_url": "ftp://jwks.idp.svc/keys", "allow_http_jwks": True},
        ):
            with self.assertRaises(ValueError):
                provider.OIDCProof(config)


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def sign(claims, n, d):
    header = b64(json.dumps({"alg": "RS256", "kid": "k1"}).encode())
    payload = b64(json.dumps(claims).encode())
    size = (n.bit_length() + 7) // 8
    suffix = provider.SHA256_DIGEST_INFO + hashlib.sha256(f"{header}.{payload}".encode()).digest()
    padded = b"\x00\x01" + b"\xff" * (size - 3 - len(suffix)) + b"\x00" + suffix
    signature = pow(int.from_bytes(padded, "big"), d, n).to_bytes(size, "big")
    return f"{header}.{payload}.{b64(signature)}"


def probable_prime(bits):
    while True:
        candidate = secrets.randbits(bits) | (1 << (bits - 1)) | 1
        if all(pow(a, candidate - 1, candidate) == 1 for a in (2, 3, 5, 7, 11, 13, 17, 19, 23)):
            return candidate


def rsa_keypair(bits=1024):
    e = 65537
    while True:
        p, q = probable_prime(bits // 2), probable_prime(bits // 2)
        phi = (p - 1) * (q - 1)
        if p != q and phi % e:
            return p * q, e, pow(e, -1, phi)


def jwk(n, e, kid="k1"):
    return {"kty": "RSA", "kid": kid, "n": b64(n.to_bytes((n.bit_length() + 7) // 8, "big")), "e": b64(e.to_bytes(3, "big"))}


def unsigned(header, claims):
    return f"{b64(json.dumps(header).encode())}.{b64(json.dumps(claims).encode())}.{b64(b'x')}"


class JWKSHandler(BaseHTTPRequestHandler):
    body = b"{}"

    def log_message(self, *_args):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", str(len(self.body)))
        self.end_headers()
        self.wfile.write(self.body)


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
        return provider.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_file": self.jwks, "tenant_id": "acme", **config})

    def claims(self, **changes):
        return {"iss": "https://idp.example", "aud": ["other", "kto"], "sub": ANA, "exp": time.time() + 60, **changes}

    def assertDenied(self, verifier, token, code):
        with self.assertRaises(provider.Denied) as caught:
            verifier.verify(token)
        self.assertEqual((caught.exception.status, caught.exception.code), (401, code))

    def test_keys_are_cached(self):
        verifier = self.verifier()
        self.assertEqual(verifier.verify(sign(self.claims(), self.n, self.d)), ("acme", ANA))
        with mock.patch("builtins.open", side_effect=AssertionError("JWKS re-read")):
            self.assertEqual(verifier.verify(sign(self.claims(), self.n, self.d)), ("acme", ANA))
        self.assertEqual(set(verifier._jwks()), {"k1"})

    def test_rejections(self):
        verifier = self.verifier()
        cases = [
            ("a.b", "runtime_proof_malformed"),
            ("!!!.e30.e30", "runtime_proof_malformed"),
            (unsigned({"alg": "none", "kid": "k1"}, self.claims()), "runtime_proof_algorithm"),
            (unsigned(["RS256"], self.claims()), "runtime_proof_algorithm"),
            (unsigned({"alg": "RS256", "kid": "k1"}, ["not", "claims"]), "runtime_proof_algorithm"),
            (unsigned({"alg": "RS256", "kid": "k9"}, self.claims()), "runtime_proof_unknown_key"),
            (unsigned({"alg": "RS256", "kid": "k1"}, self.claims()), "runtime_proof_signature"),
            (sign(self.claims(nbf=time.time() + 3600), self.n, self.d), "runtime_proof_not_yet_valid"),
            (sign(self.claims(exp="tomorrow"), self.n, self.d), "runtime_proof_expired"),
            (sign(self.claims(sub=""), self.n, self.d), "runtime_proof_claims"),
            (sign(self.claims(sub="x" * 200), self.n, self.d), "runtime_proof_claims"),
        ]
        for token, code in cases:
            with self.subTest(code=code, token=token[:40]):
                self.assertDenied(verifier, token, code)

    def test_leeway_and_not_before(self):
        verifier = self.verifier(leeway_seconds=120)
        self.assertEqual(verifier.verify(sign(self.claims(exp=time.time() - 60, nbf=time.time() + 60), self.n, self.d)), ("acme", ANA))

    def test_tenant_and_actor_claims(self):
        verifier = provider.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_file": self.jwks, "tenant_claim": "org", "actor_claim": "uid"})
        self.assertEqual(verifier.verify(sign(self.claims(org="acme", uid="u-1"), self.n, self.d)), ("acme", "u-1"))
        self.assertDenied(verifier, sign(self.claims(uid="u-1"), self.n, self.d), "runtime_proof_claims")

    def test_config_validation(self):
        for config in ({"issuer": "i", "audience": "a", "tenant_id": "acme"}, {"issuer": "i", "audience": "a", "jwks_file": self.jwks}):
            with self.subTest(config=config), self.assertRaises(ValueError):
                provider.OIDCProof(config)

    def test_jwks_over_http(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), JWKSHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            url = f"http://127.0.0.1:{server.server_address[1]}/keys"
            JWKSHandler.body = json.dumps({"keys": [jwk(self.n, self.e)]}).encode()
            verifier = provider.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_url": url, "allow_http_jwks": True, "tenant_id": "acme"})
            self.assertEqual(verifier.verify(sign(self.claims(), self.n, self.d)), ("acme", ANA))
            JWKSHandler.body = b" " * 65537
            oversized = provider.OIDCProof({"issuer": "https://idp.example", "audience": "kto", "jwks_url": url, "allow_http_jwks": True, "tenant_id": "acme"})
            with self.assertRaises(provider.Denied) as caught:
                oversized.verify(sign(self.claims(), self.n, self.d))
            self.assertEqual((caught.exception.status, caught.exception.code), (503, "jwks_too_large"))
        finally:
            server.shutdown()
            server.server_close()

    def test_proof_verifier_modes(self):
        self.assertIsInstance(provider.proof_verifier({}), provider.StaticProof)
        self.assertIsInstance(provider.proof_verifier({"mode": "oidc", "issuer": "i", "audience": "a", "jwks_file": self.jwks, "tenant_id": "acme"}), provider.OIDCProof)
        with self.assertRaises(ValueError):
            provider.proof_verifier({"mode": "saml"})


def minimal_catalog(**tenant):
    tool = {"name": "t", "description": "A tool", "version": "1", "effect": "read", "target": "x", "remote_name": "t", "input_schema": {"type": "object"}}
    base = {"tools": {"t": tool}, "agents": {"a": {"revision": "1", "actors": ["u"], "bindings": [{"tool_id": "t", "remote_name": "t"}]}}}
    return {"tenants": {"acme": {**base, **tenant}}}


class CatalogTest(unittest.TestCase):
    def test_static_identities_are_validated(self):
        with self.assertRaises(ValueError):
            provider.StaticProof({"identities": [{"token_env": "X", "tenant_id": "acme", "actor_id": ""}]})
        proof = provider.StaticProof({"identities": [{"token_env": "EXAMPLE_SHORT_TOKEN", "tenant_id": "acme", "actor_id": "u"}]})
        with mock.patch.dict(os.environ, {"EXAMPLE_SHORT_TOKEN": "too-short"}), self.assertRaises(provider.Denied):
            proof.verify("too-short")  # tokens under 24 characters never match

    def test_rejects_invalid_catalogs(self):
        good = minimal_catalog()["tenants"]["acme"]
        tool = good["tools"]["t"]
        bad = {
            "no tenants": {},
            "empty tenants": {"tenants": {}},
            "tenant id": {"tenants": {"": good}},
            "unknown tool field": minimal_catalog(tools={"t": {**tool, "owner": "x"}}),
            "effect": minimal_catalog(tools={"t": {**tool, "effect": "delete"}}),
            "schema": minimal_catalog(tools={"t": {**tool, "input_schema": {"type": "array"}}}),
            "version": minimal_catalog(tools={"t": {**tool, "version": "v" * 65}}),
            "description": minimal_catalog(tools={"t": {**tool, "description": ""}}),
            "agent revision": minimal_catalog(agents={"a": {"bindings": []}}),
            "unknown tool": minimal_catalog(agents={"a": {"revision": "1", "bindings": [{"tool_id": "missing", "remote_name": "t"}]}}),
            "remote name": minimal_catalog(agents={"a": {"revision": "1", "bindings": [{"tool_id": "t", "remote_name": "other"}]}}),
            "internet default": minimal_catalog(internet={"default": {"proxy": "x"}}),
            "internet agent": minimal_catalog(internet={"agents": {"a": {"proxy": "x"}}}),
        }
        for name, data in bad.items():
            with self.subTest(name), self.assertRaises(ValueError):
                provider.Catalog(data)

    def test_lookups(self):
        catalog = provider.Catalog(minimal_catalog(credentials=[{"tool_id": "t", "secret_ref": "other"}], write_approvals=[{"tool_id": "other"}, {"tool_id": "t", "agents": ["a"]}]))
        s = {"tenant_id": "acme", "actor_id": "u", "agent_id": "a", "session_id": "s"}
        self.assertNotIn("secret_ref", catalog.bound_definition(s, "t"))
        self.assertFalse(catalog.can_use_agent("acme", "someone", "a"))
        self.assertTrue(catalog.write_approved(s, "t"))  # a rule without actors or groups admits every actor
        self.assertIsNone(catalog.internet_policy(s))
        self.assertEqual(catalog.groups(s), [])
        with self.assertRaises(provider.Denied) as caught:
            catalog.credential_rule("acme", "t", "crm-api")
        self.assertEqual(caught.exception.code, "no_credential_rule")
        catalog.tenants["acme"]["tools"].clear()  # a database row deleted after binding
        with self.assertRaises(provider.Denied) as caught:
            catalog.bound_definition(s, "t")
        self.assertEqual(caught.exception.code, "unknown_tool")
        self.assertFalse(provider.rule_admits({"actors": ["x"]}, "u", {"g"}))
        self.assertTrue(provider.rule_admits({"groups": ["g"]}, "u", {"g"}))

    def test_store_first_load_must_succeed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "catalog.json")
            with open(path, "w") as handle:
                handle.write("[]")
            with self.assertRaises(AttributeError):
                provider.CatalogStore(path)
            with self.assertRaises(OSError):
                provider.CatalogStore(os.path.join(tmp, "missing.json"))

    def test_service_token_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            token = provider.ServiceToken(os.path.join(tmp, "token"))
            self.assertFalse(token.matches("anything"))  # missing file
            with open(token.path, "w") as handle:
                handle.write("short\n")
            self.assertFalse(token.matches("short"))
            with open(token.path, "w") as handle:
                handle.write("s" * 32 + "\r\n")
            self.assertTrue(token.matches("s" * 32))
            self.assertTrue(token.matches("s" * 32))  # unchanged file: cached

    def test_read_secret(self):
        with tempfile.TemporaryDirectory() as tmp:
            good, binary = os.path.join(tmp, "good"), os.path.join(tmp, "binary")
            with open(good, "w") as handle:
                handle.write("file-secret\n")
            with open(binary, "wb") as handle:
                handle.write(b"\xff\xfe")
            with mock.patch.dict(os.environ, {"EXAMPLE_LONG_SECRET": "x" * (provider.MAX_CREDENTIAL_BYTES + 1)}):
                self.assertEqual(provider.read_secret({"file": good}), "file-secret")
                for source in ({"file": binary}, {"file": os.path.join(tmp, "missing")}, {}, {"env": "EXAMPLE_UNSET_SECRET"}, {"env": "EXAMPLE_LONG_SECRET"}):
                    with self.subTest(source=source), self.assertRaises(provider.Denied):
                        provider.read_secret(source)


class MainTest(unittest.TestCase):
    def test_requires_configuration(self):
        with mock.patch.dict(os.environ, {"PROVIDER_TOKEN_FILE": "", "PROVIDER_CATALOG": ""}), contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(provider.main(), 2)
            with self.assertRaises(SystemExit) as caught:
                runpy.run_path(provider.__file__, run_name="__main__")
        self.assertEqual(caught.exception.code, 2)
        self.assertIn("PROVIDER_CATALOG", err.getvalue())

    def test_serves_until_signal(self):
        with tempfile.TemporaryDirectory() as tmp:
            token_file, catalog_file = os.path.join(tmp, "token"), os.path.join(tmp, "catalog.json")
            with open(token_file, "w") as handle:
                handle.write(SERVICE_TOKEN)
            with open(catalog_file, "w") as handle:
                json.dump(minimal_catalog(), handle)
            servers, real = [], provider.ProviderServer

            def make_server(*args):
                servers.append(real(*args))
                return servers[-1]

            env = {"PROVIDER_TOKEN_FILE": token_file, "PROVIDER_CATALOG": catalog_file, "PROVIDER_LISTEN": "127.0.0.1:0", "PROVIDER_MAX_INFLIGHT": "4"}
            result = []
            with (
                mock.patch.dict(os.environ, env),
                mock.patch.object(provider, "ProviderServer", side_effect=make_server),
                mock.patch.object(provider.signal, "signal") as register,
                contextlib.redirect_stderr(io.StringIO()) as err,
            ):
                thread = threading.Thread(target=lambda: result.append(provider.main()))
                thread.start()
                deadline = time.monotonic() + 10
                while register.call_count < len((provider.signal.SIGTERM, provider.signal.SIGINT)) and time.monotonic() < deadline:
                    time.sleep(0.01)
                connection = http.client.HTTPConnection(*servers[0].server_address, timeout=5)
                connection.request("GET", "/healthz")
                self.assertEqual(connection.getresponse().status, 200)
                connection.close()
                handlers = {call.args[0]: call.args[1] for call in register.call_args_list}
                self.assertEqual(set(handlers), {provider.signal.SIGTERM, provider.signal.SIGINT})
                handlers[provider.signal.SIGTERM](provider.signal.SIGTERM, None)
                thread.join(10)
            self.assertEqual(result, [0])
            self.assertIn('"event": "stopped"', err.getvalue())
            self.assertEqual(servers[0]._slots._initial_value, 4)


class RateLimitTest(unittest.TestCase):
    def test_bucket_refills_and_isolates_clients(self):
        now = [100.0]
        limiter = provider.ClientRateLimiter(2, 2, clock=lambda: now[0])
        self.assertEqual(limiter.take("a"), 0)
        self.assertEqual(limiter.take("a"), 0)
        self.assertAlmostEqual(limiter.take("a"), 0.5)
        self.assertEqual(limiter.take("b"), 0)
        now[0] += 0.5
        self.assertEqual(limiter.take("a"), 0)

    def test_map_stays_bounded(self):
        now = [100.0]
        limiter = provider.ClientRateLimiter(1, 2, max_clients=2, clock=lambda: now[0])
        limiter.take("a")
        limiter.take("a")
        limiter.take("b")
        limiter.take("c")
        self.assertEqual(len(limiter), 2)
        self.assertGreater(limiter.take("a"), 0)  # the exhausted client was kept
        now[0] += 10
        limiter.take("d")
        self.assertEqual(len(limiter), 1)  # idle clients are dropped

    def test_bounded_env(self):
        with mock.patch.dict(os.environ, {"X_LIMIT": "5"}):
            self.assertEqual(provider.bounded_env("X_LIMIT", 1, 5), 5)
            with self.assertRaises(ValueError):
                provider.bounded_env("X_LIMIT", 1, 4)
        with mock.patch.dict(os.environ, {"X_LIMIT": "0"}), self.assertRaises(ValueError):
            provider.bounded_env("X_LIMIT", 1, 4)

    def test_http_answers_429_with_retry_after(self):
        with tempfile.TemporaryDirectory() as tmp:
            token_file, catalog_file = os.path.join(tmp, "token"), os.path.join(tmp, "catalog.json")
            with open(token_file, "w") as handle:
                handle.write(SERVICE_TOKEN)
            with open(catalog_file, "w") as handle:
                json.dump(minimal_catalog(), handle)
            server = provider.ProviderServer(("127.0.0.1", 0), provider.CatalogStore(catalog_file), provider.ServiceToken(token_file), rate_limiter=provider.ClientRateLimiter(0.01, 1))
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                statuses = []
                for _ in range(2):
                    connection = http.client.HTTPConnection(*server.server_address, timeout=5)
                    connection.request("POST", "/missing")
                    response = connection.getresponse()
                    statuses.append((response.status, response.getheader("Retry-After")))
                    connection.close()
                self.assertEqual(statuses, [(404, None), (429, "100")])
                connection = http.client.HTTPConnection(*server.server_address, timeout=5)
                connection.request("GET", "/healthz")
                self.assertEqual(connection.getresponse().status, 200)  # health checks are exempt
                connection.close()
            finally:
                server.shutdown()
                server.server_close()
                thread.join(10)


if __name__ == "__main__":
    unittest.main()
