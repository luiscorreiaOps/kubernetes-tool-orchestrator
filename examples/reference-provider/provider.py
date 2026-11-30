#!/usr/bin/env python3
"""Reference implementation of the KTO private HTTP provider contracts.

One small service answers every private port KTO calls when `registry`, `auth`,
`credentials`, `policy`, `task_policy` and `internet_policy` use `kind: http`:

    /identity /bindings /metadata /definition /groups /credential /authorize
    /cache-policy /task-policy /internet-policy /internet-guardrail

Data comes from one JSON catalog file (PROVIDER_CATALOG) so the example stays
readable. Every lookup goes through the `Catalog` class: replace it with
queries against your own database (for example DynamoDB) and keep the HTTP
layer as it is. See README.md for the mapping.

Python 3.12+ standard library only. Configuration (environment):

    PROVIDER_TOKEN_FILE   file holding the service token KTO sends as
                          `Authorization: Bearer <token>` (read on change, so a
                          rotated Secret takes effect without a restart)
    PROVIDER_CATALOG      path of the catalog JSON (reloaded when it changes)
    PROVIDER_LISTEN       host:port, default 0.0.0.0:8080
    PROVIDER_MAX_INFLIGHT concurrent requests, default 64 (1..256)
    PROVIDER_RATE_PER_SECOND, PROVIDER_RATE_BURST
                          requests per client address, default 50/s with
                          bursts of 100 (ceilings 1000 and 2000); excess gets
                          429 with Retry-After

The service never logs tokens, credentials, arguments, content or results: one
line per request with method, path, status and duration.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import os
import signal
import socket
import sys
import threading
import time
import urllib.parse
import urllib.request
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_BODY_BYTES = 256 * 1024
MAX_SERVICE_TOKEN_BYTES = 2048
MAX_CREDENTIAL_BYTES = 8192
MAX_ID_BYTES = 128
MAX_VERSION_BYTES = 64
MAX_CHAIN = 5  # KTO MaxTaskDepth (4) + root
MAX_TOOL_IDS = 128  # KTO MaxBindingsPerAgent
REQUEST_TIMEOUT_SECONDS = 10
# Per-client request rate (client = TCP peer address), with hard ceilings.
DEFAULT_RATE_PER_SECOND, MAX_RATE_PER_SECOND = 50, 1000
DEFAULT_RATE_BURST, MAX_RATE_BURST = 100, 2000
MAX_RATE_CLIENTS = 1024
DEFAULT_MAX_INFLIGHT, MAX_INFLIGHT = 64, 256
BEARER = "Bearer "

# Ceilings KTO enforces on a task policy (pkg/orchestrator tasks.go/limits.go).
TASK_LIMITS = {"max_tasks": 32, "max_depth": 4, "max_calls": 64, "parallelism": 8, "timeout_ms": 120_000}

# Exact fields of pkg/execution/internet Policy. KTO rejects unknown response fields.
INTERNET_POLICY_DEFAULTS = {
    "id": "",
    "revision": "",
    "enabled": True,
    "external_queries": False,
    "allowed_providers": ["searxng"],
    "preferred_provider": "searxng",
    "brave_fallback": False,
    "fetch_enabled": False,
    "public_internet": False,
    "allowed_domains": [],
    "denied_domains": [],
    "blocked_terms": [],
    "blocked_categories": [],
    "allowed_topics": [],
    "result_limit": 5,
    "output_bytes": 16384,
    "requests_per_minute": 30,
    "public_cache": False,
    "use_domain_blocklist": False,
}
GUARDRAIL_STAGES = {"query", "search_result", "page", "fetch_destination"}
DEFINITION_FIELDS = {"name", "description", "version", "input_schema", "target", "remote_name", "secret_ref", "effect"}
SUBJECT_FIELDS = ("tenant_id", "actor_id", "agent_id", "session_id")


class Denied(Exception):
    """A request the provider refuses. Only the status leaves the process."""

    def __init__(self, status: int, code: str, retry_after: float = 0.0):
        super().__init__(code)
        self.status = status
        self.code = code
        self.retry_after = retry_after


def log(method: str, path: str, status: int, started: float) -> None:
    line = {"method": method, "path": path, "status": status, "duration_ms": int((time.monotonic() - started) * 1000)}
    print(json.dumps(line), file=sys.stderr, flush=True)


def valid_text(value, limit: int = MAX_ID_BYTES) -> bool:
    return isinstance(value, str) and 0 < len(value.encode()) <= limit and "\x00" not in value


def subject_of(value) -> dict:
    if not isinstance(value, dict) or not all(valid_text(value.get(k)) for k in SUBJECT_FIELDS):
        raise Denied(400, "invalid_subject")
    return {k: value[k] for k in SUBJECT_FIELDS}


def chain_of(subject: dict, delegation) -> list[dict]:
    """Return the delegation chain (root first) ending with `subject`.

    KTO sends `delegation: null` outside task plans. Every link of a chain shares
    tenant, actor and session; only the product agent changes.
    """
    if delegation in (None, []):
        return [subject]
    if not isinstance(delegation, list) or len(delegation) > MAX_CHAIN:
        raise Denied(400, "invalid_delegation")
    chain = [subject_of(s) for s in delegation]
    for link in chain:
        if any(link[k] != subject[k] for k in ("tenant_id", "actor_id", "session_id")):
            raise Denied(403, "delegation_mismatch")
    return chain


# --------------------------------------------------------------------------
# Runtime proof: KTO forwards the end user's original bearer in
# X-Runtime-Authorization. A service token alone never authorizes a user action.
# --------------------------------------------------------------------------


class StaticProof:
    """Test fixture: bearer tokens held in environment variables.

    Matches KTO's `auth.kind: env` fixtures. Never use it in production.
    """

    def __init__(self, config: dict):
        self.identities = []
        for item in config.get("identities", []):
            if not valid_text(item.get("token_env")) or not valid_text(item.get("tenant_id")) or not valid_text(item.get("actor_id")):
                raise ValueError("invalid static identity")
            self.identities.append(item)

    def verify(self, token: str) -> tuple[str, str]:
        match = None
        for item in self.identities:
            expected = os.environ.get(item["token_env"], "")
            # Compare against every entry so timing does not reveal which matched.
            if len(expected) >= 24 and hmac.compare_digest(token.encode(), expected.encode()):
                match = item
        if match is None:
            raise Denied(401, "runtime_proof_rejected")
        return match["tenant_id"], match["actor_id"]


SHA256_DIGEST_INFO = bytes.fromhex("3031300d060960864801650304020105000420")


def b64url(data: str) -> bytes:
    return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4))


class OIDCProof:
    """Verifies an RS256 access token from a compatible OIDC issuer.

    Checks signature (JWKS), issuer, audience, expiry and not-before. The actor is
    the `actor_claim` (`sub` by default, the stable subject ID). The tenant is fixed per
    deployment or read from `tenant_claim`.
    """

    def __init__(self, config: dict):
        self.issuer = config["issuer"]
        self.audience = config["audience"]
        self.jwks_url = config.get("jwks_url", "")
        self.jwks_file = config.get("jwks_file", "")
        self.tenant_id = config.get("tenant_id", "")
        self.tenant_claim = config.get("tenant_claim", "")
        self.actor_claim = config.get("actor_claim", "sub")
        self.leeway = int(config.get("leeway_seconds", 60))
        if not (self.jwks_url or self.jwks_file) or not (self.tenant_id or self.tenant_claim):
            raise ValueError("oidc proof needs jwks_url or jwks_file and tenant_id or tenant_claim")
        allow_http = config.get("allow_http_jwks", False)
        if not isinstance(allow_http, bool):
            raise ValueError("allow_http_jwks must be a boolean")  # noqa: TRY004 (configuration errors are ValueError)
        # Plain http is for tests or an in-cluster mirror only, as in KTO.
        schemes = {"https", "http"} if allow_http else {"https"}
        if self.jwks_url and urllib.parse.urlsplit(self.jwks_url).scheme not in schemes:
            raise ValueError("jwks_url must use https unless allow_http_jwks is true")
        self._keys: dict[str, tuple[int, int]] = {}
        self._loaded = 0.0
        self._lock = threading.Lock()

    def _jwks(self) -> dict:
        with self._lock:
            if time.monotonic() - self._loaded < 300 and self._keys:
                return self._keys
            if self.jwks_file:
                with open(self.jwks_file, "rb") as handle:
                    raw = handle.read(65537)
            else:
                with urllib.request.urlopen(self.jwks_url, timeout=2) as response:  # scheme checked in __init__
                    raw = response.read(65537)
            if len(raw) > 65536:
                raise Denied(503, "jwks_too_large")
            keys = {}
            for key in json.loads(raw).get("keys", []):
                if key.get("kty") == "RSA" and key.get("kid"):
                    keys[key["kid"]] = (int.from_bytes(b64url(key["n"]), "big"), int.from_bytes(b64url(key["e"]), "big"))
            self._keys, self._loaded = keys, time.monotonic()
            return keys

    def verify(self, token: str) -> tuple[str, str]:
        header_b64, payload_b64, header, claims, signature = self._decode(token)
        key = self._jwks().get(header.get("kid", ""))
        if key is None:
            raise Denied(401, "runtime_proof_unknown_key")
        self._check_signature(key, f"{header_b64}.{payload_b64}", signature)
        return self._subject(claims)

    @staticmethod
    def _decode(token: str) -> tuple[str, str, dict, dict, bytes]:
        try:
            header_b64, payload_b64, signature_b64 = token.split(".")
            header = json.loads(b64url(header_b64))
            claims = json.loads(b64url(payload_b64))
            signature = b64url(signature_b64)
        except (ValueError, TypeError):
            raise Denied(401, "runtime_proof_malformed") from None
        if not isinstance(header, dict) or header.get("alg") != "RS256" or not isinstance(claims, dict):
            raise Denied(401, "runtime_proof_algorithm")
        return header_b64, payload_b64, header, claims, signature

    @staticmethod
    def _check_signature(key: tuple[int, int], signed: str, signature: bytes) -> None:
        modulus, exponent = key
        size = (modulus.bit_length() + 7) // 8
        if len(signature) != size:
            raise Denied(401, "runtime_proof_signature")
        digest = hashlib.sha256(signed.encode()).digest()
        suffix = SHA256_DIGEST_INFO + digest
        expected = b"\x00\x01" + b"\xff" * (size - 3 - len(suffix)) + b"\x00" + suffix
        recovered = pow(int.from_bytes(signature, "big"), exponent, modulus).to_bytes(size, "big")
        if not hmac.compare_digest(recovered, expected):
            raise Denied(401, "runtime_proof_signature")

    def _subject(self, claims: dict) -> tuple[str, str]:
        now = time.time()
        audience = claims.get("aud")
        audiences = audience if isinstance(audience, list) else [audience]
        if claims.get("iss") != self.issuer or self.audience not in audiences:
            raise Denied(401, "runtime_proof_issuer_or_audience")
        if not isinstance(claims.get("exp"), (int, float)) or claims["exp"] < now - self.leeway:
            raise Denied(401, "runtime_proof_expired")
        if isinstance(claims.get("nbf"), (int, float)) and claims["nbf"] > now + self.leeway:
            raise Denied(401, "runtime_proof_not_yet_valid")
        actor = claims.get(self.actor_claim)
        tenant = self.tenant_id or claims.get(self.tenant_claim)
        if not valid_text(actor) or not valid_text(tenant):
            raise Denied(401, "runtime_proof_claims")
        return tenant, actor


def proof_verifier(config: dict):
    mode = config.get("mode", "static")
    if mode == "static":
        return StaticProof(config)
    if mode == "oidc":
        return OIDCProof(config)
    raise ValueError("runtime_proof.mode must be static or oidc")


# --------------------------------------------------------------------------
# Catalog: the only data access layer. Replace these methods with database
# queries; keep their meaning (see README.md, "Mapping to a real database").
# --------------------------------------------------------------------------


class Catalog:
    def __init__(self, data: dict):
        self.proof = proof_verifier(data.get("runtime_proof", {}))
        self.tenants = data.get("tenants")
        if not isinstance(self.tenants, dict) or not self.tenants:
            raise ValueError("catalog needs tenants")
        for tenant_id, tenant in self.tenants.items():
            self._validate_tenant(tenant_id, tenant)

    @staticmethod
    def _validate_tenant(tenant_id: str, tenant: dict) -> None:
        if not valid_text(tenant_id):
            raise ValueError("invalid tenant id")
        tools = tenant.get("tools", {})
        for tool_id, definition in tools.items():
            Catalog._validate_tool(tool_id, definition)
        for agent_id, agent in tenant.get("agents", {}).items():
            Catalog._validate_agent(agent_id, agent, tools)
        Catalog._validate_internet(tenant.get("internet", {}))

    @staticmethod
    def _validate_tool(tool_id: str, definition: dict) -> None:
        unknown = set(definition) - DEFINITION_FIELDS
        schema = definition.get("input_schema")
        if not valid_text(tool_id) or unknown or definition.get("effect") not in ("read", "write") or not isinstance(schema, dict) or schema.get("type") != "object":
            raise ValueError(f"invalid tool definition {tool_id!r}")
        for field in ("name", "version", "target", "remote_name"):
            if not valid_text(definition.get(field), MAX_VERSION_BYTES if field == "version" else MAX_ID_BYTES):
                raise ValueError(f"tool {tool_id!r} needs {field}")
        if not valid_text(definition.get("description"), 1024):
            raise ValueError(f"tool {tool_id!r} needs a description")

    @staticmethod
    def _validate_agent(agent_id: str, agent: dict, tools: dict) -> None:
        if not valid_text(agent_id) or not valid_text(agent.get("revision"), MAX_VERSION_BYTES):
            raise ValueError(f"invalid agent {agent_id!r}")
        for binding in agent.get("bindings", []):
            definition = tools.get(binding.get("tool_id"))
            if definition is None or binding.get("remote_name") != definition["remote_name"]:
                raise ValueError(f"agent {agent_id!r} binds an unknown tool or remote name")

    @staticmethod
    def _validate_internet(internet: dict) -> None:
        for policy in [internet.get("default")] + list(internet.get("agents", {}).values()):
            if policy is not None and set(policy) - set(INTERNET_POLICY_DEFAULTS):
                raise ValueError("internet policy has unknown fields")

    # ---- organization ----------------------------------------------------

    def tenant(self, tenant_id: str) -> dict:
        tenant = self.tenants.get(tenant_id)
        if tenant is None:
            raise Denied(403, "unknown_tenant")
        return tenant

    def actor_groups(self, tenant_id: str, actor_id: str) -> set[str]:
        """Organization of a user, e.g. {"bu:sales", "department:ops", "idp:app-users"}.

        Example only. The actor is usually the identity provider's `sub`, and
        the organization often comes from an application profile endpoint.
        Sync that into your database (or cache it per actor) and return it here.
        """
        return set(self.tenant(tenant_id).get("actor_groups", {}).get(actor_id, []))

    def agent(self, subject: dict) -> dict:
        """The product agent, if this actor may use it (by ID or by group)."""
        tenant = self.tenant(subject["tenant_id"])
        agent = tenant.get("agents", {}).get(subject["agent_id"])
        if agent is None:
            raise Denied(403, "unknown_agent")
        actor = subject["actor_id"]
        if actor in agent.get("actors", []):
            return agent
        if self.actor_groups(subject["tenant_id"], actor) & set(agent.get("allowed_groups", [])):
            return agent
        raise Denied(403, "agent_forbidden")

    def can_use_agent(self, tenant_id: str, actor_id: str, agent_id: str) -> bool:
        try:
            self.agent({"tenant_id": tenant_id, "actor_id": actor_id, "agent_id": agent_id, "session_id": "-"})
            return True
        except Denied:
            return False

    # ---- registry ----------------------------------------------------------

    def bindings(self, subject: dict) -> dict:
        agent = self.agent(subject)
        tools = [{"tool_id": b["tool_id"], "remote_name": b["remote_name"]} for b in agent.get("bindings", [])]
        return {"revision": agent["revision"], "tools": tools}

    def bound_definition(self, subject: dict, tool_id: str) -> dict:
        """Point lookup by tenant + tool ID, only when bound to the agent."""
        agent = self.agent(subject)
        if not any(b["tool_id"] == tool_id for b in agent.get("bindings", [])):
            raise Denied(404, "tool_not_bound")
        definition = self.tenant(subject["tenant_id"]).get("tools", {}).get(tool_id)
        if definition is None:
            raise Denied(404, "unknown_tool")
        out = {"tool_id": tool_id, **definition}
        if not out.get("secret_ref"):
            out.pop("secret_ref", None)
        return out

    def groups(self, subject: dict) -> list[dict]:
        self.agent(subject)
        return [{"id": g["id"], "tool_ids": list(g["tool_ids"])} for g in self.tenant(subject["tenant_id"]).get("groups", [])]

    # ---- credentials -------------------------------------------------------

    def credential_rule(self, tenant_id: str, tool_id: str, secret_ref: str) -> dict:
        for rule in self.tenant(tenant_id).get("credentials", []):
            if rule.get("tool_id") == tool_id and rule.get("secret_ref") == secret_ref:
                return rule
        raise Denied(404, "no_credential_rule")

    # ---- policy ------------------------------------------------------------

    def write_approved(self, subject: dict, tool_id: str) -> bool:
        groups = self.actor_groups(subject["tenant_id"], subject["actor_id"])
        for rule in self.tenant(subject["tenant_id"]).get("write_approvals", []):
            if rule.get("tool_id") != tool_id or subject["agent_id"] not in rule.get("agents", []):
                continue
            if rule_admits(rule, subject["actor_id"], groups):
                return True
        return False

    def public_cache_ttl_ms(self, tenant_id: str, tool_id: str) -> int:
        return int(self.tenant(tenant_id).get("public_cache", {}).get(tool_id, 0))

    def task_policy(self, subject: dict) -> dict | None:
        return self.tenant(subject["tenant_id"]).get("task_policies", {}).get(subject["agent_id"])

    def internet_policy(self, subject: dict) -> dict | None:
        internet = self.tenant(subject["tenant_id"]).get("internet", {})
        policy = internet.get("agents", {}).get(subject["agent_id"], internet.get("default"))
        if policy is None:
            return None
        return {**INTERNET_POLICY_DEFAULTS, **policy}

    def guardrail_terms(self, tenant_id: str) -> list[str]:
        return list(self.tenant(tenant_id).get("guardrail", {}).get("blocked_terms", []))


def rule_admits(rule: dict, actor_id: str, groups: set[str]) -> bool:
    """A rule without `actors` and `groups` admits every actor of the agent."""
    actors, allowed_groups = rule.get("actors"), rule.get("groups")
    if actors is None and allowed_groups is None:
        return True
    return actor_id in (actors or []) or bool(groups & set(allowed_groups or []))


class CatalogStore:
    """Reloads the catalog file when it changes; keeps the last good version."""

    def __init__(self, path: str):
        self.path = path
        self._signature = None
        self._catalog: Catalog | None = None
        self._lock = threading.Lock()
        self.current()

    def current(self) -> Catalog:
        info = os.stat(self.path)
        signature = (info.st_mtime_ns, info.st_size, info.st_ino)
        with self._lock:
            if signature != self._signature:
                try:
                    with open(self.path, "rb") as handle:
                        self._catalog = Catalog(json.load(handle))
                    self._signature = signature
                except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
                    if self._catalog is None:
                        raise
                    print(json.dumps({"event": "catalog_reload_failed", "error": type(error).__name__}), file=sys.stderr, flush=True)
                    self._signature = signature
            return self._catalog


class ServiceToken:
    """Service token read from a file, re-read whenever the file changes."""

    def __init__(self, path: str):
        self.path = path
        self._signature = None
        self._token = b""
        self._lock = threading.Lock()

    def matches(self, presented: str) -> bool:
        try:
            info = os.stat(self.path)
            signature = (info.st_mtime_ns, info.st_size, info.st_ino)
            with self._lock:
                if signature != self._signature:
                    with open(self.path, "rb") as handle:
                        token = handle.read(MAX_SERVICE_TOKEN_BYTES + 1).rstrip(b"\r\n")
                    self._token = token if 16 <= len(token) <= MAX_SERVICE_TOKEN_BYTES else b""
                    self._signature = signature
                token = self._token
        except OSError:
            return False
        return bool(token) and hmac.compare_digest(presented.encode(), token)


# --------------------------------------------------------------------------
# Endpoints. Each receives the catalog, the decoded body and the runtime proof
# header, and returns the exact response object KTO decodes (unknown fields are
# rejected by KTO, so do not add any).
# --------------------------------------------------------------------------


def verify_proof(catalog: Catalog, header: str, subjects: list[dict], required: bool = True) -> None:
    if not header:
        if required:
            raise Denied(401, "runtime_proof_required")
        return
    if not header.startswith(BEARER) or len(header) > 8192:
        raise Denied(401, "runtime_proof_malformed")
    tenant_id, actor_id = catalog.proof.verify(header[len(BEARER):])
    for subject in subjects:
        if subject["tenant_id"] != tenant_id or subject["actor_id"] != actor_id:
            raise Denied(403, "runtime_proof_subject_mismatch")


def check_tool_context(catalog: Catalog, subject: dict, body: dict, effect: bool = False) -> dict:
    """The exact tool context KTO sends must match the bound definition."""
    definition = catalog.bound_definition(subject, body.get("tool_id"))
    if body.get("tool_version") != definition["version"] or body.get("target_ref") != definition["target"] or body.get("remote_name") != definition["remote_name"]:
        raise Denied(409, "tool_context_changed")
    if effect and body.get("effect") != definition["effect"]:
        raise Denied(409, "tool_effect_changed")
    return definition


def identity(catalog: Catalog, body: dict, proof: str) -> dict:
    """KTO `auth.kind: http`. Turns the user's bearer into a verified subject."""
    if not proof.startswith(BEARER):
        raise Denied(401, "runtime_proof_required")
    tenant_id, actor_id = catalog.proof.verify(proof[len(BEARER):])
    subject = {"tenant_id": tenant_id, "actor_id": actor_id, "agent_id": body.get("requested_agent_id"), "session_id": body.get("requested_session_id")}
    subject = subject_of(subject)
    catalog.agent(subject)  # the actor must be allowed to use the requested agent
    return subject


def bindings(catalog: Catalog, body: dict, proof: str) -> dict:
    subject = subject_of(body)
    verify_proof(catalog, proof, [subject], required=False)
    return catalog.bindings(subject)


def metadata(catalog: Catalog, body: dict, proof: str) -> list:
    subject = subject_of(body.get("subject"))
    verify_proof(catalog, proof, [subject], required=False)
    tool_ids = body.get("tool_ids")
    if not isinstance(tool_ids, list) or len(tool_ids) > MAX_TOOL_IDS:
        raise Denied(400, "invalid_tool_ids")
    entries = []
    bound = {b["tool_id"] for b in catalog.bindings(subject)["tools"]}
    tools = catalog.tenant(subject["tenant_id"]).get("tools", {})
    for tool_id in dict.fromkeys(t for t in tool_ids if isinstance(t, str)):
        if tool_id in bound and tool_id in tools:
            t = tools[tool_id]
            entries.append({"tool_id": tool_id, "name": t["name"], "description": t["description"], "version": t["version"]})
    return entries


def definition(catalog: Catalog, body: dict, proof: str) -> dict:
    subject = subject_of(body.get("subject"))
    verify_proof(catalog, proof, [subject], required=False)
    return catalog.bound_definition(subject, body.get("tool_id"))


def groups(catalog: Catalog, body: dict, proof: str) -> dict:
    subject = subject_of(body.get("subject"))
    verify_proof(catalog, proof, [subject])
    return {"groups": catalog.groups(subject)}


def read_secret(source: dict) -> str:
    """Resolve a credential source. Replace with your secret manager."""
    if "env" in source:
        value = os.environ.get(source["env"], "")
    elif "file" in source:
        try:
            with open(source["file"], "rb") as handle:
                value = handle.read(MAX_CREDENTIAL_BYTES + 1).decode().rstrip("\r\n")
        except (OSError, UnicodeDecodeError):
            value = ""
    else:
        value = ""
    if not value or len(value) > MAX_CREDENTIAL_BYTES:
        raise Denied(503, "credential_unavailable")
    return value


def credential(catalog: Catalog, body: dict, proof: str) -> dict:
    subject = subject_of(body.get("subject"))
    chain = chain_of(subject, body.get("delegation"))
    if chain[-1] != subject:
        raise Denied(403, "delegation_mismatch")
    verify_proof(catalog, proof, chain)
    tool = check_tool_context(catalog, subject, body)
    if not tool.get("secret_ref") or body.get("secret_ref") != tool["secret_ref"]:
        raise Denied(409, "secret_ref_changed")
    rule = catalog.credential_rule(subject["tenant_id"], tool["tool_id"], tool["secret_ref"])
    groups_of_actor = catalog.actor_groups(subject["tenant_id"], subject["actor_id"])
    # Permission intersection: every link must hold the tool and be admitted by
    # the same credential rule. A real platform should also mint a credential
    # scoped to that intersection instead of returning one shared secret.
    for link in chain:
        check_tool_context(catalog, link, body)
        if link["agent_id"] not in rule.get("agents", [link["agent_id"]]) or not rule_admits(rule, link["actor_id"], groups_of_actor):
            raise Denied(403, "credential_forbidden")
    return {"credential": read_secret(rule.get("source", {})), "tool_bound": True, "permission_intersection": True}


def authorize(catalog: Catalog, body: dict, proof: str) -> dict:
    subject = subject_of(body.get("subject"))
    chain = chain_of(subject, body.get("delegation"))
    if len(chain) > 1 and subject not in chain:
        raise Denied(403, "delegation_mismatch")
    verify_proof(catalog, proof, chain)
    tool = check_tool_context(catalog, subject, body, effect=True)
    # Add resource-level checks on body["arguments"] here (record ownership,
    # amount limits, ...). Never log the arguments.
    if tool["effect"] == "read":
        return {"allowed": True}
    return {"allowed": catalog.write_approved(subject, tool["tool_id"])}


def cache_policy(catalog: Catalog, body: dict, proof: str) -> dict:
    subject = subject_of(body.get("subject"))
    chain = chain_of(subject, body.get("delegation"))
    if len(chain) > 1 and subject not in chain:
        raise Denied(403, "delegation_mismatch")
    verify_proof(catalog, proof, chain)
    tool = check_tool_context(catalog, subject, body, effect=True)
    ttl_ms = catalog.public_cache_ttl_ms(subject["tenant_id"], tool["tool_id"])
    if tool["effect"] != "read" or not 1 <= ttl_ms <= 30_000:
        raise Denied(403, "not_public")
    revision = catalog.bindings(subject)["revision"]
    return {"classification": "public", "authorization_revision": revision, "ttl_ms": ttl_ms}


def task_policy(catalog: Catalog, body: dict, proof: str) -> dict:
    subject = subject_of(body.get("subject"))
    verify_proof(catalog, proof, [subject])
    catalog.agent(subject)
    policy = catalog.task_policy(subject)
    if policy is None:
        raise Denied(403, "delegation_disabled")
    allowed = [a for a in policy.get("allowed_agents", []) if catalog.can_use_agent(subject["tenant_id"], subject["actor_id"], a)]
    out = {"allowed": True, "allowed_agents": allowed}
    for field, ceiling in TASK_LIMITS.items():
        out[field] = max(0 if field == "max_depth" else 1, min(int(policy.get(field, 1)), ceiling))
    return out


def internet_policy(catalog: Catalog, body: dict, proof: str) -> dict:
    subject = subject_of(body.get("subject"))
    chain = chain_of(subject, body.get("delegation"))
    if chain[-1] != subject:
        raise Denied(403, "delegation_mismatch")
    verify_proof(catalog, proof, chain)
    scoped = []
    for link in chain:
        catalog.agent(link)
        policy = catalog.internet_policy(link)
        if policy is None:
            raise Denied(403, "internet_disabled")
        scoped.append({"subject": link, "policy": policy})
    return {"chain": scoped, "verified": True}


def internet_guardrail(catalog: Catalog, body: dict, proof: str) -> dict:
    chain = body.get("chain")
    stage, content = body.get("stage"), body.get("content")
    if not isinstance(chain, list) or not 0 < len(chain) <= MAX_CHAIN or stage not in GUARDRAIL_STAGES or not isinstance(content, str):
        raise Denied(400, "invalid_guardrail_request")
    subjects = [subject_of(item.get("subject") if isinstance(item, dict) else None) for item in chain]
    verify_proof(catalog, proof, subjects)
    policies = []
    for subject in subjects:
        catalog.agent(subject)
        current = catalog.internet_policy(subject)
        if current is None:
            raise Denied(403, "internet_disabled")
        policies.append(current)  # judge with current policy, not the echoed one
    terms = catalog.guardrail_terms(subjects[0]["tenant_id"])
    for policy in policies:
        terms += policy["blocked_terms"]
    lowered = content.casefold()
    allowed = not any(term.strip().casefold() in lowered for term in terms if term.strip())
    return {
        "allowed": allowed,
        # Retrieved public pages and results may be cached when every policy agrees.
        "public_data": allowed and stage in ("page", "search_result") and all(p["public_cache"] for p in policies),
        # Text leaving the network (a query, a fetch URL) needs explicit approval.
        "external_disclosure_approved": allowed
        and ((stage == "query" and all(p["external_queries"] for p in policies)) or (stage == "fetch_destination" and all(p["fetch_enabled"] for p in policies))),
    }


ROUTES = {
    "/identity": identity,
    "/bindings": bindings,
    "/metadata": metadata,
    "/definition": definition,
    "/groups": groups,
    "/credential": credential,
    "/authorize": authorize,
    "/cache-policy": cache_policy,
    "/task-policy": task_policy,
    "/internet-policy": internet_policy,
    "/internet-guardrail": internet_guardrail,
}


# --------------------------------------------------------------------------
# HTTP layer
# --------------------------------------------------------------------------


class ClientRateLimiter:
    """Token bucket per client address, holding at most max_clients buckets.

    When the map is full, buckets that refilled completely are dropped first,
    then the fullest one: a full bucket and a missing one admit the same."""

    def __init__(self, rate: float, burst: float, max_clients: int = MAX_RATE_CLIENTS, clock=time.monotonic):
        self._rate, self._burst, self._max, self._clock = rate, burst, max_clients, clock
        self._buckets: dict[str, list[float]] = {}
        self._lock = threading.Lock()

    def __len__(self) -> int:
        return len(self._buckets)

    def _level(self, bucket: list[float], now: float) -> float:
        return min(self._burst, bucket[0] + (now - bucket[1]) * self._rate)

    def take(self, client: str) -> float:
        """Return 0 when admitted, else the seconds until a request can pass."""
        with self._lock:
            now = self._clock()
            bucket = self._buckets.get(client)
            if bucket is None:
                if len(self._buckets) >= self._max:
                    self._evict(now)
                bucket = self._buckets[client] = [self._burst, now]
            tokens = self._level(bucket, now)
            bucket[1] = now
            if tokens < 1:
                bucket[0] = tokens
                return (1 - tokens) / self._rate
            bucket[0] = tokens - 1
            return 0.0

    def _evict(self, now: float) -> None:
        for key in [key for key, bucket in self._buckets.items() if self._level(bucket, now) >= self._burst]:
            del self._buckets[key]
        if len(self._buckets) >= self._max:
            del self._buckets[max(self._buckets, key=lambda key: self._level(self._buckets[key], now))]


def bounded_env(name: str, default: int, ceiling: int) -> int:
    """An integer setting from the environment, 1..ceiling."""
    value = int(os.environ.get(name, str(default)))
    if not 1 <= value <= ceiling:
        raise ValueError(f"{name} must be 1..{ceiling}")
    return value


class Handler(BaseHTTPRequestHandler):
    server_version = "kto-reference-provider"
    sys_version = ""
    timeout = REQUEST_TIMEOUT_SECONDS

    def setup(self) -> None:
        super().setup()
        self.read_deadline = threading.Timer(self.timeout, self._stop_reading)
        self.read_deadline.daemon = True
        self.read_deadline.start()

    def _stop_reading(self) -> None:
        with suppress(OSError):
            self.connection.shutdown(socket.SHUT_RD)

    def finish(self) -> None:
        self.read_deadline.cancel()
        super().finish()

    def log_message(self, *_args) -> None:  # the default logger prints request lines
        pass

    def _send(self, status: int, payload, retry_after: float = 0.0) -> None:
        self.read_deadline.cancel()
        body = json.dumps(payload, separators=(",", ":")).encode()
        self.send_response(status)
        if retry_after:
            self.send_header("Retry-After", str(max(1, math.ceil(retry_after))))
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        self._status = status

    def _handle(self, method: str) -> None:
        started, self._status = time.monotonic(), 0
        path = self.path.split("?", 1)[0]
        logged = path if path in ROUTES or path == "/healthz" else "<other>"
        try:
            self._dispatch(method, path)
        except Denied as denied:
            self._send(denied.status, {"error": denied.code}, denied.retry_after)
        except Exception as error:  # noqa: BLE001 (never echo details to the caller)
            print(json.dumps({"event": "internal_error", "path": logged, "error": type(error).__name__}), file=sys.stderr, flush=True)
            self._send(500, {"error": "internal"})
        finally:
            log(method, logged, self._status, started)

    def _dispatch(self, method: str, path: str) -> None:
        if path == "/healthz":
            if method != "GET":
                raise Denied(405, "method_not_allowed")
            self._send(200, {"status": "ok"})
            return
        wait = self.server.rate_limiter.take(self.client_address[0])
        if wait:
            raise Denied(429, "rate_limited", wait)
        endpoint = ROUTES.get(path)
        if endpoint is None:
            raise Denied(404, "not_found")
        if method != "POST":
            raise Denied(405, "method_not_allowed")
        authorization = self.headers.get("Authorization", "")
        if not authorization.startswith(BEARER) or not self.server.service_token.matches(authorization[len(BEARER):]):
            raise Denied(401, "service_token_rejected")
        if self.headers.get("Content-Type", "").split(";", 1)[0].strip().lower() != "application/json":
            raise Denied(415, "json_required")
        length = self.headers.get("Content-Length")
        if length is None or not length.isdigit():
            raise Denied(411, "length_required")
        if int(length) > MAX_BODY_BYTES:
            raise Denied(413, "body_too_large")
        raw = self.rfile.read(int(length))
        self.read_deadline.cancel()
        if len(raw) != int(length):
            raise Denied(400, "invalid_json")
        try:
            body = json.loads(raw)
        except ValueError:  # includes UnicodeDecodeError
            raise Denied(400, "invalid_json") from None
        if not isinstance(body, dict):
            raise Denied(400, "invalid_json")
        catalog = self.server.catalog.current()
        self._send(200, endpoint(catalog, body, self.headers.get("X-Runtime-Authorization", "")))

    def do_GET(self) -> None:
        self._handle("GET")

    def do_POST(self) -> None:
        self._handle("POST")

    def do_PUT(self) -> None:
        self._handle("PUT")

    def do_PATCH(self) -> None:
        self._handle("PATCH")

    def do_DELETE(self) -> None:
        self._handle("DELETE")


class ProviderServer(ThreadingHTTPServer):
    daemon_threads = False  # server_close() waits for in-flight requests
    block_on_close = True

    def __init__(self, address, catalog: CatalogStore, service_token: ServiceToken, max_inflight: int = DEFAULT_MAX_INFLIGHT, rate_limiter: ClientRateLimiter | None = None):
        super().__init__(address, Handler)
        self.catalog = catalog
        self.service_token = service_token
        self.rate_limiter = ClientRateLimiter(DEFAULT_RATE_PER_SECOND, DEFAULT_RATE_BURST) if rate_limiter is None else rate_limiter
        self._slots = threading.BoundedSemaphore(max_inflight)

    def process_request(self, request, client_address) -> None:
        if not self._slots.acquire(blocking=False):
            try:
                request.settimeout(0.1)
                request.sendall(b"HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            finally:
                self.shutdown_request(request)
            return
        super().process_request(request, client_address)

    def process_request_thread(self, request, client_address) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._slots.release()


def main() -> int:
    token_file = os.environ.get("PROVIDER_TOKEN_FILE", "")
    catalog_file = os.environ.get("PROVIDER_CATALOG", "")
    if not token_file or not catalog_file:
        print("PROVIDER_TOKEN_FILE and PROVIDER_CATALOG are required", file=sys.stderr)
        return 2
    host, _, port = os.environ.get("PROVIDER_LISTEN", "0.0.0.0:8080").rpartition(":")
    limiter = ClientRateLimiter(bounded_env("PROVIDER_RATE_PER_SECOND", DEFAULT_RATE_PER_SECOND, MAX_RATE_PER_SECOND), bounded_env("PROVIDER_RATE_BURST", DEFAULT_RATE_BURST, MAX_RATE_BURST))
    server = ProviderServer((host, int(port)), CatalogStore(catalog_file), ServiceToken(token_file), bounded_env("PROVIDER_MAX_INFLIGHT", DEFAULT_MAX_INFLIGHT, MAX_INFLIGHT), limiter)

    def stop(_signum, _frame) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    print(json.dumps({"event": "listening", "address": f"{host}:{server.server_address[1]}"}), file=sys.stderr, flush=True)
    server.serve_forever()  # NOSONAR plain HTTP by design: TLS/mTLS terminates at the mesh or ingress (README, "Security notes")
    server.server_close()  # waits for in-flight requests (each bounded by the socket timeout)
    print(json.dumps({"event": "stopped"}), file=sys.stderr, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
