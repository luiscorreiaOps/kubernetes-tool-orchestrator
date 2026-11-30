#!/usr/bin/env python3
"""Tool registry bridge: a KTO private provider for platforms that keep tools,
agent bindings and access rules in a document database and run the tools behind
an MCP gateway (or behind serverless functions).

The bridge answers the KTO HTTP provider ports and one optional endpoint:

    /identity /bindings /metadata /definition /authorize /credential   (KTO provider ports)
    /execute                                                            (KTO `http` target, function mode)
    /healthz

Data sources (every table, key, attribute, key format and URL is configurable,
see README.md):

- tools table: HTTP tools with a name, description, `function_signature`
  and an optional stored `input_schema`
- agents table: per agent, a list of tool IDs and a list of MCP bindings
  (server ID, tool names, version, state; only the ready state counts)
- access table: grant rows `PK = <principal key>`, `SK = <prefix><gateway tool name>`
  evaluated as ((user | roles | custom) & agent) | public
- MCP discovery HTTP endpoint: input schemas of MCP server tools
- execution: an MCP gateway as a KTO `mcp` target (default), or two functions
  invoked directly by the bridge

Storage and invocation come from a backend (config `backend`), loaded on demand
so an image only carries the SDK of its own cloud:

    aws     DynamoDB tables, AWS Lambda functions (boto3)            backends/aws.py
    azure   Cosmos DB for NoSQL containers, Azure Functions (HTTPS)  backends/azure.py

The HTTP layer, service token, runtime proof checks and limits are adapted
from examples/reference-provider/provider.py.

Python 3.12+. Configuration (environment):

    BRIDGE_CONFIG        path of the JSON configuration (config.<backend>.example.json)
    BRIDGE_TOKEN_FILE    service token KTO sends as `Authorization: Bearer <token>`
    BRIDGE_LISTEN        host:port, default 0.0.0.0:8080
    BRIDGE_MAX_INFLIGHT  concurrent requests, default 64 (1..256)
    BRIDGE_RATE_PER_SECOND, BRIDGE_RATE_BURST
                         requests per client address, default 50/s with bursts
                         of 100 (ceilings 1000 and 2000); excess gets 429 with
                         Retry-After

Cloud credentials come from the platform's default chain (IRSA or EKS Pod
Identity on AWS, workload identity on Azure). Tokens, credentials, arguments
and results are never logged.
"""

from __future__ import annotations

import ast
import base64
import concurrent.futures
import hashlib
import hmac
import importlib.util
import itertools
import json
import math
import os
import re
import signal
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict
from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_BODY_BYTES = 256 * 1024
MAX_EXECUTE_BODY_BYTES = 320 * 1024  # KTO request envelope
MAX_SERVICE_TOKEN_BYTES = 2048
MAX_CREDENTIAL_BYTES = 8192
MAX_ID_BYTES = 128  # KTO MaxIdentifierBytes
MAX_VERSION_BYTES = 64  # KTO MaxVersionBytes
MAX_DESCRIPTION_BYTES = 1024  # KTO MaxDescriptionBytes
MAX_SCHEMA_BYTES = 16 * 1024  # KTO MaxSchemaBytes
MAX_SCHEMA_DEPTH = 16
MAX_SCHEMA_NODES = 2048
MAX_SCHEMA_COLLECTION = 128
MAX_CHAIN = 5  # KTO MaxTaskDepth (4) + root
MAX_BINDINGS = 128  # KTO MaxBindingsPerAgent
MAX_SELECTED_TOOLS = 512
MAX_MCP_BINDINGS = 128
MAX_DISCOVERY_RESPONSE_BYTES = 1024 * 1024
MAX_ATTRIBUTE_RESPONSE_BYTES = 64 * 1024
MAX_ATTRIBUTE_FIELDS = 16
MAX_ATTRIBUTE_VALUES = 64
MAX_INJECTED_TOOLS = 64
MAX_INJECTED_ARGUMENTS = 16
MAX_SECRET_ALIAS_TOOLS = 64
MAX_SECRET_ALIASES = 16  # KTO MaxSecretAliases
MAX_SECRET_ALIAS_PRINCIPALS = 64
MAX_RESULT_BYTES = 16 * 1024 * 1024  # KTO MaxLargeResultBytes
MAX_SIGNATURE_CHARS = 4096
MAX_SIGNATURE_PARAMS = 64
REQUEST_TIMEOUT_SECONDS = 10
# Per-client request rate (client = TCP peer address), with hard ceilings.
DEFAULT_RATE_PER_SECOND, MAX_RATE_PER_SECOND = 50, 1000
DEFAULT_RATE_BURST, MAX_RATE_BURST = 100, 2000
MAX_RATE_CLIENTS = 1024
DEFAULT_MAX_INFLIGHT, MAX_INFLIGHT = 64, 256
BEARER = "Bearer "
JSON_CONTENT_TYPE = "application/json"
SCHEMA_KEY = "$schema"
SUBJECT_FIELDS = ("tenant_id", "actor_id", "agent_id", "session_id")
DRAFT7 = {"http://json-schema.org/draft-07/schema#", "https://json-schema.org/draft-07/schema#"}
UNSUPPORTED_SCHEMA_KEYWORDS = {"unevaluatedProperties", "unevaluatedItems", "dependentRequired", "dependentSchemas", "prefixItems", "minContains", "maxContains", "contentSchema"}
MCP_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
TEMPLATE_TOKEN = re.compile(r"\{\{|\}\}|\{([a-z_]+)\}")
BACKENDS = ("aws", "azure")
HERE = os.path.dirname(os.path.abspath(__file__))

# Backends import this module as `bridge`; run as a script it is `__main__`.
sys.modules.setdefault("bridge", sys.modules[__name__])


class Denied(Exception):
    """A request the bridge refuses. Only the status and code leave the process."""

    def __init__(self, status: int, code: str, retry_after: float = 0.0):
        super().__init__(code)
        self.status = status
        self.code = code
        self.retry_after = retry_after


def log_event(event: str, **fields) -> None:
    print(json.dumps({"event": event, **fields}, default=str), file=sys.stderr, flush=True)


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
    """Delegation chain (root first) ending with `subject`; `null` outside task plans."""
    if delegation in (None, []):
        return [subject]
    if not isinstance(delegation, list) or len(delegation) > MAX_CHAIN:
        raise Denied(400, "invalid_delegation")
    chain = [subject_of(s) for s in delegation]
    for link in chain:
        if any(link[k] != subject[k] for k in ("tenant_id", "actor_id", "session_id")):
            raise Denied(403, "delegation_mismatch")
    return chain


def get_path(value, path: str | None):
    """Read `a.b.c` from nested dicts. An empty path returns the value itself."""
    if not path:
        return value
    for part in path.split("."):
        if not isinstance(value, dict) or part not in value:
            return None
        value = value[part]
    return value


def truncate_utf8(text: str, limit: int) -> str:
    raw = text.encode()
    if len(raw) <= limit:
        return text
    return raw[:limit].decode(errors="ignore")


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def short_hash(value) -> str:
    return hashlib.sha256(canonical_json(value)).hexdigest()[:16]


def plain(value):
    """Store-deserialized value to plain JSON types (Decimal, set, bytes)."""
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return sorted((plain(v) for v in value), key=lambda v: json.dumps(v, sort_keys=True, default=str))
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(bytes(value)).decode()
    if hasattr(value, "value") and isinstance(value.value, (bytes, bytearray)):  # DynamoDB Binary
        return base64.b64encode(bytes(value.value)).decode()
    return value


def as_list(value) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        return [str(v) for v in value if isinstance(v, (str, int))]
    if isinstance(value, (str, int)):
        return [str(value)]
    return []


class TTLCache:
    """Small thread-safe LRU cache with a per-entry lifetime."""

    def __init__(self, ttl_seconds: float, max_entries: int = 1024):
        self.ttl = float(ttl_seconds)
        self.max_entries = max_entries
        self._data: OrderedDict = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key):
        if self.ttl <= 0:
            return None
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return None
            expires, value = entry
            if expires < time.monotonic():
                del self._data[key]
                return None
            self._data.move_to_end(key)
            return value

    def put(self, key, value) -> None:
        if self.ttl <= 0:
            return
        with self._lock:
            self._data[key] = (time.monotonic() + self.ttl, value)
            self._data.move_to_end(key)
            while len(self._data) > self.max_entries:
                self._data.popitem(last=False)


# --------------------------------------------------------------------------
# Runtime proof (adapted from the reference provider). KTO forwards the end
# user's bearer in X-Runtime-Authorization. A service token alone never
# authorizes a user action.
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Identity:
    """What a verified user bearer proves: tenant, actor (`sub`), groups, custom ID."""

    tenant_id: str
    actor_id: str
    groups: tuple[str, ...] = ()
    custom_id: str = ""
    chat_session_id: str = ""


def claim_groups(claims: dict, names: list[str], limit: int = 256) -> tuple[str, ...]:
    out: list[str] = []
    for name in names:
        # Prefer a literal dotted claim, but also support nested IdP claims.
        value = claims[name] if name in claims else get_path(claims, name)
        for group in as_list(value):
            if valid_text(group, 256) and group not in out:
                out.append(group)
    if len(out) > limit:
        log_event("groups_truncated", count=len(out), limit=limit)
    return tuple(out[:limit])


class StaticProof:
    """Test fixture: bearer tokens held in environment variables. Never in production."""

    def __init__(self, config: dict):
        self.identities = []
        for item in config.get("identities", []):
            chat = item.get("chat_session_id")
            if not all(valid_text(item.get(field)) for field in ("token_env", "tenant_id", "actor_id")) or (chat is not None and not valid_text(chat)):
                raise ValueError("invalid static identity")
            self.identities.append(item)

    def verify(self, token: str) -> Identity:
        match = None
        for item in self.identities:
            expected = os.environ.get(item["token_env"], "")
            if len(expected) >= 24 and hmac.compare_digest(token.encode(), expected.encode()):
                match = item
        if match is None:
            raise Denied(401, "runtime_proof_rejected")
        custom = match.get("custom_id", "")
        return Identity(match["tenant_id"], match["actor_id"], claim_groups(match, ["groups"]), custom if valid_text(custom) else "", match.get("chat_session_id", ""))


SHA256_DIGEST_INFO = bytes.fromhex("3031300d060960864801650304020105000420")


def b64url(data: str) -> bytes:
    return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4))


def b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class OIDCProof:
    """Verifies an RS256 OIDC access token: signature (JWKS), issuer, audience,
    expiry and not-before. The actor is `actor_claim` (default `sub`); groups
    come from `group_claims` (default `groups`)."""

    def __init__(self, config: dict):
        self.issuer = config["issuer"]
        self.audience = config["audience"]
        self.jwks_url = config.get("jwks_url", "")
        self.jwks_file = config.get("jwks_file", "")
        self.tenant_id = config.get("tenant_id", "")
        self.tenant_claim = config.get("tenant_claim", "")
        self.actor_claim = config.get("actor_claim", "sub")
        self.group_claims = list(config.get("group_claims", ["groups"]))
        self.custom_id_claim = config.get("custom_id_claim") or ""
        # Optional: when set, the token must carry the chat it may act in and
        # requests are bound to it. Without it the requested chat is used,
        # scoped to the verified actor.
        self.chat_session_claim = config.get("chat_session_claim") or ""
        if self.chat_session_claim and not valid_text(self.chat_session_claim, 64):
            raise ValueError("invalid chat_session_claim")
        self.leeway = int(config.get("leeway_seconds", 60))
        if not (self.jwks_url or self.jwks_file) or not (self.tenant_id or self.tenant_claim):
            raise ValueError("oidc proof needs jwks_url or jwks_file and tenant_id or tenant_claim")
        allow_http = config.get("allow_http_jwks", False)
        if not isinstance(allow_http, bool):
            raise ValueError("allow_http_jwks must be a boolean")  # noqa: TRY004 (configuration errors are ValueError)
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

    def verify(self, token: str) -> Identity:
        header_b64, payload_b64, header, claims, signature = self._decode(token)
        key = self._jwks().get(header.get("kid", ""))
        if key is None:
            raise Denied(401, "runtime_proof_unknown_key")
        self._check_signature(key, f"{header_b64}.{payload_b64}", signature)
        return self._identity(claims)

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
        suffix = SHA256_DIGEST_INFO + hashlib.sha256(signed.encode()).digest()
        expected = b"\x00\x01" + b"\xff" * (size - 3 - len(suffix)) + b"\x00" + suffix
        recovered = pow(int.from_bytes(signature, "big"), exponent, modulus).to_bytes(size, "big")
        if not hmac.compare_digest(recovered, expected):
            raise Denied(401, "runtime_proof_signature")

    def _identity(self, claims: dict) -> Identity:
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
        chat = ""
        if self.chat_session_claim:
            chat = claims[self.chat_session_claim] if self.chat_session_claim in claims else get_path(claims, self.chat_session_claim)
        if not valid_text(actor) or not valid_text(tenant) or (self.chat_session_claim and not valid_text(chat)):
            raise Denied(401, "runtime_proof_claims")
        custom = claims.get(self.custom_id_claim) if self.custom_id_claim else ""
        return Identity(tenant, actor, claim_groups(claims, self.group_claims), custom if valid_text(custom) else "", chat)


def proof_verifier(config: dict):
    mode = config.get("mode", "oidc")
    if mode == "static":
        return StaticProof(config)
    if mode == "oidc":
        return OIDCProof(config)
    raise ValueError("runtime_proof.mode must be static or oidc")


class SecretFile:
    """A secret read from a file and re-read whenever the file changes."""

    def __init__(self, path: str, minimum: int = 16, maximum: int = MAX_SERVICE_TOKEN_BYTES):
        self.path = path
        self.minimum, self.maximum = minimum, maximum
        self._signature = None
        self._value = b""
        self._lock = threading.Lock()

    def value(self) -> bytes:
        try:
            info = os.stat(self.path)
            signature = (info.st_mtime_ns, info.st_size, info.st_ino)
            with self._lock:
                if signature != self._signature:
                    with open(self.path, "rb") as handle:
                        token = handle.read(self.maximum + 1).rstrip(b"\r\n")
                    self._value = token if self.minimum <= len(token) <= self.maximum else b""
                    self._signature = signature
                return self._value
        except OSError:
            return b""

    def matches(self, presented: str) -> bool:
        token = self.value()
        return bool(token) and hmac.compare_digest(presented.encode(), token)


# --------------------------------------------------------------------------
# function_signature -> JSON Schema
# --------------------------------------------------------------------------


class SignatureError(ValueError):
    """The signature cannot be converted; the tool is quarantined."""


SIGNATURE_PATTERN = re.compile(r"^\s*(?P<name>[A-Za-z_][\w.\-]*)\s*\((?P<params>.*)\)\s*(?:->\s*(?P<ret>.+?))?\s*$", re.DOTALL)
SIMPLE_TYPES = {
    "str": {"type": "string"},
    "bytes": {"type": "string"},
    "int": {"type": "integer"},
    "float": {"type": "number"},
    "decimal": {"type": "number"},
    "bool": {"type": "boolean"},
    "list": {"type": "array"},
    "tuple": {"type": "array"},
    "set": {"type": "array"},
    "frozenset": {"type": "array"},
    "sequence": {"type": "array"},
    "iterable": {"type": "array"},
    "dict": {"type": "object"},
    "mapping": {"type": "object"},
    "any": {},
    "object": {},
    "none": {"type": "null"},
    "nonetype": {"type": "null"},
}
ARRAY_GENERICS = {"list", "set", "frozenset", "sequence", "iterable", "tuple"}
MAP_GENERICS = {"dict", "mapping"}


def _type_name(node) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):  # typing.List -> List
        return node.attr
    return None


def _unknown(label: str) -> dict:
    return {"description": f"Value of type {truncate_utf8(label, 64)}"}


def _nullable(schema: dict) -> dict:
    if schema == {} or schema.get("type") == "null":
        return schema
    return {"anyOf": [schema, {"type": "null"}]}


def _union(members: list[tuple[dict, bool]]) -> tuple[dict, bool]:
    optional = any(o or s.get("type") == "null" for s, o in members)
    schemas = []
    for schema, _ in members:
        if schema.get("type") == "null" or schema in schemas:
            continue
        schemas.append(schema)
    if not schemas:
        return {"type": "null"}, True
    if any(s == {} for s in schemas):
        return {}, optional
    merged = schemas[0] if len(schemas) == 1 else {"anyOf": schemas}
    return (_nullable(merged) if optional else merged), optional


def _literal_values(node) -> list:
    elements = node.elts if isinstance(node, ast.Tuple) else [node]
    values = []
    for element in elements:
        try:
            value = ast.literal_eval(element)
        except (ValueError, TypeError, SyntaxError, RecursionError):
            raise SignatureError("unsupported Literal value") from None
        if not isinstance(value, (str, int, float, bool)) and value is not None:
            raise SignatureError("unsupported Literal value")
        values.append(value)
    return values


def annotation_schema(node, depth: int = 0) -> tuple[dict, bool]:
    """Return (schema, optional) for one annotation node."""
    if depth > 8:
        raise SignatureError("annotation too deep")
    if node is None:
        return {}, False
    if isinstance(node, ast.Constant):
        return _constant_schema(node.value, depth)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):  # x | None
        return _union([annotation_schema(node.left, depth + 1), annotation_schema(node.right, depth + 1)])
    name = _type_name(node)
    if name is not None:
        return _named_schema(name)
    if isinstance(node, ast.Subscript):
        return _generic_schema(node, depth)
    raise SignatureError("unsupported annotation")


def _constant_schema(value, depth: int) -> tuple[dict, bool]:
    if value is None:
        return {"type": "null"}, True
    if isinstance(value, str) and len(value) <= 256:  # forward reference "List[str]"
        try:
            inner = ast.parse(value, mode="eval").body
        except (SyntaxError, ValueError, RecursionError):
            return _unknown(value), False
        return annotation_schema(inner, depth + 1)
    raise SignatureError("unsupported annotation constant")


def _named_schema(name: str) -> tuple[dict, bool]:
    known = SIMPLE_TYPES.get(name.lower())
    if known is None:
        return _unknown(name), False
    return dict(known), known.get("type") == "null"


def _generic_schema(node: ast.Subscript, depth: int) -> tuple[dict, bool]:
    base = (_type_name(node.value) or "").lower()
    args = node.slice.elts if isinstance(node.slice, ast.Tuple) else [node.slice]
    if base == "optional":
        if len(args) != 1:
            raise SignatureError("Optional takes one type")
        schema, _ = annotation_schema(args[0], depth + 1)
        return _nullable(schema), True
    if base == "union":
        return _union([annotation_schema(a, depth + 1) for a in args])
    if base == "literal":
        values = _literal_values(node.slice)
        return {"enum": values}, None in values
    if base == "annotated":
        return annotation_schema(args[0], depth + 1)
    if base in ARRAY_GENERICS:
        return _array_schema(base, args, depth)
    if base in MAP_GENERICS:
        return _map_schema(args, depth)
    return _unknown(ast.unparse(node)), False


def _array_schema(base: str, args: list, depth: int) -> tuple[dict, bool]:
    homogeneous = len(args) == 2 and isinstance(args[1], ast.Constant) and args[1].value is Ellipsis  # Tuple[int, ...]
    if base == "tuple" and not homogeneous and len(args) != 1:
        return {"type": "array"}, False
    items, _ = annotation_schema(args[0], depth + 1)
    return ({"type": "array", "items": items} if items else {"type": "array"}), False


def _map_schema(args: list, depth: int) -> tuple[dict, bool]:
    if len(args) != 2:
        return {"type": "object"}, False
    values, _ = annotation_schema(args[1], depth + 1)
    return ({"type": "object", "additionalProperties": values} if values else {"type": "object"}), False


def signature_to_schema(signature) -> dict:
    """Convert `name(param: type = default, ...) -> ret` into an object schema.

    Required properties are parameters without a default whose type is not
    Optional. Unknown types become {} with a description. `**kwargs` allows
    additional properties; `*args` cannot be expressed and is rejected.
    """
    arguments = _parse_signature(signature)
    properties, required = {}, []
    for arg, default in _parameters(arguments):
        if arg.arg in properties:
            raise SignatureError("duplicate parameter")
        schema, optional = annotation_schema(arg.annotation)
        schema = dict(schema)
        if default is not None:
            _set_default(schema, default)
        elif not optional:
            required.append(arg.arg)
        properties[arg.arg] = schema
    out = {"type": "object", "properties": properties, "additionalProperties": arguments.kwarg is not None}
    if required:
        out["required"] = required
    check_schema(out)
    return out


def _parse_signature(signature) -> ast.arguments:
    if not isinstance(signature, str) or not signature.strip() or len(signature) > MAX_SIGNATURE_CHARS:
        raise SignatureError("missing or oversized signature")
    match = SIGNATURE_PATTERN.match(signature)
    if match is None:
        raise SignatureError("signature is not name(params) -> type")
    source = f"def _tool({match['params']}) -> {match['ret'] or 'None'}:\n    pass\n"
    try:
        tree = ast.parse(source, mode="exec")
    except (SyntaxError, ValueError, RecursionError, MemoryError):
        raise SignatureError("signature does not parse") from None
    if len(tree.body) != 1 or not isinstance(tree.body[0], ast.FunctionDef) or tree.body[0].decorator_list:
        raise SignatureError("signature does not parse")
    arguments = tree.body[0].args
    if arguments.vararg is not None:
        raise SignatureError("*args cannot be expressed as named arguments")
    return arguments


def _parameters(arguments: ast.arguments) -> list[tuple[ast.arg, ast.expr | None]]:
    """(parameter, default node) pairs, without a leading self/cls."""
    positional = arguments.posonlyargs + arguments.args
    defaults = [None] * (len(positional) - len(arguments.defaults)) + list(arguments.defaults)
    params = list(zip(positional, defaults)) + list(zip(arguments.kwonlyargs, arguments.kw_defaults))
    if params and params[0][0].arg in ("self", "cls"):
        params = params[1:]
    if len(params) > MAX_SIGNATURE_PARAMS:
        raise SignatureError("too many parameters")
    return params


def _set_default(schema: dict, default: ast.expr) -> None:
    """Record a literal, JSON-serializable default; anything else is left out."""
    try:
        value = ast.literal_eval(default)
        json.dumps(value)
    except (ValueError, TypeError, SyntaxError, RecursionError):
        return
    if value is not None:
        schema["default"] = value


def check_schema(schema) -> None:
    """Approximate KTO's schema envelope (pkg/orchestrator limits.go)."""
    if not isinstance(schema, dict) or schema.get("type") != "object":
        raise SignatureError("object schema required")
    if len(canonical_json(schema)) > MAX_SCHEMA_BYTES:
        raise SignatureError("schema too large")
    _walk_schema(schema, 0, itertools.count(1))


def _walk_schema(value, depth: int, nodes: itertools.count) -> None:
    if next(nodes) > MAX_SCHEMA_NODES or depth > MAX_SCHEMA_DEPTH:
        raise SignatureError("schema too deep or too large")
    if isinstance(value, dict):
        if len(value) > MAX_SCHEMA_COLLECTION:
            raise SignatureError("schema collection too large")
        for key, item in value.items():
            _check_schema_keyword(key, item)
            _walk_schema(item, depth + 1, nodes)
    elif isinstance(value, list):
        if len(value) > MAX_SCHEMA_COLLECTION:
            raise SignatureError("schema collection too large")
        for item in value:
            _walk_schema(item, depth + 1, nodes)


def _check_schema_keyword(key: str, value) -> None:
    if key == SCHEMA_KEY:
        if value not in DRAFT7:
            raise SignatureError("schema dialect is not draft-07")
    elif key.startswith("$") and key != "$comment":
        raise SignatureError("schema references are not supported")
    elif key in UNSUPPORTED_SCHEMA_KEYWORDS:
        raise SignatureError("schema keyword not supported")


def normalize_schema(schema) -> dict:
    """Accept a stored or discovered schema (object or JSON string) that KTO can serve."""
    if isinstance(schema, str):
        try:
            schema = json.loads(schema)
        except ValueError:
            raise SignatureError("input_schema is not JSON") from None
    schema = plain(schema)
    if isinstance(schema, dict) and schema.get(SCHEMA_KEY) not in (None, *DRAFT7):
        schema = {k: v for k, v in schema.items() if k != SCHEMA_KEY}  # 2020-12 marker on a simple schema
    check_schema(schema)
    return schema




# --------------------------------------------------------------------------
# Templates (names, access keys, function payload)
# --------------------------------------------------------------------------


def template_names(template) -> set[str]:
    names: set[str] = set()
    if isinstance(template, str):
        names.update(m.group(1) for m in TEMPLATE_TOKEN.finditer(template) if m.group(1))
    elif isinstance(template, dict):
        for key, value in template.items():
            names |= template_names(key) | template_names(value)
    elif isinstance(template, list):
        for value in template:
            names |= template_names(value)
    return names


def render_text(template: str, values: dict) -> str:
    def replace(match):
        token = match.group(0)
        if token == "{{":
            return "{"
        if token == "}}":
            return "}"
        value = values[match.group(1)]
        return value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))

    return TEMPLATE_TOKEN.sub(replace, template)


def render_template(template, values: dict):
    """Render a JSON template. A string that is exactly one placeholder takes the
    value's JSON type (`"{arguments}"` becomes the arguments object); other
    strings are text substitutions. `{{` and `}}` escape braces."""
    if isinstance(template, str):
        match = TEMPLATE_TOKEN.fullmatch(template)
        if match and match.group(1):
            return values[match.group(1)]
        return render_text(template, values)
    if isinstance(template, dict):
        return {render_text(k, values): render_template(v, values) for k, v in template.items()}
    if isinstance(template, list):
        return [render_template(v, values) for v in template]
    return template


def expand_key_templates(templates: list[str], values: dict[str, list[str]], limit: int) -> list[str]:
    """Expand `PREFIX#{var}` for every value of each variable; templates whose
    variables have no value are skipped. Order is kept, duplicates removed."""
    out: list[str] = []
    for template in templates:
        combos = [{}]
        for name in sorted(template_names(template)):
            options = [v for v in values.get(name, []) if valid_text(v, 256)]
            combos = [{**c, name: v} for c in combos for v in options]
        for combo in combos:
            key = render_text(template, combo)
            if key not in out:
                out.append(key)
    if len(out) > limit:
        log_event("access_keys_truncated", count=len(out), limit=limit)
        out = out[:limit]
    return out


# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------

NAME_PLACEHOLDERS = {"http": {"tool_id", "tool_name"}, "mcp": {"mcp_id", "mcp_target", "mcp_tool_name"}}
FUNCTION_PLACEHOLDERS = {"tool_id", "tool_name", "mcp_id", "mcp_tool_name", "gateway_tool_name", "arguments", "sub", "tenant_id", "agent_id", "session_id", "invocation_id"}
DEFAULTS = {
    "backend": "aws",
    "tenant_id": "",
    "runtime_proof": {"mode": "oidc", "group_claims": ["groups"], "custom_id_claim": None},
    "tables": {
        "tools": {"name": "tools", "key": "tool_id"},
        "agents": {"name": "agents", "key": "id", "tool_ids_path": "tool_ids", "additional_tool_ids_paths": [], "mcp_bindings_path": "mcp_bindings", "active_path": None},
        # User-owned MCP servers (for example imported from OpenAPI). Disabled when name is null.
        "user_mcp": {
            "name": None,
            "key": "id",
            "owner": "owner",
            "visibility": "visibility",
            "private_value": "private",
            "operations": "operations",
            "access_rule_for_private": False,
        },
    },
    "operation_fields": {"tool_name": "tool_name", "description": "description", "input_schema": "input_schema", "published_tool_id": "published_tool_id"},
    "tool_fields": {
        "name": "name",
        "display_name": "display_name",
        "description": "description",
        "signature": "function_signature",
        "input_schema": "input_schema",
        "active": "is_active",
        "effect": None,
        "version_exclude": ["updated_at", "last_used_at"],
    },
    "mcp_binding_fields": {"mcp_id": "mcp_id", "tool_names": "tool_names", "version": "version", "state": "state", "ready_value": "ready"},
    # Gateway naming convention: the tool name the gateway, its request
    # interceptor and the access rows use (default `{target}___{tool}`).
    "naming": {"http": "http-tools___{tool_name}", "mcp": "{mcp_target}___{mcp_tool_name}", "mcp_targets": {}},
    "discovery": {
        "base_url": "",
        "allow_http": False,
        "timeout_seconds": 2,
        "path": "/mcp/{mcp_id}/tools",
        "auth": "user",
        "service_token_file": None,
        "cache_seconds": 60,
        "require_version_match": True,
        "fields": {"items": "items", "version": "version", "tool_name": "tool_name", "display_name": "display_name", "description": "description", "input_schema": "input_schema", "schema_fingerprint": "schema_fingerprint"},
    },
    "access": {
        "mode": "enforce",
        "table": "tool-access",
        "partition_attribute": "PK",
        "sort_attribute": "SK",
        "resource_prefix": "RES#",
        "subject_templates": ["USER#{sub}", "ROLE#{group}", "CUSTOM#{custom_id}"],
        "agent_template": "AGENT#{agent_id}",
        "public_keys": ["PUBLIC#all"],
        "max_principals": 64,
        "cache_seconds": 5,
        "identity_cache_seconds": 60,
    },
    "effects": {"default": "read", "write_tools": []},
    "kto": {"write_policy": "deny"},
    "execution": {
        "mode": "gateway",
        "gateway": {"target": "mcp-gateway", "secret_ref": "user-token"},
        "function": {
            "target": "function-tools",
            "auth": {"mode": "network", "secret_ref": "execution-ticket", "key_file": None, "replay_store": None, "ttl_seconds": 60},
            "timeout_seconds": 30,
            # Each backend reads its own fields: `name`/`qualifier` (aws), `url` (azure).
            "functions": {"http": {"name": "http-tools", "qualifier": None, "url": None}, "mcp": {"name": "mcp-tools", "qualifier": None, "url": None}},
            "payload": "{arguments}",
            "client_context": {"tool_name": "{gateway_tool_name}"},
            "response": {"result_path": "", "parse_json_string": True, "status_path": None, "error_path": None, "function_error": "fail"},
        },
    },
    # Organizational attributes of the user (for example business unit, squad
    # or allowed knowledge bases) from an endpoint that accepts the user bearer.
    # `fields` maps an attribute name to a dot path in its JSON answer; names
    # can be used in access.subject_templates and injected_arguments.
    "attributes": {"url": None, "allow_http": False, "timeout_seconds": 2, "cache_seconds": 60, "fields": {}},
    # KTO tool ID -> {argument: attribute}: values KTO writes into the tool's
    # arguments for this user, removed from the schema the model sees.
    "injected_arguments": {},
    # KTO tool ID -> {alias: {"subs": [...], "groups": [...], "agents": [...]}}:
    # GetVault aliases granted on the definition to a user whose `sub` is in
    # `subs` or who holds one of `groups`, optionally only for the listed agents.
    "secret_aliases": {},
    "cache": {"tool_seconds": 2},
    "workers": 16,
}


def merge(defaults: dict, override: dict | None) -> dict:
    out = dict(defaults)
    for key, value in (override or {}).items():
        out[key] = merge(out[key], value) if isinstance(out.get(key), dict) and isinstance(value, dict) and key not in ("mcp_targets", "containers") else value
    return out


def load_backend(name: str):
    """The backend module `backends/<name>.py`, loaded from this file's directory
    (the image runs with `python -I`, which keeps that directory off sys.path)."""
    if name not in BACKENDS:
        raise ValueError(f"backend must be one of {list(BACKENDS)}")
    module_name = f"registry_bridge_backend_{name}"
    module = sys.modules.get(module_name)
    if module is None:
        spec = importlib.util.spec_from_file_location(module_name, os.path.join(HERE, "backends", f"{name}.py"))
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
    return module


def load_config(raw: dict) -> dict:
    config = merge(DEFAULTS, raw)
    backend = load_backend(config["backend"])
    config = merge(backend.CONFIG_DEFAULTS, config)
    if not valid_text(config["tenant_id"]):
        raise ValueError("tenant_id is required")
    for kind, allowed in NAME_PLACEHOLDERS.items():
        if not valid_text(config["naming"][kind]) or not template_names(config["naming"][kind]) <= allowed:
            raise ValueError(f"naming.{kind} must be a template over {sorted(allowed)}")
    _check_attributes(config)
    _check_secret_aliases(config["secret_aliases"])
    _check_access(config["access"], set(config["attributes"]["fields"]))
    _check_execution(config["execution"])
    if config["effects"]["default"] not in ("read", "write") or config["kto"]["write_policy"] not in ("deny", "allow_bound"):
        raise ValueError("effects.default must be read or write; kto.write_policy deny or allow_bound")
    _check_discovery(config["discovery"])
    paths = config["tables"]["agents"]["additional_tool_ids_paths"]
    if not isinstance(paths, list) or len(paths) > 8 or any(not valid_text(path, 128) for path in paths):
        raise ValueError("additional_tool_ids_paths must contain at most eight field paths")
    backend.check_config(config)
    return config


def check_url(url, allow_http, label: str) -> None:
    """An https URL with a host (http only when `allow_http` is exactly true)."""
    parts = urllib.parse.urlsplit(url if isinstance(url, str) else "")
    if parts.scheme not in ({"https", "http"} if allow_http is True else {"https"}) or not parts.netloc:
        raise ValueError(f"{label} must be an https URL (http only with allow_http: true)")


def _check_access(access: dict, attributes: set[str]) -> None:
    if access["mode"] not in ("enforce", "agent_only"):
        raise ValueError("access.mode must be enforce or agent_only")
    subject_vars = {"sub", "group", "custom_id"} | attributes
    for template in access["subject_templates"]:
        if not template_names(template) <= subject_vars:
            raise ValueError(f"unknown placeholder in access.subject_templates {template!r}")
    if template_names(access["agent_template"]) != {"agent_id"}:
        raise ValueError("access.agent_template must use {agent_id}")


ATTRIBUTE_NAME = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
ARGUMENT_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")


def _check_attributes(config: dict) -> None:
    attributes, injected = config["attributes"], config["injected_arguments"]
    fields = attributes["fields"]
    if not isinstance(fields, dict) or len(fields) > MAX_ATTRIBUTE_FIELDS or any(
        not ATTRIBUTE_NAME.match(str(name)) or name in ("sub", "group", "custom_id", "agent_id") or not valid_text(path, 128) for name, path in fields.items()
    ):
        raise ValueError("attributes.fields maps at most 16 lowercase names (not sub, group, custom_id, agent_id) to field paths")
    if attributes["url"] is not None:
        check_url(attributes["url"], attributes["allow_http"], "attributes.url")
    if not 1 <= int(attributes["timeout_seconds"]) <= 10 or not 0 <= int(attributes["cache_seconds"]) <= 600:
        raise ValueError("attributes.timeout_seconds must be 1..10 and cache_seconds 0..600")
    if fields and attributes["url"] is None:
        raise ValueError("attributes.fields requires attributes.url")
    if not isinstance(injected, dict) or len(injected) > MAX_INJECTED_TOOLS:
        raise ValueError("injected_arguments maps at most 64 tool IDs")
    for tool_id, mapping in injected.items():
        if not valid_text(tool_id) or not isinstance(mapping, dict) or not 1 <= len(mapping) <= MAX_INJECTED_ARGUMENTS or any(
            not ARGUMENT_NAME.match(str(argument)) or attribute not in fields for argument, attribute in mapping.items()
        ):
            raise ValueError(f"injected_arguments.{tool_id} maps 1..16 argument names to configured attributes")


SECRET_ALIAS_NAME = re.compile(r"^[a-z][a-z0-9_.-]{0,62}$")  # KTO secretAliasName
SECRET_ALIAS_RULE_KEYS = ("subs", "groups", "agents")


def _check_secret_aliases(aliases) -> None:
    if not isinstance(aliases, dict) or len(aliases) > MAX_SECRET_ALIAS_TOOLS:
        raise ValueError("secret_aliases maps at most 64 tool IDs")
    for tool_id, rules in aliases.items():
        if not valid_text(tool_id) or not isinstance(rules, dict) or not 1 <= len(rules) <= MAX_SECRET_ALIASES:
            raise ValueError(f"secret_aliases.{tool_id} maps 1..16 alias names to grant rules")
        for alias, rule in rules.items():
            if not isinstance(alias, str) or not SECRET_ALIAS_NAME.fullmatch(alias) or not _valid_alias_rule(rule):
                raise ValueError(
                    f"secret_aliases.{tool_id}.{alias}: the name must match [a-z][a-z0-9_.-]{{0,62}} and the rule "
                    "may only hold subs, groups and agents (lists of at most 64 IDs), with subs or groups not empty"
                )


def _valid_alias_rule(rule) -> bool:
    if not isinstance(rule, dict) or not set(rule) <= set(SECRET_ALIAS_RULE_KEYS):
        return False
    for key in SECRET_ALIAS_RULE_KEYS:
        values = rule.get(key, [])
        if not isinstance(values, list) or len(values) > MAX_SECRET_ALIAS_PRINCIPALS or not all(valid_text(v) for v in values):
            return False
    return bool(rule.get("subs") or rule.get("groups"))


def _check_execution(execution: dict) -> None:
    if execution["mode"] not in ("gateway", "function"):
        raise ValueError("execution.mode must be gateway or function")
    function = execution["function"]
    for kind in ("http", "mcp"):
        if not valid_text(function["functions"][kind].get("name"), 256):
            raise ValueError(f"execution.function.functions.{kind}.name is required")
    unknown = (template_names(function["payload"]) | template_names(function["client_context"])) - FUNCTION_PLACEHOLDERS
    if unknown:
        raise ValueError(f"unknown placeholders in execution.function payload/client_context: {sorted(unknown)}")
    if function["auth"]["mode"] not in ("network", "ticket"):
        raise ValueError("execution.function.auth.mode must be network or ticket")
    auth = function["auth"]
    if execution["mode"] == "function" and auth["mode"] == "ticket":
        if not auth.get("key_file") or not valid_text(auth.get("replay_store"), 255):
            raise ValueError("execution.function.auth requires key_file and replay_store in ticket mode")
        if type(auth["ttl_seconds"]) is not int or not 1 <= auth["ttl_seconds"] <= 60:
            raise ValueError("execution ticket ttl_seconds must be 1..60")
    if not 1 <= int(function["timeout_seconds"]) <= 30:
        raise ValueError("execution.function.timeout_seconds must be 1..30")
    if function["response"]["function_error"] not in ("fail", "result"):
        raise ValueError("execution.function.response.function_error must be fail or result")
    for target in (execution["gateway"]["target"], function["target"]):
        if not valid_text(target):
            raise ValueError("execution target aliases are required")


def _check_discovery(discovery: dict) -> None:
    if discovery["auth"] not in ("user", "service"):
        raise ValueError("discovery.auth must be user or service")
    if "{mcp_id}" not in discovery["path"]:
        raise ValueError("discovery.path must contain {mcp_id}")
    check_url(discovery["base_url"], discovery["allow_http"], "discovery.base_url")


# --------------------------------------------------------------------------
# Data sources. The store (backend) answers two reads:
#
#   get(table, {key_attribute: value}, consistent) -> item | None
#   sort_keys(table, partition_attribute, value, sort_attribute, prefix, max_pages) -> set[str]
#
# and the invoker one call:
#
#   invoker(function, payload, context) -> (status, function_error, raw body)
#
# `function` is execution.function.functions.<kind>, `payload` the rendered
# JSON payload, `context` the rendered client_context object.
# --------------------------------------------------------------------------


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


def attribute_values(value) -> list[str]:
    """A string, number or list of them, as at most 64 bounded strings."""
    items = value if isinstance(value, list) else [value]
    out = []
    for item in items[:MAX_ATTRIBUTE_VALUES]:
        if isinstance(item, (str, int)) and not isinstance(item, bool) and valid_text(str(item)):
            out.append(str(item))
    return out


class Attributes:
    """The user's organizational attributes from `GET attributes.url` with the
    user bearer, cached per bearer digest and remembered per user for calls
    that carry no bearer."""

    def __init__(self, config: dict):
        settings = config["attributes"]
        self.url, self.fields = settings["url"], settings["fields"]
        self.timeout = float(settings["timeout_seconds"])
        self.by_token = TTLCache(settings["cache_seconds"], 1024)
        self.by_actor = TTLCache(settings["cache_seconds"], 4096)
        self._opener = urllib.request.build_opener(NoRedirect())

    def get(self, actor_id: str, bearer: str) -> dict | None:
        if not bearer:
            return self.by_actor.get(actor_id)
        key = hashlib.sha256(bearer.encode()).digest()
        values = self.by_token.get(key)
        if values is None:
            values = self._fetch(bearer)
            self.by_token.put(key, values)
        self.by_actor.put(actor_id, values)
        return values

    def _fetch(self, bearer: str) -> dict:
        request = urllib.request.Request(self.url, headers={"Authorization": bearer, "Accept": JSON_CONTENT_TYPE})
        try:
            with self._opener.open(request, timeout=self.timeout) as response:  # scheme checked in load_config
                if response.status != 200:
                    raise Denied(503, "attributes_unavailable")
                raw = response.read(MAX_ATTRIBUTE_RESPONSE_BYTES + 1)
        except urllib.error.HTTPError as error:
            denied = error.code in (401, 403)
            raise Denied(403 if denied else 503, "attributes_denied" if denied else "attributes_unavailable") from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise Denied(503, "attributes_unavailable") from None
        if len(raw) > MAX_ATTRIBUTE_RESPONSE_BYTES:
            raise Denied(503, "attributes_response_too_large")
        try:
            body = json.loads(raw)
        except ValueError:
            raise Denied(503, "attributes_invalid_response") from None
        return {name: attribute_values(get_path(body, path)) for name, path in self.fields.items()}


def without_properties(schema: dict, names) -> dict:
    """The schema without the given top-level properties (and their required entries)."""
    out = dict(schema)
    if isinstance(out.get("properties"), dict):
        out["properties"] = {k: v for k, v in out["properties"].items() if k not in names}
    if isinstance(out.get("required"), list):
        out["required"] = [k for k in out["required"] if k not in names]
    return out


class Discovery:
    """MCP tool discovery over HTTP: `GET {base_url}{path}` per MCP server."""

    def __init__(self, config: dict):
        self.config = config["discovery"]
        self.base = self.config["base_url"].rstrip("/")
        self.timeout = float(self.config["timeout_seconds"])
        self.fields = self.config["fields"]
        token_file = self.config.get("service_token_file")
        self.service_token = SecretFile(token_file) if token_file else None
        self.cache = TTLCache(self.config["cache_seconds"], 256)
        self._opener = urllib.request.build_opener(NoRedirect())

    def _get(self, path: str, authorization: str):
        request = urllib.request.Request(self.base + path, headers={"Authorization": authorization, "Accept": JSON_CONTENT_TYPE})
        try:
            with self._opener.open(request, timeout=self.timeout) as response:  # scheme checked in load_config
                if response.status != 200:
                    raise Denied(503, "discovery_unavailable")
                raw = response.read(MAX_DISCOVERY_RESPONSE_BYTES + 1)
        except urllib.error.HTTPError as error:
            denied = error.code in (401, 403)
            raise Denied(403 if denied else 503, "discovery_denied" if denied else "discovery_unavailable") from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise Denied(503, "discovery_unavailable") from None
        if len(raw) > MAX_DISCOVERY_RESPONSE_BYTES:
            raise Denied(503, "discovery_response_too_large")
        try:
            return json.loads(raw)
        except ValueError:
            raise Denied(503, "discovery_invalid_response") from None

    def tools(self, mcp_id: str, version: str, bearer: str) -> dict:
        """Schemas scoped to the discovery credential, server and version."""
        # Authorize before consulting the cache, including rotated service tokens.
        # Only a digest of the credential is retained, never the bearer itself.
        authorization = self._authorization(bearer)
        cache_key = (mcp_id, version, hashlib.sha256(authorization.encode()).digest())
        cached = self.cache.get(cache_key)
        if cached is not None:
            return cached
        body = self._get(self.config["path"].replace("{mcp_id}", urllib.parse.quote(mcp_id, safe="")), authorization)
        tools = self._tools(body)
        out = {"version": str(get_path(body, self.fields["version"])), "items": tools}
        self.cache.put(cache_key, out)
        return out

    def _authorization(self, bearer: str) -> str:
        if self.config["auth"] != "service":
            if not bearer:
                raise Denied(401, "runtime_proof_required")
            return bearer
        token = self.service_token.value().decode() if self.service_token else ""
        if not token:
            raise Denied(503, "discovery_service_token_missing")
        return BEARER + token

    def _tools(self, body) -> dict:
        items = get_path(body, self.fields["items"]) if isinstance(body, dict) else None
        if not isinstance(items, list):
            raise Denied(503, "discovery_invalid_response")
        tools = {}
        for item in items:
            name = get_path(item, self.fields["tool_name"]) if isinstance(item, dict) else None
            if valid_text(name) and name not in tools:
                tools[name] = {key: get_path(item, path) for key, path in self.fields.items() if key not in ("items", "version")}
        return tools


# --------------------------------------------------------------------------
# Bridge: registry records -> KTO bindings and definitions
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Candidate:
    """One tool an agent binds. `kto_id` is the KTO tool ID; `name` is the
    gateway name `{target}___{tool}` (remote name, access resource)."""

    kto_id: str
    name: str
    kind: str  # "http" or "mcp"
    source: str = ""  # "catalog", "discovery" (shared MCP server) or "owned" (user-owned MCP server)
    tool_id: str = ""
    tool_name: str = ""
    mcp_id: str = ""
    mcp_tool: str = ""
    mcp_version: str = ""


def access_allowed(subject_grants: set[str], agent_grants: set[str], public_grants: set[str]) -> set[str]:
    """Access rule: ((user | roles | custom) & agent) | public."""
    return (subject_grants & agent_grants) | public_grants


class Bridge:
    def __init__(self, config: dict, store, discovery: Discovery, invoker):
        self.config = config
        self.store = store
        # Exceptions from these modules (the backend SDK) answer 503, not 500.
        self.upstream_modules = tuple(getattr(store, "upstream_modules", ()))
        self.discovery = discovery
        self.invoker = invoker
        self.proof = proof_verifier(config["runtime_proof"])
        self.tenant_id = config["tenant_id"]
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=int(config["workers"]), thread_name_prefix="store")
        self.tool_cache = TTLCache(config["cache"]["tool_seconds"], 4096)
        self.access_cache = TTLCache(config["access"]["cache_seconds"], 1024)
        self.identities = TTLCache(config["access"]["identity_cache_seconds"], 4096)
        self._quarantined = TTLCache(3600, 4096)  # log each quarantine once per hour
        self.attributes = Attributes(config) if config["attributes"]["url"] else None
        fields = set(config["attributes"]["fields"])
        # Attributes are fetched only when the access rule uses them.
        self.access_attributes = set().union(*(template_names(t) for t in config["access"]["subject_templates"])) & fields
        execution = config["execution"]
        self.mode = execution["mode"]
        function = execution["function"]
        if self.mode == "gateway":
            self.target, self.secret_ref, self.ticket_key = execution["gateway"]["target"], execution["gateway"]["secret_ref"], None
        else:
            ticket = function["auth"]["mode"] == "ticket"
            self.target = function["target"]
            self.secret_ref = function["auth"]["secret_ref"] if ticket else ""
            self.ticket_key = SecretFile(function["auth"]["key_file"], minimum=32, maximum=4096) if ticket else None

    # ---- runtime proof -------------------------------------------------------

    def verify_proof(self, header: str, subjects: list[dict], required: bool) -> Identity | None:
        """Verify the user's bearer against every subject. Remembers the user's
        groups per `sub` for calls that carry no bearer (tool targets)."""
        if not header:
            if required:
                raise Denied(401, "runtime_proof_required")
            return None
        if not header.startswith(BEARER) or len(header) > 8192:
            raise Denied(401, "runtime_proof_malformed")
        identity = self.proof.verify(header[len(BEARER):])
        for subject in subjects:
            if (subject["tenant_id"], subject["actor_id"]) != (identity.tenant_id, identity.actor_id) or (identity.chat_session_id and subject["session_id"] != identity.chat_session_id):
                raise Denied(403, "runtime_proof_subject_mismatch")
        self.identities.put((identity.tenant_id, identity.actor_id), identity)
        return identity

    def identity_of(self, subject: dict, proven: Identity | None) -> Identity:
        if proven is not None:
            return proven
        cached = self.identities.get((subject["tenant_id"], subject["actor_id"]))
        return cached or Identity(subject["tenant_id"], subject["actor_id"])  # person rows only

    def check_tenant(self, subject: dict) -> None:
        if subject["tenant_id"] != self.tenant_id:
            raise Denied(403, "unknown_tenant")

    # ---- registry records ----------------------------------------------------

    def agent(self, agent_id: str) -> dict:
        table = self.config["tables"]["agents"]
        item = self.store.get(table["name"], {table["key"]: agent_id})
        if item is None:
            raise Denied(403, "unknown_agent")
        active_path = table.get("active_path")
        if active_path and get_path(item, active_path) is not True:
            raise Denied(403, "agent_inactive")
        return item

    def tool_item(self, tool_id: str, consistent: bool) -> dict | None:
        if not consistent:
            cached = self.tool_cache.get(tool_id)
            if cached is not None:
                return cached or None
        table = self.config["tables"]["tools"]
        item = self.store.get(table["name"], {table["key"]: tool_id}, consistent=True)
        self.tool_cache.put(tool_id, item or {})
        return item

    def tool_items(self, tool_ids: list[str], consistent: bool) -> dict[str, dict | None]:
        return dict(zip(tool_ids, self.pool.map(lambda t: self.tool_item(t, consistent), tool_ids)))

    def quarantine(self, tool_id: str, reason: str, fingerprint: str = "") -> None:
        key = (tool_id, reason, fingerprint)
        if self._quarantined.get(key) is None:
            self._quarantined.put(key, True)
            log_event("tool_quarantined", tool_id=tool_id, reason=reason)

    # ---- naming --------------------------------------------------------------

    def http_name(self, tool_id: str, item: dict | None) -> str | None:
        name = get_path(item, self.config["tool_fields"]["name"]) if item else None
        if not valid_text(name):
            return None
        rendered = render_text(self.config["naming"]["http"], {"tool_id": tool_id, "tool_name": name})
        return rendered if valid_text(rendered) else None

    def mcp_name(self, mcp_id: str, tool_name: str) -> str | None:
        target = self.config["naming"]["mcp_targets"].get(mcp_id, mcp_id)
        rendered = render_text(self.config["naming"]["mcp"], {"mcp_id": mcp_id, "mcp_target": target, "mcp_tool_name": tool_name})
        return rendered if valid_text(rendered) else None

    # ---- effects ---------------------------------------------------------------

    def effect_of(self, candidate: Candidate, item: dict | None = None) -> str:
        effects = self.config["effects"]
        attribute = self.config["tool_fields"].get("effect")
        if item is not None and attribute:
            value = get_path(item, attribute)
            if value in ("read", "write"):
                return value
            if value is True:
                return "write"
        names = {candidate.kto_id, candidate.name, candidate.tool_name}
        return "write" if names & set(effects["write_tools"]) else effects["default"]

    # ---- definitions -----------------------------------------------------------

    def http_definition(self, candidate: Candidate, item: dict | None) -> dict | None:
        """KTO definition of an HTTP tool, or None when it must not be served."""
        fields = self.config["tool_fields"]
        if item is None or get_path(item, fields["active"]) is not True:
            return None
        if self.http_name(candidate.tool_id, item) != candidate.name:
            return None  # renamed since the binding was computed: rediscover
        stored = get_path(item, fields["input_schema"]) if fields.get("input_schema") else None
        signature = get_path(item, fields["signature"])
        try:
            schema = normalize_schema(stored) if stored not in (None, "", {}) else signature_to_schema(signature)
        except SignatureError as error:
            self.quarantine(candidate.tool_id, str(error), short_hash([signature, stored]))
            return None
        description = get_path(item, fields["description"]) or get_path(item, fields["display_name"]) or (signature if isinstance(signature, str) else "")
        if not valid_text(description, 1 << 20):
            self.quarantine(candidate.tool_id, "missing description")
            return None
        effect = self.effect_of(candidate, item)
        content = {k: v for k, v in item.items() if k not in set(fields["version_exclude"])}
        version = short_hash({"item": content, "input_schema": schema, "effect": effect, "target": self.target, "name": candidate.name, "secret_ref": self.secret_ref})
        return self._definition(candidate, candidate.tool_name, description, version, schema, effect)

    def owned_server(self, mcp_id: str) -> dict | None:
        table = self.config["tables"]["user_mcp"]
        if not table.get("name"):
            return None
        return self.store.get(table["name"], {table["key"]: mcp_id}, consistent=True)

    def operation(self, server: dict | None, tool_name: str) -> dict | None:
        if server is None:
            return None
        operations = get_path(server, self.config["tables"]["user_mcp"]["operations"])
        field = self.config["operation_fields"]["tool_name"]
        if not isinstance(operations, list):
            return None
        return next((op for op in operations if isinstance(op, dict) and get_path(op, field) == tool_name), None)

    def owned_definition(self, candidate: Candidate) -> dict | None:
        """Definition of a user-owned MCP operation; its stored input_schema
        (often converted from OpenAPI) is served as is."""
        table, fields = self.config["tables"]["user_mcp"], self.config["operation_fields"]
        server = self.owned_server(candidate.mcp_id)
        op = self.operation(server, candidate.mcp_tool)
        if op is None or valid_text(get_path(op, fields["published_tool_id"])):
            return None  # removed, or published to the catalog (served under the catalog ID)
        try:
            schema = normalize_schema(get_path(op, fields["input_schema"]) or {"type": "object", "properties": {}, "additionalProperties": False})
        except SignatureError as error:
            self.quarantine(candidate.kto_id, str(error), short_hash(op))
            return None
        if len(candidate.kto_id.encode()) > MAX_ID_BYTES:
            self.quarantine(candidate.kto_id, "identifier too long")
            return None
        description = get_path(op, fields["description"])
        description = description if valid_text(description, 1 << 20) else candidate.mcp_tool
        effect = self.effect_of(candidate)
        ownership = {k: get_path(server, table[k]) for k in ("owner", "visibility")}
        version = short_hash({"operation": op, "ownership": ownership, "effect": effect, "target": self.target, "name": candidate.name, "secret_ref": self.secret_ref})
        return self._definition(candidate, candidate.name, description, version, schema, effect)

    def mcp_definition(self, candidate: Candidate, bearer: str) -> dict | None:
        if candidate.source == "owned":
            return self.owned_definition(candidate)
        discovery = self.discovery.tools(candidate.mcp_id, candidate.mcp_version, bearer)
        if self.config["discovery"]["require_version_match"] and discovery["version"] != candidate.mcp_version:
            self.quarantine(candidate.kto_id, "discovery version differs from binding version", discovery["version"])
            return None
        tool = discovery["items"].get(candidate.mcp_tool)
        if tool is None:
            self.quarantine(candidate.kto_id, "tool missing from discovery", candidate.mcp_version)
            return None
        try:
            schema = normalize_schema(tool.get("input_schema"))
        except SignatureError as error:
            self.quarantine(candidate.kto_id, str(error), str(tool.get("schema_fingerprint")))
            return None
        description = tool.get("description") or tool.get("display_name") or ""
        if len(candidate.kto_id.encode()) > MAX_ID_BYTES or not valid_text(description, 1 << 20):
            self.quarantine(candidate.kto_id, "invalid identifier or description")
            return None
        fingerprint = tool.get("schema_fingerprint")
        suffix = str(fingerprint)[:16] if valid_text(fingerprint, 256) else short_hash(schema)
        version = f"{candidate.mcp_version}+{suffix}"
        if not valid_text(version, MAX_VERSION_BYTES):
            version = short_hash([candidate.mcp_version, suffix])
        return self._definition(candidate, candidate.name, description, version, schema, self.effect_of(candidate))

    def _definition(self, candidate: Candidate, name: str, description: str, version: str, schema: dict, effect: str) -> dict:
        out = {
            "tool_id": candidate.kto_id,
            "name": name,
            "description": truncate_utf8(description, MAX_DESCRIPTION_BYTES),
            "version": version,
            "input_schema": schema,
            "target": self.target,
            "remote_name": candidate.name,
            "effect": effect,
        }
        if self.secret_ref:
            out["secret_ref"] = self.secret_ref
        return out

    def definitions(self, candidates: list[Candidate], bearer: str, consistent: bool) -> dict[str, dict]:
        """Definitions of the servable candidates, keyed by KTO tool ID."""
        out: dict[str, dict] = {}
        http = [c for c in candidates if c.kind == "http"]
        items = self.tool_items([c.tool_id for c in http], consistent)
        for candidate in http:
            definition = self.http_definition(candidate, items.get(candidate.tool_id))
            if definition is not None:
                out[candidate.kto_id] = definition
        for candidate in (c for c in candidates if c.kind == "mcp"):
            definition = self.mcp_definition(candidate, bearer)
            if definition is not None:
                out[candidate.kto_id] = definition
        return out

    # ---- bindings and access ---------------------------------------------------

    def mcp_bindings(self, agent: dict) -> list[tuple[str, str, str | None, list]]:
        """(mcp_id, version, state, tool_names) of each well-formed MCP binding."""
        tables, fields = self.config["tables"]["agents"], self.config["mcp_binding_fields"]
        bindings = get_path(agent, tables["mcp_bindings_path"]) or []
        if not isinstance(bindings, list) or len(bindings) > MAX_MCP_BINDINGS:
            log_event("agent_bindings_invalid", agent_id=str(agent.get(tables["key"]))[:128], field="mcp_bindings")
            return []
        out = []
        for binding in bindings:
            if not isinstance(binding, dict):
                continue
            mcp_id, version, names = binding.get(fields["mcp_id"]), binding.get(fields["version"]), binding.get(fields["tool_names"])
            if not isinstance(mcp_id, str) or not MCP_ID_PATTERN.match(mcp_id) or not isinstance(names, list):
                continue
            tools = [t for t in dict.fromkeys(names) if valid_text(t, 100) and t.isprintable()]
            out.append((mcp_id, str(version) if isinstance(version, (str, int)) else "", binding.get(fields["state"]), tools))
        return out

    def agent_candidates(self, agent: dict, actor_id: str) -> tuple[list[Candidate], set[str]]:
        """Tools the agent item binds, and the KTO IDs exempt from the access rule
        (private user-owned MCP tools, checked by owner instead).

        - catalog tools: active registry items (needed for the gateway name)
        - shared MCP servers: bindings in the ready state, schemas from discovery
        - user-owned MCP servers: private ones only for their owner; an
          operation published to the catalog is served once, under its catalog ID
        """
        agent_id = str(agent.get(self.config["tables"]["agents"]["key"]))[:128]
        tool_ids = self._selected_tool_ids(agent, agent_id)
        exempt_private = not self.config["tables"]["user_mcp"]["access_rule_for_private"]
        mcp: list[Candidate] = []
        exempt: set[str] = set()
        for binding, server in self._bindings_with_servers(agent):
            if server is None:
                mcp.extend(self._shared_candidates(binding))
                continue
            owned, published = self._owned_candidates(binding, server, actor_id)
            mcp.extend(owned)
            tool_ids.extend(published)  # catalog tools now: catalog definition and access rule
            if exempt_private and self._private(server):
                exempt.update(c.kto_id for c in owned)
        candidates = self._catalog_candidates(list(dict.fromkeys(tool_ids))) + mcp
        unique: dict[str, Candidate] = {}
        for candidate in candidates:
            if candidate.name in unique:
                log_event("duplicate_gateway_name", agent_id=agent_id, name=candidate.name)
                continue
            unique[candidate.name] = candidate
        return list(unique.values()), exempt

    def _selected_tool_ids(self, agent: dict, agent_id: str) -> list[str]:
        fields = self.config["tables"]["agents"]
        selected = []
        for path in [fields["tool_ids_path"], *fields["additional_tool_ids_paths"]]:
            values = get_path(agent, path)
            if values is None:
                continue
            if not isinstance(values, list) or len(values) + len(selected) > MAX_SELECTED_TOOLS:
                log_event("agent_bindings_invalid", agent_id=agent_id, field="tool_ids")
                return []
            selected.extend(values)
        return list(dict.fromkeys(t for t in selected if valid_text(t) and not t.startswith("mcp:")))

    def _bindings_with_servers(self, agent: dict) -> list[tuple[tuple, dict | None]]:
        """Each MCP binding with its user-owned server item (None: a shared server)."""
        bindings = self.mcp_bindings(agent)
        ids = [b[0] for b in bindings]
        servers = dict(zip(ids, self.pool.map(self.owned_server, ids))) if self.config["tables"]["user_mcp"].get("name") else {}
        return [(binding, servers.get(binding[0])) for binding in bindings]

    def _private(self, server: dict) -> bool:
        user_mcp = self.config["tables"]["user_mcp"]
        return get_path(server, user_mcp["visibility"]) == user_mcp["private_value"]

    def _shared_candidates(self, binding: tuple) -> list[Candidate]:
        """Shared MCP server: only a ready binding with a version; schemas come from discovery."""
        mcp_id, version, state, tools = binding
        if state != self.config["mcp_binding_fields"]["ready_value"] or not valid_text(version, 32):
            return []
        candidates = []
        for tool in tools:
            name = self.mcp_name(mcp_id, tool)
            if name is not None:
                candidates.append(Candidate(kto_id=f"mcp:{mcp_id}:{tool}", name=name, kind="mcp", source="discovery", tool_name=tool, mcp_id=mcp_id, mcp_tool=tool, mcp_version=version))
        return candidates

    def _owned_candidates(self, binding: tuple, server: dict, actor_id: str) -> tuple[list[Candidate], list[str]]:
        """User-owned MCP server: its operations, and the catalog IDs of the published ones.
        A private server's operations are served only to its owner."""
        mcp_id, _version, state, tools = binding
        owned: list[Candidate] = []
        published_ids: list[str] = []
        if state is not None and state != self.config["mcp_binding_fields"]["ready_value"]:
            return owned, published_ids
        visible = not self._private(server) or get_path(server, self.config["tables"]["user_mcp"]["owner"]) == actor_id
        for tool in tools:
            op = self.operation(server, tool)
            published = get_path(op, self.config["operation_fields"]["published_tool_id"])
            if valid_text(published):
                published_ids.append(published)
            elif op is not None and visible:
                name = self.mcp_name(mcp_id, tool)
                if name is not None:
                    owned.append(Candidate(kto_id=f"mcp:{mcp_id}:{tool}", name=name, kind="mcp", source="owned", tool_name=tool, mcp_id=mcp_id, mcp_tool=tool))
        return owned, published_ids

    def _catalog_candidates(self, tool_ids: list[str]) -> list[Candidate]:
        """Catalog tools: active registry items (needed for the gateway name)."""
        items = self.tool_items(tool_ids, consistent=False)
        out: list[Candidate] = []
        for tool_id in tool_ids:
            item = items.get(tool_id)
            name = self.http_name(tool_id, item)
            if item is None or name is None or get_path(item, self.config["tool_fields"]["active"]) is not True:
                continue
            out.append(Candidate(kto_id=tool_id, name=name, kind="http", source="catalog", tool_id=tool_id, tool_name=get_path(item, self.config["tool_fields"]["name"])))
        return out

    def grants(self, key: str) -> set[str]:
        access = self.config["access"]
        cached = self.access_cache.get(key)
        if cached is None:
            prefix = access["resource_prefix"]
            rows = self.store.sort_keys(access["table"], access["partition_attribute"], key, access["sort_attribute"], prefix)
            cached = {row[len(prefix):] for row in rows}
            self.access_cache.put(key, cached)
        return cached

    def granted_names(self, identity: Identity, agent_id: str, bearer: str) -> set[str]:
        """Gateway names (`{target}___{tool}`) the access table allows for this
        user and agent: ((user | roles | custom) & agent) | public."""
        access = self.config["access"]
        values = {"sub": [identity.actor_id], "group": list(identity.groups), "custom_id": [identity.custom_id] if identity.custom_id else []}
        if self.access_attributes:
            values.update(self.user_attributes(identity, bearer))
        subjects = expand_key_templates(access["subject_templates"], values, int(access["max_principals"]))
        agent_key = render_text(access["agent_template"], {"agent_id": agent_id})
        keys = subjects + [agent_key] + list(access["public_keys"])
        results = dict(zip(keys, self.pool.map(self.grants, keys)))
        subject_grants = set().union(*(results[k] for k in subjects)) if subjects else set()
        public_grants = set().union(*(results[k] for k in access["public_keys"])) if access["public_keys"] else set()
        return access_allowed(subject_grants, results[agent_key], public_grants)

    def bound(self, subject: dict, identity: Identity, bearer: str = "") -> dict[str, Candidate]:
        """Tools the agent binds AND the access table allows, keyed by KTO tool ID."""
        self.check_tenant(subject)
        candidates, exempt = self.agent_candidates(self.agent(subject["agent_id"]), identity.actor_id)
        if self.config["access"]["mode"] == "enforce" and any(c.kto_id not in exempt for c in candidates):
            granted = self.granted_names(identity, subject["agent_id"], bearer)
            candidates = [c for c in candidates if c.kto_id in exempt or c.name in granted]
        return {c.kto_id: c for c in candidates}

    def bindings(self, subject: dict, identity: Identity, bearer: str) -> dict:
        bound = self.bound(subject, identity, bearer)
        tools = []
        for candidate in bound.values():
            # HTTP tools are checked here (quarantined ones are not bound); MCP
            # tools are checked against discovery in /metadata and /definition.
            if candidate.kind == "http" and self.http_definition(candidate, self.tool_item(candidate.tool_id, False)) is None:
                continue
            tools.append({"tool_id": candidate.kto_id, "remote_name": candidate.name})
        tools.sort(key=lambda t: t["tool_id"])
        if len(tools) > MAX_BINDINGS:
            log_event("bindings_truncated", agent_id=subject["agent_id"], count=len(tools), limit=MAX_BINDINGS)
            tools = tools[:MAX_BINDINGS]
        return {"revision": short_hash(tools), "tools": tools}

    def definition(self, subject: dict, identity: Identity, tool_id, bearer: str) -> dict:
        if not valid_text(tool_id):
            raise Denied(400, "invalid_tool_id")
        candidate = self.bound(subject, identity, bearer).get(tool_id)
        if candidate is None:
            raise Denied(404, "tool_not_bound")
        definition = self.definitions([candidate], bearer, consistent=True).get(tool_id)
        if definition is None:
            raise Denied(404, "tool_not_served")
        return self.grant_aliases(self.inject(definition, identity, bearer), subject, identity)

    def user_attributes(self, identity: Identity, bearer: str) -> dict:
        """Attribute name -> values for this user; empty when none are configured or known."""
        if self.attributes is None:
            return {}
        return self.attributes.get(identity.actor_id, bearer) or {}

    def inject(self, definition: dict, identity: Identity, bearer: str) -> dict:
        """Adds injected_arguments for this user and hides them from the schema.
        A tool whose attributes are unknown is not served, so it can never run
        without its restriction (for example on every knowledge base)."""
        mapping = self.config["injected_arguments"].get(definition["tool_id"])
        if not mapping:
            return definition
        attributes = self.user_attributes(identity, bearer)
        if any(attribute not in attributes for attribute in mapping.values()):
            raise Denied(503, "attributes_unavailable")
        injected = {argument: attributes[attribute] for argument, attribute in mapping.items()}
        return dict(definition, injected_arguments=injected, input_schema=without_properties(definition["input_schema"], mapping))

    def grant_aliases(self, definition: dict, subject: dict, identity: Identity) -> dict:
        """Adds the GetVault aliases this user and agent may use with this tool
        as `secret_aliases`; the field is left out when none is granted."""
        rules = self.config["secret_aliases"].get(definition["tool_id"])
        if not rules:
            return definition
        groups = set(identity.groups)
        granted = sorted(
            alias
            for alias, rule in rules.items()
            if (identity.actor_id in rule.get("subs", ()) or groups.intersection(rule.get("groups", ())))
            and (not rule.get("agents") or subject["agent_id"] in rule["agents"])
        )
        return dict(definition, secret_aliases=granted) if granted else definition

    def check_tool_context(self, subject: dict, identity: Identity, body: dict, bearer: str, effect: bool = False) -> dict:
        definition = self.definition(subject, identity, body.get("tool_id"), bearer)
        if body.get("tool_version") != definition["version"] or body.get("target_ref") != definition["target"] or body.get("remote_name") != definition["remote_name"]:
            raise Denied(409, "tool_context_changed")
        if effect and body.get("effect") != definition["effect"]:
            raise Denied(409, "tool_effect_changed")
        return definition

    # ---- execution tickets (execution.function.auth.mode = ticket) ------------------

    def mint_ticket(self, subject: dict, definition: dict, candidate: Candidate, arguments: dict, invocation: str) -> str:
        key = self.ticket_key.value()
        if not key:
            raise Denied(503, "ticket_key_unavailable")
        claims = {
            "ten": subject["tenant_id"],
            "act": subject["actor_id"],
            "agt": subject["agent_id"],
            "ses": subject["session_id"],
            "tid": definition["tool_id"],
            "ver": definition["version"],
            "rn": definition["remote_name"],
            "target": self.target,
            "source": candidate.source,
            "mcpv": candidate.mcp_version,
            "arg": argument_digest(arguments),
            "inv": invocation,
            "exp": int(time.time()) + int(self.config["execution"]["function"]["auth"]["ttl_seconds"]),
        }
        payload = b64url_encode(canonical_json(claims))
        signature = b64url_encode(hmac.new(key, f"v2.{payload}".encode(), hashlib.sha256).digest())
        return f"v2.{payload}.{signature}"

    def verify_ticket(self, authorization: str, subject: dict, remote_name: str, arguments: dict, invocation: str) -> dict:
        key = self.ticket_key.value()
        if not key:
            raise Denied(503, "ticket_key_unavailable")
        if not authorization.startswith(BEARER) or len(authorization) > 4096:
            raise Denied(401, "ticket_required")
        try:
            version, payload, signature = authorization[len(BEARER):].split(".")
            expected = hmac.new(key, f"{version}.{payload}".encode(), hashlib.sha256).digest()
            if version != "v2" or not hmac.compare_digest(b64url(signature), expected):
                raise Denied(401, "ticket_rejected")
            claims = json.loads(b64url(payload))
        except (ValueError, TypeError):
            raise Denied(401, "ticket_rejected") from None
        if not isinstance(claims, dict) or not isinstance(claims.get("exp"), int) or claims["exp"] < time.time():
            raise Denied(401, "ticket_expired")
        context = (subject["tenant_id"], subject["actor_id"], subject["agent_id"], subject["session_id"], remote_name)
        if (claims.get("ten"), claims.get("act"), claims.get("agt"), claims.get("ses"), claims.get("rn")) != context:
            raise Denied(403, "ticket_context_mismatch")
        if claims.get("target") != self.target or claims.get("inv") != invocation or claims.get("arg") != argument_digest(arguments):
            raise Denied(403, "ticket_invocation_mismatch")
        return claims

    # ---- direct function execution (execution.mode = function) --------------------

    def execute(self, headers, body: dict) -> object:
        if self.mode != "function":
            raise Denied(404, "not_found")
        subject = subject_of(
            {"tenant_id": headers.get("X-Tenant-ID"), "actor_id": headers.get("X-Actor-ID"), "agent_id": headers.get("X-Agent-ID"), "session_id": headers.get("X-Session-ID")}
        )
        self.check_tenant(subject)
        name, arguments = body.get("name"), body.get("arguments")
        if set(body) - {"name", "arguments"} or not valid_text(name) or not isinstance(arguments, dict):
            raise Denied(400, "invalid_execute_request")
        if self.ticket_key:
            candidate = self.consume_ticket(headers, subject, name, arguments)
        else:
            bound = self.bound(subject, self.identity_of(subject, None))
            candidate = next((c for c in bound.values() if c.name == name), None)
            if candidate is None:
                raise Denied(403, "tool_not_bound")
            if candidate.kind == "http" and candidate.kto_id not in self.definitions([candidate], "", consistent=True):
                raise Denied(403, "tool_not_served")
        return self._invoke(candidate, self._template_values(candidate, subject, arguments, headers))

    def consume_ticket(self, headers, subject: dict, name: str, arguments: dict) -> Candidate:
        claims = self.verify_ticket(headers.get("Authorization", ""), subject, name, arguments, headers.get("X-Tool-Invocation-ID", ""))
        # The credential endpoint verifies grants for all delegation links.
        # Check the current binding and route again before consuming the ticket.
        candidate = self.bound(subject, self.identity_of(subject, None)).get(claims["tid"])
        if candidate is None or candidate.name != name:
            raise Denied(403, "tool_not_bound")
        if (candidate.source, candidate.mcp_version) != (claims["source"], claims["mcpv"]):
            raise Denied(409, "tool_changed")
        if candidate.source != "discovery":
            definition = self.definitions([candidate], "", consistent=True).get(candidate.kto_id)
            if definition is None or claims["ver"] != definition["version"]:
                raise Denied(409, "tool_changed")
        if claims["exp"] <= time.time():
            raise Denied(401, "ticket_expired")
        replay_key = hashlib.sha256(canonical_json([subject, claims["inv"]])).hexdigest()
        replay_store = self.config["execution"]["function"]["auth"]["replay_store"]
        if not self.store.consume_ticket(replay_store, replay_key, claims["exp"]):
            raise Denied(409, "ticket_already_consumed")
        return candidate

    @staticmethod
    def _template_values(candidate: Candidate, subject: dict, arguments: dict, headers) -> dict:
        invocation_id = headers.get("X-Tool-Invocation-ID") or ""
        return {
            "tool_id": candidate.kto_id,
            "tool_name": candidate.tool_name,
            "mcp_id": candidate.mcp_id,
            "mcp_tool_name": candidate.mcp_tool,
            "gateway_tool_name": candidate.name,
            "arguments": arguments,
            "sub": subject["actor_id"],
            "tenant_id": subject["tenant_id"],
            "agent_id": subject["agent_id"],
            "session_id": subject["session_id"],
            "invocation_id": invocation_id if valid_text(invocation_id) else "",
        }

    def _invoke(self, candidate: Candidate, values: dict):
        settings = self.config["execution"]["function"]
        function = settings["functions"][candidate.kind]
        payload = canonical_json(render_template(settings["payload"], values))
        # Default convention: payload = arguments, context = {"tool_name": "{target}___{tool}"};
        # the backend carries the context (Lambda ClientContext, HTTP header).
        context = render_template(settings["client_context"], values)
        try:
            status, function_error, raw = self.invoker(function, payload, context)
        except Denied:
            raise
        except Exception as error:  # noqa: BLE001 (SDK and network errors, timeouts)
            log_event("function_invoke_failed", function=function["name"], error=type(error).__name__)
            raise Denied(504 if "Timeout" in type(error).__name__ else 502, "tool_unavailable") from None
        return self.unwrap(function["name"], status, function_error, raw)

    def unwrap(self, function_name: str, status: int, function_error: str | None, raw: bytes):
        response = self.config["execution"]["function"]["response"]
        if len(raw) > MAX_RESULT_BYTES:
            raise Denied(502, "tool_result_too_large")
        try:
            payload = json.loads(raw) if raw else None
        except ValueError:
            raise Denied(502, "tool_invalid_result") from None
        if function_error:
            log_event("function_error", function=function_name, kind=str(function_error)[:32])
            if response["function_error"] == "fail":
                raise Denied(502, "tool_failed")
            error_type = payload.get("errorType") if isinstance(payload, dict) else None
            return {"error": {"type": truncate_utf8(error_type, 128) if isinstance(error_type, str) else "FunctionError"}}
        if not 200 <= status < 300 or not self._succeeded(payload, response):
            raise Denied(502, "tool_failed")
        return self._result(payload, response)

    @staticmethod
    def _succeeded(payload, response: dict) -> bool:
        """The optional status and error fields of a payload report success."""
        if response.get("status_path"):
            code = get_path(payload, response["status_path"])
            if not isinstance(code, int) or not 200 <= code < 300:
                return False
        return not (response.get("error_path") and get_path(payload, response["error_path"]))

    @staticmethod
    def _result(payload, response: dict):
        result = get_path(payload, response.get("result_path") or "")
        if response.get("result_path") and not (isinstance(payload, dict) and result is not None):
            raise Denied(502, "tool_invalid_result")
        if response.get("parse_json_string") and isinstance(result, str):
            try:
                result = json.loads(result)
            except ValueError:
                pass
        return result


# --------------------------------------------------------------------------
# Endpoints (exact response objects KTO decodes; unknown fields are rejected)
# --------------------------------------------------------------------------


def identity(bridge: Bridge, body: dict, proof: str) -> dict:
    if not proof.startswith(BEARER):
        raise Denied(401, "runtime_proof_required")
    proven = bridge.proof.verify(proof[len(BEARER):])
    subject = subject_of({"tenant_id": proven.tenant_id, "actor_id": proven.actor_id, "agent_id": body.get("requested_agent_id"), "session_id": body.get("requested_session_id")})
    bridge.check_tenant(subject)
    if proven.chat_session_id and subject["session_id"] != proven.chat_session_id:
        raise Denied(403, "runtime_proof_subject_mismatch")
    bridge.agent(subject["agent_id"])  # the agent must exist (and be active when configured)
    bridge.identities.put((proven.tenant_id, proven.actor_id), proven)
    return subject


def _proven(bridge: Bridge, subject: dict, proof: str) -> tuple[Identity, str]:
    proven = bridge.verify_proof(proof, [subject], required=False)
    return bridge.identity_of(subject, proven), proof if proven else ""


def bindings(bridge: Bridge, body: dict, proof: str) -> dict:
    subject = subject_of(body)
    identity_, bearer = _proven(bridge, subject, proof)
    return bridge.bindings(subject, identity_, bearer)


def metadata(bridge: Bridge, body: dict, proof: str) -> list:
    subject = subject_of(body.get("subject"))
    identity_, bearer = _proven(bridge, subject, proof)
    tool_ids = body.get("tool_ids")
    if not isinstance(tool_ids, list) or len(tool_ids) > MAX_BINDINGS:
        raise Denied(400, "invalid_tool_ids")
    bound = bridge.bound(subject, identity_, bearer)
    requested = [bound[t] for t in dict.fromkeys(t for t in tool_ids if isinstance(t, str)) if t in bound]
    definitions = bridge.definitions(requested, bearer, consistent=False)
    return [{k: definitions[c.kto_id][k] for k in ("tool_id", "name", "description", "version")} for c in requested if c.kto_id in definitions]


def definition(bridge: Bridge, body: dict, proof: str) -> dict:
    subject = subject_of(body.get("subject"))
    identity_, bearer = _proven(bridge, subject, proof)
    return bridge.definition(subject, identity_, body.get("tool_id"), bearer)


def authorize(bridge: Bridge, body: dict, proof: str) -> dict:
    subject = subject_of(body.get("subject"))
    chain = chain_of(subject, body.get("delegation"))
    if len(chain) > 1 and subject not in chain:
        raise Denied(403, "delegation_mismatch")
    proven = bridge.verify_proof(proof, chain, required=True)
    for link in chain:
        tool = bridge.check_tool_context(link, proven, body, proof, effect=True)
    if tool["effect"] == "read":
        return {"allowed": True}
    return {"allowed": bridge.config["kto"]["write_policy"] == "allow_bound"}


def argument_digest(arguments: dict) -> str:
    try:
        raw = json.dumps(arguments, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    except (ValueError, TypeError):
        raise Denied(400, "invalid_ticket_arguments") from None
    return hashlib.sha256(raw).hexdigest()


def credential(bridge: Bridge, body: dict, proof: str) -> dict:
    """Gateway mode: the verified user token, only for secret_ref `user-token`
    on the gateway target. Function ticket mode: a short-lived execution ticket."""
    if bridge.mode == "function" and bridge.ticket_key is None:
        raise Denied(404, "not_found")
    subject = subject_of(body.get("subject"))
    chain = chain_of(subject, body.get("delegation"))
    if chain[-1] != subject:
        raise Denied(403, "delegation_mismatch")
    proven = bridge.verify_proof(proof, chain, required=True)
    if body.get("secret_ref") != bridge.secret_ref or body.get("target_ref") != bridge.target:
        raise Denied(403, "credential_not_issued")
    for link in chain:  # every link must hold the tool: permission intersection
        tool = bridge.check_tool_context(link, proven, body, proof)
    if bridge.mode == "gateway":
        token = proof[len(BEARER):]
    else:
        arguments, invocation = body.get("arguments"), body.get("invocation_id")
        if not isinstance(arguments, dict) or not valid_text(invocation):
            raise Denied(400, "invocation_arguments_required")
        if tool["effect"] == "write" and bridge.config["kto"]["write_policy"] != "allow_bound":
            raise Denied(403, "credential_not_issued")
        for key, value in tool.get("injected_arguments", {}).items():
            if key not in arguments or argument_digest({"value": arguments[key]}) != argument_digest({"value": value}):
                raise Denied(403, "credential_not_issued")
        candidate = bridge.bound(subject, proven, proof).get(tool["tool_id"])
        if candidate is None or candidate.name != tool["remote_name"]:
            raise Denied(403, "credential_not_issued")
        token = bridge.mint_ticket(subject, tool, candidate, arguments, invocation)
    if not 0 < len(token) <= MAX_CREDENTIAL_BYTES:
        raise Denied(403, "credential_not_issued")
    return {"credential": token, "tool_bound": True, "permission_intersection": True}


ROUTES = {
    "/identity": identity,
    "/bindings": bindings,
    "/metadata": metadata,
    "/definition": definition,
    "/authorize": authorize,
    "/credential": credential,
}


# --------------------------------------------------------------------------
# HTTP layer (from the reference provider)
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
    server_version = "kto-registry-bridge"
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

    def log_message(self, *_args) -> None:
        pass

    def _send(self, status: int, payload, retry_after: float = 0.0) -> None:
        self.read_deadline.cancel()
        body = json.dumps(payload, separators=(",", ":")).encode()
        self.send_response(status)
        if retry_after:
            self.send_header("Retry-After", str(max(1, math.ceil(retry_after))))
        self.send_header("Content-Type", JSON_CONTENT_TYPE)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        self._status = status

    def _handle(self, method: str) -> None:
        started, self._status = time.monotonic(), 0
        path = self.path.split("?", 1)[0]
        logged = path if path in ROUTES or path in ("/healthz", "/execute") else "<other>"
        try:
            self._dispatch(method, path)
        except Denied as denied:
            self._send(denied.status, {"error": denied.code}, denied.retry_after)
        except Exception as error:  # noqa: BLE001 (never echo details to the caller)
            log_event("internal_error", path=logged, error=type(error).__name__)
            self._send(503 if type(error).__module__.startswith(self.server.bridge.upstream_modules) else 500, {"error": "internal"})
        finally:
            log(method, logged, self._status, started)

    def _body(self, limit: int) -> dict:
        if self.headers.get("Content-Type", "").split(";", 1)[0].strip().lower() != JSON_CONTENT_TYPE:
            raise Denied(415, "json_required")
        length = self.headers.get("Content-Length")
        if length is None or not length.isdigit():
            raise Denied(411, "length_required")
        if int(length) > limit:
            raise Denied(413, "body_too_large")
        raw = self.rfile.read(int(length))
        self.read_deadline.cancel()
        if len(raw) != int(length):
            raise Denied(400, "invalid_json")
        try:
            body = json.loads(raw)
        except ValueError:
            raise Denied(400, "invalid_json") from None
        if not isinstance(body, dict):
            raise Denied(400, "invalid_json")
        return body

    def _dispatch(self, method: str, path: str) -> None:
        if path == "/healthz":
            if method != "GET":
                raise Denied(405, "method_not_allowed")
            self._send(200, {"status": "ok"})
            return
        wait = self.server.rate_limiter.take(self.client_address[0])
        if wait:
            raise Denied(429, "rate_limited", wait)
        if path == "/execute":
            if method != "POST":
                raise Denied(405, "method_not_allowed")
            self._send(200, self.server.bridge.execute(self.headers, self._body(MAX_EXECUTE_BODY_BYTES)))
            return
        endpoint = ROUTES.get(path)
        if endpoint is None:
            raise Denied(404, "not_found")
        if method != "POST":
            raise Denied(405, "method_not_allowed")
        authorization = self.headers.get("Authorization", "")
        if not authorization.startswith(BEARER) or not self.server.service_token.matches(authorization[len(BEARER):]):
            raise Denied(401, "service_token_rejected")
        body = self._body(MAX_BODY_BYTES)
        self._send(200, endpoint(self.server.bridge, body, self.headers.get("X-Runtime-Authorization", "")))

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


class BridgeServer(ThreadingHTTPServer):
    daemon_threads = False  # server_close() waits for in-flight requests
    block_on_close = True

    def __init__(self, address, bridge: Bridge, service_token: SecretFile, max_inflight: int = DEFAULT_MAX_INFLIGHT, rate_limiter: ClientRateLimiter | None = None):
        super().__init__(address, Handler)
        self.bridge = bridge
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


def build_bridge(config: dict, store=None, invoker=None) -> Bridge:
    """Wire the bridge with the configured backend; tests inject a store and an invoker."""
    backend = load_backend(config["backend"])
    if invoker is None and config["execution"]["mode"] == "function":
        invoker = backend.make_invoker(config)
    return Bridge(config, store if store is not None else backend.make_store(config), Discovery(config), invoker)


def main() -> int:
    config_file, token_file = os.environ.get("BRIDGE_CONFIG", ""), os.environ.get("BRIDGE_TOKEN_FILE", "")
    if not config_file or not token_file:
        print("BRIDGE_CONFIG and BRIDGE_TOKEN_FILE are required", file=sys.stderr)
        return 2
    with open(config_file, "rb") as handle:
        config = load_config(json.load(handle))
    host, _, port = os.environ.get("BRIDGE_LISTEN", "0.0.0.0:8080").rpartition(":")
    limiter = ClientRateLimiter(bounded_env("BRIDGE_RATE_PER_SECOND", DEFAULT_RATE_PER_SECOND, MAX_RATE_PER_SECOND), bounded_env("BRIDGE_RATE_BURST", DEFAULT_RATE_BURST, MAX_RATE_BURST))
    server = BridgeServer((host, int(port)), build_bridge(config), SecretFile(token_file), bounded_env("BRIDGE_MAX_INFLIGHT", DEFAULT_MAX_INFLIGHT, MAX_INFLIGHT), limiter)

    def stop(_signum, _frame) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log_event("listening", address=f"{host}:{server.server_address[1]}", backend=config["backend"], execution=config["execution"]["mode"])
    server.serve_forever()  # NOSONAR plain HTTP by design: TLS/mTLS terminates at the mesh (README, "Security")
    server.server_close()
    server.bridge.pool.shutdown(wait=False)
    log_event("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
