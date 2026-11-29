"""A small KTO client for agent runtimes.

The agent keeps the model loop. KTO provides the tools: the model sees a few
meta-tools (search, execute, and, when enabled, read_result and pulse) instead of
the whole catalog, and every call is authorized with the end user's token, which
the agent forwards. The runtime-specific loops live next to this file:
bedrock_agentcore.py and foundry_hosted_agent.py.

Standard library only; Python 3.10+.
"""
import json
import decimal
import math
import re
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request

MAX_TOOL_ROUNDS = 8  # the runtime owns the tool-iteration budget
MAX_RESPONSE_BYTES = 16 * 1024 * 1024  # never read an unbounded body
MAX_ERROR_BYTES = 64 * 1024
PULSE_TOOL = "tool_orchestrator_pulse"
EXECUTE_TOOL = "tool_orchestrator_execute_tool"
DURABLE_RESENDS = 2
ROUTES = {
    "tool_orchestrator_search_tools": "/v1/search",
    "tool_orchestrator_execute_tool": "/v1/execute",
    "tool_orchestrator_read_result": "/v1/results/read",
}


class KTOError(Exception):
    """A bounded tool error: return it to the model instead of retrying blindly."""


def _json(raw, precise=False):
    try:
        return json.loads(raw, parse_float=decimal.Decimal if precise else float)
    except (ValueError, RecursionError):
        raise KTOError("bad_response: KTO returned invalid JSON") from None


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, message, headers, new_url):
        return None


def _http_error(error):
    with error:
        try:
            detail = json.loads(error.read(MAX_ERROR_BYTES) or b"{}")
        except ValueError:
            detail = {}
    if not isinstance(detail, dict):
        detail = {}
    return KTOError(f"{detail.get('code', error.code)}: {detail.get('message', 'tool call failed')}")


class KTOClient:
    """One client per user request; never share one between users or agents."""

    def __init__(self, base_url, user_token, agent_id=None, session_id=None, timeout=30, durable=None):
        self.base_url = base_url.rstrip("/")
        # durable: None detects a durable coordinator on the first execution
        # (it does not serve /v1/execute) and then sends every execution with an
        # idempotency key; True always does; False never does.
        self.durable = durable
        self.headers = {"Authorization": "Bearer " + user_token, "Content-Type": "application/json"}
        # The selected product agent and chat session. KTO passes them to your
        # identity service, which verifies the user may use them.
        if agent_id:
            self.headers["X-Product-Agent-ID"] = agent_id
        if session_id:
            self.headers["X-Chat-Session-ID"] = session_id
        self.timeout = timeout
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())

    def _post(self, path, body, precise=False, response_limit=None):
        return self._send(urllib.request.Request(self.base_url + path, data=json.dumps(body).encode(), headers=self.headers), precise, response_limit)

    def _get(self, path, **query):
        query = {name: value for name, value in query.items() if value}
        suffix = "?" + urllib.parse.urlencode(query) if query else ""
        return self._send(urllib.request.Request(self.base_url + path + suffix, headers=self.headers))

    def _send(self, request, precise=False, response_limit=None):
        response_limit = MAX_RESPONSE_BYTES if response_limit is None else response_limit
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                raw = response.read(response_limit + 1)
        except urllib.error.HTTPError as error:
            raise _http_error(error) from None
        if len(raw) > response_limit:
            raise KTOError("result_too_large: response exceeds the selected budget")
        return _json(raw, precise)

    def _mcp(self, method, params=None):
        request = {"jsonrpc": "2.0", "id": 1, "method": method}
        if params is not None:
            request["params"] = params
        reply = self._post("/mcp", request)
        if "error" in reply:
            error = reply["error"]
            raise KTOError(f"{(error.get('data') or {}).get('code', error.get('code'))}: {error.get('message')}")
        return reply["result"]

    def meta_tools(self):
        """The meta-tools as runtime-neutral dicts: name, description, input_schema."""
        listed = self._mcp("tools/list")["tools"]
        return [{"name": t["name"], "description": t["description"], "input_schema": t["inputSchema"]} for t in listed]

    def call(self, name, arguments):
        """Run one meta-tool call made by the model."""
        if name == EXECUTE_TOOL and self.durable is not False:
            if self.durable:
                return self._execute_durable(arguments)
            try:
                return self._post(ROUTES[name], arguments)
            except KTOError as error:
                # Only a durable coordinator answers this; the call did not run.
                if not str(error).startswith("inbox_request_unavailable:"):
                    raise
            self.durable = True
            return self._execute_durable(arguments)
        if name in ROUTES:
            return self._post(ROUTES[name], arguments)
        if name == PULSE_TOOL:
            result = self._mcp("tools/call", {"name": name, "arguments": arguments})
            return _json(result["content"][0]["text"])
        raise KTOError("invalid_arguments: unknown meta-tool " + str(name))

    def batch_events(self, calls):
        """Yield start/results/end; always exhaust or close the generator.

        EOF without end is incomplete delivery. Never retry the batch blindly.
        The absolute budget is checked between reads; an in-flight read is
        additionally bounded by urllib's socket timeout.
        """
        body, requested = _batch_request(calls)
        if type(self.timeout) not in (int, float) or not math.isfinite(self.timeout) or not 0 < self.timeout <= 120:
            raise KTOError("invalid_arguments: batch event timeout must be within 120 seconds")
        deadline = time.monotonic() + self.timeout
        request = urllib.request.Request(self.base_url + "/v1/execute-batch/events", data=body, headers=self.headers)
        protocol = _BatchProtocol(requested)
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                content_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
                if content_type != "application/x-ndjson":
                    raise KTOError("bad_response: batch event content type mismatch")
                pending_end = None
                for raw in _event_lines(response, deadline):
                    event = _event_json(raw)
                    protocol.accept(event)
                    if event["type"] == "end":
                        pending_end = event
                    else:
                        yield event
                if not protocol.ended:
                    raise KTOError("incomplete_batch: missing completion; outcomes may be uncertain")
                yield pending_end
        except urllib.error.HTTPError as error:
            raise _http_error(error) from None
        except (urllib.error.URLError, OSError):
            raise KTOError("incomplete_batch: connection interrupted; outcomes may be uncertain") from None

    def prefetch_tools(self, queries, limit=5):
        """Prepare bounded authorized schemas before a model call; never execute.

        Results are request-local, not a cached grant. Actual execution must
        still use the discovered ID/version and current server authorization.
        """
        if not isinstance(queries, list) or not 1 <= len(queries) <= 4 or type(limit) is not int or not 1 <= limit <= 5:
            raise KTOError("invalid_arguments: prefetch needs 1..4 queries and limit 1..5")
        if any(not _bounded_text(query, 1024) or not query.strip() for query in queries):
            raise KTOError("invalid_arguments: invalid prefetch query")
        selected, fingerprints, used = [], {}, len('{"tools":[]}')
        for query in queries:
            reply = self._post("/v1/search", {"query": query, "limit": limit}, precise=True, response_limit=64 * 1024)
            if not isinstance(reply, dict) or not isinstance(reply.get("tools"), list) or len(reply["tools"]) > limit:
                raise KTOError("bad_response: invalid prefetch result")
            for candidate in reply["tools"]:
                item, encoded = _prefetch_candidate(candidate)
                old = fingerprints.get(item["tool_id"])
                fingerprint = (item["version"], _compact(item["input_schema"]))
                if old is not None and old != fingerprint:
                    raise KTOError("version_conflict: inconsistent prefetched schema; repeat discovery")
                if old is not None:
                    continue
                fingerprints[item["tool_id"]] = fingerprint
                if used + len(encoded) + 1 > 48 * 1024:
                    continue
                selected.append(item)
                used += len(encoded) + 1
                if len(selected) == limit:
                    return selected
        return selected

    def prefetch_for_prompt(self, prompt, limit=5):
        """Prefetch with the user's own sentence as the single search query.

        The runtime does not have to invent queries: the server ignores short
        words unless they are all the query has. Control characters become
        spaces and the text is cut at 1024 UTF-8 bytes without splitting a
        character. A prompt with no searchable text returns no candidates.
        """
        if not isinstance(prompt, str):
            raise KTOError("invalid_arguments: prompt must be text")
        query = " ".join("".join(" " if ord(c) < 32 or c == "\x7f" else c for c in prompt).split())
        query = query.encode("utf-8", "ignore")[:1024].decode("utf-8", "ignore").strip()
        return self.prefetch_tools([query], limit) if query else []

    # Durable invocations (server in durable-coordinator mode): a call the
    # runtime may have to send again, such as a write after a lost connection,
    # goes through a receipt bound to a stable key, so it never runs twice.
    @staticmethod
    def new_idempotency_key():
        """A fresh key for one product tool call; keep it with that call."""
        return f"{int(time.time())}.{secrets.token_urlsafe(32)}"

    def invoke_durable(self, tool_id, version, arguments, idempotency_key):
        """Run a call through a durable receipt; resend with the same key and arguments.

        Returns the receipt: id, state (completed, pending, running,
        indeterminate, ...), expires_at and, when completed, result. A
        completed repeated call returns its recorded result without running
        the tool again; changed arguments with the same key are a conflict.
        """
        if not isinstance(idempotency_key, str) or not _IDEMPOTENCY_KEY.fullmatch(idempotency_key):
            raise KTOError("invalid_arguments: idempotency key must be <unix seconds>.<22-64 base64url characters>")
        if not _bounded_text(tool_id, 256) or not _bounded_text(version, 128) or not isinstance(arguments, dict):
            raise KTOError("invalid_arguments: tool_id, version and object arguments required")
        headers = dict(self.headers, **{"Idempotency-Key": idempotency_key})
        body = json.dumps({"tool_id": tool_id, "version": version, "arguments": arguments}).encode()
        return self._send(urllib.request.Request(self.base_url + "/v1/invocations", data=body, headers=headers))

    def _execute_durable(self, arguments):
        """Run the model's execute call through a receipt with a fresh key.

        A lost connection is resent with the same key (at most twice), which
        can never run the tool a second time. A pending receipt is resumed
        once. A completed call returns {"result": ...} like /v1/execute; any
        other state returns the receipt so the runtime can poll or reconcile.
        """
        if not isinstance(arguments, dict):
            raise KTOError("invalid_arguments: execute arguments must be an object")
        key, attempt = self.new_idempotency_key(), 0
        while True:
            try:
                receipt = self.invoke_durable(arguments.get("tool_id"), arguments.get("version"), arguments.get("arguments"), key)
                break
            except (urllib.error.URLError, OSError):
                if attempt == DURABLE_RESENDS:
                    raise KTOError("incomplete: connection lost; the outcome may be uncertain") from None
                time.sleep(0.2 * (2 ** attempt))
                attempt += 1
        if isinstance(receipt, dict) and receipt.get("state") == "pending":
            receipt = self.resume_invocation(receipt["id"])
        if isinstance(receipt, dict) and receipt.get("state") == "completed":
            return {"result": receipt.get("result")}
        return {"receipt": receipt}

    def invocation(self, receipt_id):
        """The current state of one of this user's durable receipts."""
        return self._send(urllib.request.Request(self._receipt_url(receipt_id), headers=self.headers))

    def resume_invocation(self, receipt_id):
        """Resume a pending receipt with the current authentication."""
        return self._send(urllib.request.Request(self._receipt_url(receipt_id) + "/resume", data=b"{}", headers=self.headers))

    def _receipt_url(self, receipt_id):
        if not _bounded_text(receipt_id, 128) or not _RECEIPT_ID.fullmatch(receipt_id):
            raise KTOError("invalid_arguments: invalid receipt id")
        return self.base_url + "/v1/invocations/" + receipt_id

    # Pulse (when enabled): the runtime reports what it saw and asks before it
    # picks a model. KTO never calls or switches models itself.
    def pulse(self, group=None):
        """Health of every monitored resource, or of one group's members."""
        return self._get("/v1/pulse", group=group)

    def budget(self):
        """This chat's reported usage against session_budget; stop calling models when exhausted is true."""
        return self._get("/v1/budget")

    def recommend(self, group):
        """The member of a fallback group to use now; recommended is None if none is usable."""
        return self._get("/v1/pulse/recommend", group=group)

    def report(self, resource_id, outcome, latency_ms, input_tokens=0, output_tokens=0, cost_micros=0):
        """Report one model or provider call.

        outcome is ok, error, timeout, rate_limited, unavailable or tool_error.
        Optional usage (tokens, cost in millionths of the currency unit) is summed
        per resource by Pulse.
        """
        sample = {"resource_id": resource_id, "outcome": outcome, "latency_ms": int(latency_ms)}
        usage = {"input_tokens": input_tokens, "output_tokens": output_tokens, "cost_micros": cost_micros}
        sample.update({name: int(value) for name, value in usage.items() if value})
        return self._post("/v1/pulse/report", {"samples": [sample]})


MAX_BATCH_EVENT_BYTES = 128 * 1024
MAX_BATCH_STREAM_BYTES = MAX_BATCH_EVENT_BYTES * 18


_IDEMPOTENCY_KEY = re.compile(r"[0-9]{1,12}\.[A-Za-z0-9_-]{22,64}")
_RECEIPT_ID = re.compile(r"[a-f0-9]{64}")


def _bounded_text(value, limit):
    if not isinstance(value, str) or not value or "\x00" in value:
        return False
    try:
        return len(value.encode("utf-8")) <= limit
    except UnicodeError:
        return False


def _batch_request(calls):
    if not isinstance(calls, list) or not 1 <= len(calls) <= 16:
        raise KTOError("invalid_arguments: batch needs 1..16 calls")
    requested, argument_bytes = set(), 0
    try:
        for call in calls:
            if not isinstance(call, dict) or set(call) != {"call_id", "tool_id", "version", "arguments"}:
                raise ValueError()
            if not _bounded_text(call["call_id"], 128) or call["call_id"] in requested or not _bounded_text(call["tool_id"], 128) or not _bounded_text(call["version"], 64) or not isinstance(call["arguments"], dict):
                raise ValueError()
            requested.add(call["call_id"])
            size = len(json.dumps(call["arguments"], allow_nan=False).encode())
            if size > 64 * 1024:
                raise ValueError()
            argument_bytes += size
        body = json.dumps({"calls": calls}, allow_nan=False).encode()
        if argument_bytes > 256 * 1024 or len(body) > 320 * 1024:
            raise ValueError()
    except (ValueError, TypeError, RecursionError, UnicodeError):
        raise KTOError("invalid_arguments: invalid or oversized batch calls") from None
    return body, requested


def _event_lines(response, deadline):
    pending, total = bytearray(), 0
    while True:
        if time.monotonic() >= deadline:
            raise KTOError("incomplete_batch: deadline reached; outcomes may be uncertain")
        chunk = response.read1(16 * 1024)
        if not chunk:
            if pending:
                raise KTOError("incomplete_batch: truncated event")
            return
        total += len(chunk)
        if total > MAX_BATCH_STREAM_BYTES:
            raise KTOError("bad_response: batch stream byte budget exceeded")
        pending.extend(chunk)
        while b"\n" in pending:
            end = pending.index(b"\n")
            if end + 1 > MAX_BATCH_EVENT_BYTES:
                raise KTOError("bad_response: batch event byte budget exceeded")
            yield bytes(pending[:end])
            del pending[:end + 1]
        if len(pending) >= MAX_BATCH_EVENT_BYTES:
            raise KTOError("bad_response: batch event byte budget exceeded")


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError()
        result[key] = value
    return result


def _event_json(raw):
    try:
        return json.loads(raw, object_pairs_hook=_unique_pairs)
    except (ValueError, RecursionError, UnicodeError):
        raise KTOError("bad_response: invalid batch event JSON") from None


class _BatchProtocol:
    def __init__(self, requested):
        self.requested, self.ids, self.seen = requested, {}, set()
        self.batch_id, self.ended = None, False

    def accept(self, event):
        if not isinstance(event, dict) or self.ended or not _bounded_text(event.get("batch_id"), 128):
            raise KTOError("bad_response: invalid batch event")
        kind = event.get("type")
        if self.batch_id is None:
            if kind != "start" or set(event) != {"type", "batch_id", "calls"} or not isinstance(event["calls"], list) or len(event["calls"]) != len(self.requested):
                raise KTOError("bad_response: invalid batch start")
            invocations = set()
            for call in event["calls"]:
                if not isinstance(call, dict) or set(call) != {"call_id", "invocation_id"} or not _bounded_text(call["call_id"], 128) or call["call_id"] not in self.requested or call["call_id"] in self.ids or not _bounded_text(call["invocation_id"], 128) or call["invocation_id"] in invocations:
                    raise KTOError("bad_response: invalid batch correlation")
                self.ids[call["call_id"]] = call["invocation_id"]
                invocations.add(call["invocation_id"])
            self.batch_id = event["batch_id"]
            return
        if event["batch_id"] != self.batch_id:
            raise KTOError("bad_response: mixed batch identity")
        if kind == "result":
            item = event.get("item")
            if set(event) != {"type", "batch_id", "item"} or not isinstance(item, dict) or set(item) not in ({"call_id", "invocation_id", "result"}, {"call_id", "invocation_id", "error"}):
                raise KTOError("bad_response: invalid batch result")
            call_id = item["call_id"]
            if not _bounded_text(call_id, 128) or call_id not in self.ids or call_id in self.seen or item["invocation_id"] != self.ids[call_id]:
                raise KTOError("bad_response: invalid result correlation")
            if "error" in item and (not isinstance(item["error"], dict) or set(item["error"]) != {"code", "message"} or not _bounded_text(item["error"]["code"], 64) or not _bounded_text(item["error"]["message"], 1024)):
                raise KTOError("bad_response: invalid result error")
            self.seen.add(call_id)
        elif kind == "end":
            if set(event) != {"type", "batch_id", "completed"} or type(event["completed"]) is not int or event["completed"] != len(self.ids) or len(self.seen) != len(self.ids):
                raise KTOError("incomplete_batch: inconsistent completion")
            self.ended = True
        else:
            raise KTOError("bad_response: unexpected batch event")


def _compact(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _lossless_numbers(value):
    if isinstance(value, decimal.Decimal):
        converted = float(value)
        if not math.isfinite(converted) or decimal.Decimal(json.dumps(converted)) != value:
            raise ValueError()
        return converted
    if isinstance(value, dict):
        return {key: _lossless_numbers(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_lossless_numbers(item) for item in value]
    return value


def _prefetch_candidate(candidate):
    try:
        if not isinstance(candidate, dict) or any(not _bounded_text(candidate.get(key), maximum) for key, maximum in (("tool_id", 128), ("name", 128), ("description", 1024), ("version", 64))):
            raise ValueError()
        schema = _lossless_numbers(candidate["input_schema"])
        if not isinstance(schema, dict) or schema.get("type") != "object" or len(_compact(schema)) > 16 * 1024:
            raise ValueError()
        item = {key: candidate[key] for key in ("tool_id", "name", "description", "version")}
        item["input_schema"] = schema
        return item, _compact(item)
    except (KeyError, ValueError, TypeError, OverflowError, UnicodeError, RecursionError):
        raise KTOError("bad_response: invalid, oversized or lossy prefetch candidate") from None
