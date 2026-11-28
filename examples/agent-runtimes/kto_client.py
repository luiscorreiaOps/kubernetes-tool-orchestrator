"""A small KTO client for agent runtimes.

The agent keeps the model loop. KTO provides the tools: the model sees a few
meta-tools (search, execute, and, when enabled, read_result and pulse) instead of
the whole catalog, and every call is authorized with the end user's token, which
the agent forwards. The runtime-specific loops live next to this file:
bedrock_agentcore.py and foundry_hosted_agent.py.

Standard library only; Python 3.10+.
"""
import json
import urllib.error
import urllib.parse
import urllib.request

MAX_TOOL_ROUNDS = 8  # the runtime owns the tool-iteration budget
MAX_RESPONSE_BYTES = 16 * 1024 * 1024  # never read an unbounded body
MAX_ERROR_BYTES = 64 * 1024
PULSE_TOOL = "tool_orchestrator_pulse"
ROUTES = {
    "tool_orchestrator_search_tools": "/v1/search",
    "tool_orchestrator_execute_tool": "/v1/execute",
    "tool_orchestrator_read_result": "/v1/results/read",
}


class KTOError(Exception):
    """A bounded tool error: return it to the model instead of retrying blindly."""


def _json(raw):
    try:
        return json.loads(raw)
    except ValueError:
        raise KTOError("bad_response: KTO returned invalid JSON") from None


class KTOClient:
    """One client per user request; never share one between users or agents."""

    def __init__(self, base_url, user_token, agent_id=None, session_id=None, timeout=30):
        self.base_url = base_url.rstrip("/")
        self.headers = {"Authorization": "Bearer " + user_token, "Content-Type": "application/json"}
        # The selected product agent and chat session. KTO passes them to your
        # identity service, which verifies the user may use them.
        if agent_id:
            self.headers["X-Product-Agent-ID"] = agent_id
        if session_id:
            self.headers["X-Chat-Session-ID"] = session_id
        self.timeout = timeout
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def _post(self, path, body):
        return self._send(urllib.request.Request(self.base_url + path, data=json.dumps(body).encode(), headers=self.headers))

    def _get(self, path, **query):
        query = {name: value for name, value in query.items() if value}
        suffix = "?" + urllib.parse.urlencode(query) if query else ""
        return self._send(urllib.request.Request(self.base_url + path + suffix, headers=self.headers))

    def _send(self, request):
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                raw = response.read(MAX_RESPONSE_BYTES + 1)
        except urllib.error.HTTPError as error:
            with error:
                try:
                    detail = json.loads(error.read(MAX_ERROR_BYTES) or b"{}")
                except ValueError:
                    detail = {}
            raise KTOError(f"{detail.get('code', error.code)}: {detail.get('message', 'tool call failed')}") from None
        if len(raw) > MAX_RESPONSE_BYTES:
            raise KTOError("result_too_large: enable large results in KTO")
        return _json(raw)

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
        if name in ROUTES:
            return self._post(ROUTES[name], arguments)
        if name == PULSE_TOOL:
            result = self._mcp("tools/call", {"name": name, "arguments": arguments})
            return _json(result["content"][0]["text"])
        raise KTOError("invalid_arguments: unknown meta-tool " + str(name))

    # Pulse (when enabled): the runtime reports what it saw and asks before it
    # picks a model. KTO never calls or switches models itself.
    def pulse(self, group=None):
        """Health of every monitored resource, or of one group's members."""
        return self._get("/v1/pulse", group=group)

    def recommend(self, group):
        """The member of a fallback group to use now; recommended is None if none is usable."""
        return self._get("/v1/pulse/recommend", group=group)

    def report(self, resource_id, outcome, latency_ms):
        """Report one model or provider call: outcome is ok, error, timeout, rate_limited or unavailable."""
        sample = {"resource_id": resource_id, "outcome": outcome, "latency_ms": int(latency_ms)}
        return self._post("/v1/pulse/report", {"samples": [sample]})
