"""How an AI runtime uses the orchestrator during one conversation turn.

The runtime keeps the model, conversation, router, and tool-call IDs. It gives
the model two meta-tools and translates the model's calls into HTTP requests.
This script replaces the model with fixed choices so it runs without a provider.
"""
import json
import os
import urllib.request

BASE = os.environ.get("ORCHESTRATOR_URL", "http://127.0.0.1:8080")
TOKEN = os.environ["QUICKSTART_RUNTIME_TOKEN"]  # the runtime's verified bearer


def post(path, body):
    request = urllib.request.Request(BASE + path, data=json.dumps(body).encode(), headers={"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json"})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=30) as response:
        return json.load(response)


def model_tools():
    """The two meta-tools to send to the model instead of the full catalog."""
    request = urllib.request.Request(BASE + "/mcp", data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode(), headers={"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json"})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=10) as response:
        return json.load(response)["result"]["tools"]


if __name__ == "__main__":
    print("meta-tools for the model:", [t["name"] for t in model_tools()])
    # 1. The model calls tool_orchestrator_search_tools(query="weather").
    found = post("/v1/search", {"query": "weather", "limit": 3})["tools"]
    tool = found[0]
    print("discovered:", tool["tool_id"], "schema:", json.dumps(tool["input_schema"]))
    # 2. The model calls tool_orchestrator_execute_tool with arguments matching the schema.
    result = post("/v1/execute", {"tool_id": tool["tool_id"], "version": tool["version"], "arguments": {"city": "Lisbon"}})
    print("result:", json.dumps(result["result"]))
    # 3. Several independent calls in one request; results keep their call_id.
    batch = post("/v1/execute-batch", {"calls": [{"call_id": c, "tool_id": "get_weather", "version": "1", "arguments": {"city": c}} for c in ["Paris", "Tokyo"]]})
    print("batch:", [(r["call_id"], r.get("result")) for r in batch["results"]])
