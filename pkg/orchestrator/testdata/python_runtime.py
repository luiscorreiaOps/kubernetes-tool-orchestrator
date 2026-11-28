"""Exercise the public protocol from a Python runtime without model inference.

Identity is supplied by the runtime bearer; payloads select tools and delegate
within server policy. No cloud key, production token, or paid provider is used.
"""

import concurrent.futures
import json
import sys
import urllib.error
import urllib.request


def request(base, token, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        base + path,
        data=data,
        headers={"Authorization": "Bearer " + token,
                 "Content-Type": "application/json"},
    )
    # The fixture permits only a configured local endpoint, disables environment
    # proxies, and performs no automatic retry after unknown side effects.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=10) as response:
            return response.status, json.loads(response.read((5 << 20) + 1))
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read(65537))


def cycle(base, token, index):
    status, found = request(base, token, "/v1/search", {"query": "echo", "limit": 1})
    assert status == 200, found
    tool = found["tools"][0]

    def call(label):
        return {"call_id": label, "tool_id": tool["tool_id"],
                "version": tool["version"],
                "arguments": {"message": f"marker-{index}-{label}"}}

    plan = {
        "calls": [call("root")],
        "nodes": [
            {"id": "child", "agent_id": "child", "tool_ids": [tool["tool_id"]],
             "timeout_ms": 1000, "calls": [call("child-call")]},
            {"id": "nested", "parent_id": "child", "agent_id": "grandchild",
             "tool_ids": [tool["tool_id"]], "timeout_ms": 1000,
             "calls": [call("nested-call")]},
        ],
    }
    status, output = request(base, token, "/v1/tasks/execute", plan)
    assert status == 200, output
    assert len(output["results"]) == 3, output
    for result, agent, label in zip(
            output["results"], ["product-a", "child", "grandchild"],
            ["root", "child-call", "nested-call"]):
        assert "error" not in result, result
        assert result["call_id"] == label, result
        assert result["result"]["agent"] == agent, result
        assert result["result"]["message"] == f"marker-{index}-{label}", result
        assert result["task_id"] and result["invocation_id"], result
    plan["nodes"][0]["agent_id"] = "unapproved"
    status, _ = request(base, token, "/v1/tasks/execute", plan)
    assert status == 403, status
    status, _ = request(base, "invalid-identity", "/v1/catalog")
    assert status == 401, status
    return len(output["results"])


def main():
    base, token = sys.argv[1:3]
    assert base.startswith("http://127.0.0.1:"), "Local fixture endpoint required"
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda index: cycle(base, token, index), range(8)))
    print(json.dumps({"runtime": "Python", "cycles": len(results),
                      "correlated_task_calls": sum(results), "status": "passed"}))


if __name__ == "__main__":
    main()
