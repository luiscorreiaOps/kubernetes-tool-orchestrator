# Quickstart: register one HTTP tool

This example runs the orchestrator locally with one tool and shows the calls an
AI runtime makes during a turn. It uses local fixture identities; production
deployments replace them with a verified identity provider (see
[integration](../../docs/getting-started/integration.md)).

## 1. Point the orchestrator at your tool

A tool is an HTTP (or MCP) endpoint you already run. Adding one takes three
entries in [`config.json`](config.json):

| Entry | Purpose |
| --- | --- |
| `targets.<alias>` | The server-side URL of your service. Models never see or choose it. |
| `registry.snapshot.tools[]` | The tool definition: ID, version, description, input schema, and target alias. |
| `registry.snapshot.agents[].bindings[]` | Which product agent may use the tool. Unbound tools are invisible. |

Your service receives `POST {"name": "<remote_name>", "arguments": {...}}` with
the verified `X-Tenant-ID`, `X-Actor-ID`, `X-Agent-ID`, `X-Session-ID`, and
`X-Tool-Invocation-ID` headers, and returns JSON. See
[`example_tool.py`](example_tool.py). For MCP servers, use `"kind": "mcp"`
(Streamable HTTP, JSON or event-stream responses). For tool credentials, add `secret_ref` and a
credential provider; credentials are resolved per call and never reach the model.

## 2. Run it

```bash
./scripts/build.sh
export QUICKSTART_RUNTIME_TOKEN=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
python3 examples/quickstart/example_tool.py &
bin/tool-orchestrator examples/quickstart/config.json &
python3 examples/quickstart/runtime_client.py
```

Expected output: the two meta-tools, the discovered schema, one result, and two
batch results keyed by `call_id`. Each execution writes one structured audit
event to stdout without arguments or results.

## 3. Connect your runtime

Send the model only the two meta-tools returned by `/mcp` `tools/list`
(`tool_orchestrator_search_tools`, `tool_orchestrator_execute_tool`). Translate
the model's calls into `/v1/search` and `/v1/execute`, and return results under
the model's original tool-call ID. [`runtime_client.py`](runtime_client.py)
shows the sequence without a model.

## Next steps

- Kubernetes deployment: [installation](../../docs/deployment/installation.md).
- Isolated CLI tools: [CLI image security](../../docs/deployment/cli-image-security.md) and
  [session admission](../../docs/deployment/session-admission.md).
- Internet search and page reading: [Internet tools](../../docs/features/internet-tools.md).
- Sub-task plans with inherited, narrowed permissions: [task plans](../../docs/reference/task-plans.md).
