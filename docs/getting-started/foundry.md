# Microsoft Foundry hosted agents

KTO works with Foundry hosted agents the same way it works with any runtime:
the agent keeps the model loop and calls KTO for tools. KTO runs on Kubernetes
next to your tools; the agent reaches it over a private network.

```mermaid
flowchart LR
  U[User] --> C[Your application]
  C -->|Foundry token + x-client-kto-token| A[Foundry hosted agent]
  A -->|Responses API| M[Model deployment]
  A -->|user token| K[KTO]
  K --> T[HTTP and MCP tools]
```

## Option 1: the agent calls KTO directly (recommended)

1. **Network.** Hosted agents reach private resources through virtual network
   injection (a delegated subnet), including peered networks. Expose
   `tool-orchestrator-api` through an internal load balancer reachable from
   that subnet. Do not expose KTO publicly. Network injection has to be part of
   the Foundry account when it is created; check the current Foundry networking
   limits before you plan the rollout.
2. **Identity.** Foundry does not forward the caller's `Authorization` header
   to the container. Your application, which already authenticated the user,
   sends the user's token for KTO in a forwarded `x-client-*` header:

   | Header | Value |
   | --- | --- |
   | `x-client-kto-token` | The user's access token for KTO (no `Bearer` prefix) |
   | `x-client-kto-agent-id` | Optional: the selected product agent |
   | `x-client-kto-session-id` | Optional: the chat session |

   The agent passes the token to KTO as `Authorization: Bearer`. Configure KTO's
   `auth` to validate it, for example [OIDC](../deployment/oidc.md) with your
   Microsoft Entra ID tenant (`https://login.microsoftonline.com/<tenant-id>/v2.0`
   and the KTO API audience) or with your existing identity provider. KTO never
   trusts identity sent by the model.
3. **Tools.** Give the model KTO's meta-tools instead of your tool list.
   [`examples/agent-runtimes/foundry_hosted_agent.py`](../../examples/agent-runtimes/foundry_hosted_agent.py)
   contains the Responses API tool loop and the hosting entry point:

```python
from kto_client import KTOClient
from foundry_hosted_agent import run_turn

kto = KTOClient("http://kto.internal.example:8080", user_token, agent_id="sales-assistant", session_id=chat_id)
openai = project.get_openai_client()  # azure.ai.projects.AIProjectClient
answer = run_turn(openai.responses, model_deployment, [{"role": "user", "content": "Summarize last month's refunds"}], kto)
```

Token handling rules:

- Keep the token out of prompts, model input, conversation history, outputs,
  and logs. Redact `x-client-kto-token` in proxies and telemetry.
- Foundry does not refresh or exchange the token; a turn must finish within its
  lifetime. Do not keep it for background work.
- Send it only to KTO's fixed URL, never to a URL chosen by the model.

## Option 2: KTO as an MCP server for the agent

KTO's `/mcp` endpoint lists the meta-tools over MCP (JSON responses, protocol
`2025-11-25`), so it can be attached to an agent as an MCP tool. The platform
then calls KTO, so the user's identity must still reach KTO as a token KTO can
validate. Without it, KTO rejects the calls instead of acting as the platform.
Confirm the supported MCP transport, protocol versions, and authentication
options before choosing this path.

## Option 3: KTO in front of an existing MCP gateway

If your tools already sit behind an MCP gateway (for example Azure API
Management exposing MCP servers, with a policy that authorizes each call),
register the gateway as a KTO MCP target. KTO adds lazy discovery, limits, and
large results; the gateway keeps routing and authorization.

```json
"targets": {
  "gateway": {"kind": "mcp", "url": "https://<gateway-host>/<server>/mcp",
              "credential_headers": ["Authorization"]}
}
```

`credential_headers` sends the credential resolved for the call (for example the
user's own token, returned by your registry only for this target) in the header
the gateway checks.

When a target accepts Microsoft Entra ID tokens (Azure API Management with
`validate-jwt`, Azure Functions with Entra authentication, Azure DevOps or
Microsoft Graph), `azure_entra` gets the token without a stored secret, from
the KTO pod's Azure Workload Identity:

```json
"targets": {
  "devops-tools": {"kind": "http", "url": "https://<tool-host>/call",
                   "azure_entra": {"scope": "<resource-app-id>/.default", "on_behalf_of": true}}
}
```

With `on_behalf_of`, the target receives a token that acts as the verified
user, so its own permissions (for example who may approve a pipeline run)
apply to every call; without it, the call uses KTO's application identity.
On-behalf-of requires the user's bearer to be an Entra access token issued to
KTO's client ID, and the application registration to be allowed to request the
target scope for users (admin consent). See the `azure_entra` row in
[configuration](configuration.md#execution-targets-targets-mode-tool-api). See
[`examples/registry-bridge`](../../examples/registry-bridge/README.md) for a
catalog bridge over Azure Cosmos DB or Amazon DynamoDB.

## Long or slow tools

- Every tool call has a deadline (`timeout_seconds`, at most 120 seconds) and
  returns a clear error when it expires, so a turn never waits on a stuck tool.
- A slow tool uses only its own concurrency slots (`targets.<name>.concurrency`),
  and each user has a fair share of each replica.
- With [large results](../features/large-results.md) enabled, a big response
  becomes a preview and a reference that the model reads page by page with
  `tool_orchestrator_read_result`.
- With [Pulse](../features/pulse.md) enabled, the agent reports the outcome of
  each model call (`KTOClient.report`) and asks `KTOClient.recommend` which
  deployment of a fallback group to use.
