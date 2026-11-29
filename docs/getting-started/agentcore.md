# Amazon Bedrock AgentCore

The same integration for Microsoft Foundry is in [Foundry hosted agents](foundry.md).

KTO works with agents hosted on AgentCore Runtime the same way it works with any
runtime: the agent keeps the model loop and calls KTO for tools. KTO runs on EKS
next to your tools; the agent reaches it over the VPC.

```mermaid
flowchart LR
  U[User] -->|OIDC token| A[AgentCore Runtime agent]
  A -->|Converse| B[Bedrock model]
  A -->|same user token| K[KTO on EKS]
  K --> T[HTTP and MCP tools]
```

## Option 1: the agent calls KTO directly (recommended)

1. **Network.** Configure the agent runtime with VPC access and expose
   `tool-orchestrator-api` through an internal load balancer (for example an
   internal NLB Service). Do not expose KTO publicly.
2. **Identity.** Configure inbound JWT authorization on the agent runtime with
   your identity provider, and make the user's token available to the agent
   code. Forward it unchanged to KTO. Configure KTO's `auth` with your identity
   service, which validates that token and returns tenant, user, agent, and
   session. KTO never trusts identity sent by the model.
3. **Tools.** Give the model KTO's meta-tools instead of your tool list.
   [`examples/agent-runtimes/bedrock_agentcore.py`](../../examples/agent-runtimes/bedrock_agentcore.py)
   contains the Bedrock Converse loop over the shared
   [`kto_client.py`](../../examples/agent-runtimes/kto_client.py):

```python
import boto3
from kto_client import KTOClient
from bedrock_agentcore import run_turn

kto = KTOClient("http://kto.internal.example:8080", user_token, agent_id="sales-assistant", session_id=chat_id)
bedrock = boto3.client("bedrock-runtime")
messages = [{"role": "user", "content": [{"text": "Summarize last month's refunds"}]}]
answer = run_turn(bedrock, model_id, messages, kto)
```

Use a separate `KTOClient` per user request; never share one between users or
agents.

## Option 2: through AgentCore Gateway

KTO's `/mcp` endpoint lists the meta-tools over MCP (JSON responses, protocol
`2025-11-25`), so it can be registered as an MCP target. The Gateway then calls
KTO with its own credential, so the user's identity must still reach KTO, for
example through a request interceptor that forwards the verified user token.
Without it, KTO rejects the calls instead of acting as the Gateway. Confirm the
Gateway's supported MCP transport and protocol versions before choosing this path.

## Option 3: KTO in front of an existing AgentCore Gateway

If your tools already sit behind an AgentCore Gateway (for example with a
request interceptor that authorizes each call), register the Gateway as a KTO
MCP target. KTO adds lazy discovery, limits, and large results; the Gateway and
its interceptor keep routing and authorization.

```json
"targets": {
  "gateway": {"kind": "mcp", "url": "https://<id>.gateway.bedrock-agentcore.us-east-1.amazonaws.com/mcp",
              "credential_headers": ["X-User-Token"]}
}
```

- Tool `remote_name` is the Gateway tool name, `{target}___{tool}`.
- KTO sends `X-Agent-ID` (header names are case-insensitive) and the verified
  context headers on every call.
- `credential_headers` sends the credential resolved for the call (for example
  the user's own token, returned by your registry bridge only for this target)
  in the header your interceptor reads. Add `"Authorization"` too if the Gateway
  uses JWT inbound authorization. For a Gateway with `AWS_IAM` inbound
  authorization, add `"aws_sigv4": {"service": "bedrock-agentcore", "region": "<region>"}`
  and give the KTO service account a role (Pod Identity or IRSA) allowed to
  invoke the Gateway; the user token still goes in `X-User-Token`.
- KTO negotiates the MCP protocol version and reads event-stream responses.
- See [`examples/registry-bridge`](../../examples/registry-bridge/README.md)
  for a catalog bridge over Amazon DynamoDB or Azure Cosmos DB.

## Long or slow tools

This is where KTO removes the usual causes of a stuck agent:

- Every tool call has a deadline (`timeout_seconds`, at most 120 seconds), well
  below AgentCore session limits, and returns a clear error when it expires.
- A slow tool uses only its own concurrency slots (`targets.<name>.concurrency`),
  and each user has a fair share of each replica.
- With [large results](../features/large-results.md) enabled, a big response
  becomes a preview and a reference. The model reads it page by page or searches
  it with `tool_orchestrator_read_result`, so no single tool result can flood the
  model context.
- With [Pulse](../features/pulse.md) enabled, the agent reports the outcome of
  each Bedrock call (`KTOClient.report`) and asks `KTOClient.recommend` which
  model of a fallback group to use. Pulse probes do not call Bedrock, so Bedrock health
  comes from these reports.
