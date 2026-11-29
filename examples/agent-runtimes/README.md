# Agent runtime examples

KTO does not run the model loop; your agent runtime does. These files show the
same integration on two managed runtimes, with one shared client.

| File | What it is |
| --- | --- |
| `kto_client.py` | `KTOClient`: meta-tools, tool calls, bounded batch events, authorized prefetch and Pulse. Standard library only, runtime-neutral |
| `bedrock_agentcore.py` | Tool loop for Amazon Bedrock AgentCore Runtime (Bedrock Converse) |
| `foundry_hosted_agent.py` | Tool loop and Responses-protocol host for Microsoft Foundry hosted agents |
| `test_*.py` | Unit tests with fakes (no network, no cloud SDK) |

Guides: [AgentCore](../../docs/getting-started/agentcore.md),
[Foundry hosted agents](../../docs/getting-started/foundry.md).

## Rules that apply to every runtime

- Forward the end user's token to KTO; never use a runtime or agent identity in
  its place. KTO rejects calls it cannot attribute to a user.
- One `KTOClient` per user request.
- The model sees the meta-tools only. Tool errors go back to the model as tool
  results; the loop stops after `MAX_TOOL_ROUNDS` rounds.
- Never put the user's token in prompts, model input, conversation history, or logs.

## Where the user's token comes from

| Runtime | How the token reaches the agent code | Passed to KTO as |
| --- | --- | --- |
| AgentCore Runtime | Inbound JWT authorization; the agent code receives the caller's token | `Authorization: Bearer` |
| Foundry hosted agent | The caller's `Authorization` is not forwarded to the container. The calling application sends the user's token in `x-client-kto-token` (the `x-client-` prefix is forwarded) | `Authorization: Bearer` |

The selected product agent and chat session go to KTO as `X-Product-Agent-ID`
and `X-Chat-Session-ID` (from `x-client-kto-agent-id` and
`x-client-kto-session-id` on Foundry); your identity service verifies the user
may use them.

## Run the tests

```bash
python -m pip install coverage==7.17.5
python -I -m coverage run --branch --include='kto_client.py,bedrock_agentcore.py,foundry_hosted_agent.py' -m unittest discover -s . -p 'test_*.py'
python -I -m coverage report -m --fail-under=100
```

## Foundry container

`foundry_hosted_agent.py` runs as the container entry point. It needs
`azure-ai-agentserver-responses`, `azure-ai-projects`, and `azure-identity`,
listens on port 8088 through the hosting adapter, and reads:

| Variable | Meaning |
| --- | --- |
| `FOUNDRY_PROJECT_ENDPOINT` | Set by the platform |
| `MODEL_DEPLOYMENT_NAME` | Model deployment used by the loop |
| `KTO_URL` | KTO API URL reachable from the agent's network |
| `AGENT_INSTRUCTIONS` | Optional system instructions |

## Optional batch events and prefetch

See the [protocol, limits and client example](../../docs/features/batch-events.md).
The helpers are explicit runtime APIs; the example model loops continue to use
their existing discovery path. Enable `batch_events_enabled` on the server for
the NDJSON route. Prefetch uses existing authorized search and needs no new route;
`prefetch_for_prompt(prompt)` searches with the user's own sentence, so the
runtime can call it before its first model call without inventing queries.

Pointed at a `durable-coordinator`, the client sends executions through
receipts with idempotency keys on its own, so a write resent after a lost
connection never runs twice; see
[durable invocations](../../docs/features/durable-invocations.md#runtime-protocol).
