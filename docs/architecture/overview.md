# Architecture

KTO is a tool-dispatch service with an extensible Go library. Calling it a
complete agent framework would overstate its scope. Its orchestration boundary
covers authorized discovery, validation, bounded dispatch, result protection,
and isolated reference CLI sessions.

```mermaid
flowchart TD
  subgraph Runtime[Existing AI runtime]
    Router[Manual selection or automatic router]
    A[Agent A context]
    B[Agent B context]
    Model[Foundation model and conversation loop]
    Router --> A
    Router --> B
    A --> Model
    B --> Model
  end
  Model --> API[tool-orchestrator-api]
  API --> Identity[Verified identity provider]
  API --> Registry[Scoped registry provider]
  API --> Targets[Allowlisted HTTP and MCP targets]
  API --> CLI[tool-orchestrator-cli-controller]
  CLI --> Admission[Independent session admission]
  Admission --> Session[tool-orchestrator-session-runtime]
  Session --> Result[Bounded redacted result]
  Targets --> Result
  Result --> Model
```

`tool-orchestrator-api` has no reason to create Kubernetes pods or read session credentials.
`tool-orchestrator-cli-controller` has narrowly scoped pod-management permissions in the
session namespace. `tool-orchestrator-session-runtime` has no Kubernetes or cloud identity.
Admission approval is controlled independently of the controller's service account.

The core interfaces are `Authenticator`, `Registry`, `Credentials`, `Policy`,
`Executor`, and `Observer`. Providers are replaceable without changing the model
contract. The HTTP integration provider is a port for an existing implementation,
not a cloud service emulator. The reference memory/environment providers support
local examples; production identity validation requires a real verified provider.

No tool implementation is loaded into the API process. Catalog entries omit
schemas and routes. Selected definitions are resolved for discovery or execution,
and credential resolution happens only after authorization and queue rechecks.
MCP sessions are created only when an MCP tool is actually invoked. By default
each call opens its own session; a target's optional `session_pool` reuses one
per tenant, actor, agent, chat and credential, never across identities. As an MCP client, KTO speaks Streamable HTTP with JSON
or event-stream responses (protocol 2025-11-25, 2025-06-18, or 2025-03-26). Its
own `/mcp` facade answers with JSON responses.

KTO does not own prompts, model weights, inference policies, knowledge bases,
agent memory, conversation storage, instruction packages, or the user's UI.
These remain in the runtime and its existing data services. See the
[integration guide](../getting-started/integration.md) for the multi-agent cycle and registration.
