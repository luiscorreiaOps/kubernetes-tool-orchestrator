# Tool registry bridge

A KTO private provider for platforms that already keep their tool catalog,
agent bindings, and access rules in a document database and run the tools
behind an MCP gateway or serverless functions. KTO reads the existing records
through this bridge; nothing is copied or migrated, and the bridge never writes
to the data store.

| | AWS (`backend: aws`) | Azure (`backend: azure`) |
| --- | --- | --- |
| Records | Amazon DynamoDB tables | Azure Cosmos DB for NoSQL containers |
| Function execution | AWS Lambda (`lambda:InvokeFunction`) | Azure Functions (HTTPS) |
| Bridge identity | IAM role (IRSA or EKS Pod Identity) | Microsoft Entra workload identity (`DefaultAzureCredential`) |
| Configuration | `config.aws.example.json` | `config.azure.example.json` |
| Dependencies | `requirements-aws.txt` | `requirements-azure.txt` |

- `bridge.py`: the cloud-neutral service (Python 3.12+); `backends/aws.py` and
  `backends/azure.py` hold the store and function invoker of each cloud. The
  SDK of the selected backend is imported only at startup.
- `Dockerfile`: non-root image (uid 65532); `--build-arg BACKEND=aws|azure`
- `tests/test_unit*.py`: unit tests with fakes (no network, no cloud): signature conversion, versions,
  access rule, bindings, credentials, tickets, function payloads, both backends, discovery, the HTTP layer and `main()`
- `tests/test_e2e.py`: DynamoDB Local, the bridge, and the real KTO binary
- `tests/support.py`: shared test helpers (RS256 tokens, a scripted HTTP server)

The HTTP layer, service token, runtime proof checks, and limits are adapted
from the [reference provider](../reference-provider/README.md). The exact
contracts are in [contracts](../../docs/reference/contracts.md).

## Architecture

```text
 agent runtime ──bearer──▶ KTO (tool-api)
                            │  registry + credentials: kind http
                            ▼
                     registry bridge ──point reads/queries──▶ DynamoDB or Cosmos DB: tools, agents,
                            │                                    user-owned MCP servers, access rows
                            └──GET (user bearer)──▶ MCP discovery endpoint (schemas of shared MCP tools)

 Execution, option A (default)                     Execution, option B
 KTO ──MCP tools/call {target}___{tool}──▶         KTO ──POST /execute──▶ bridge ──Lambda or Azure Functions──▶
     MCP gateway (interceptor/policy) ──▶ targets      HTTP-tool function / MCP-tool function
```

KTO asks the bridge for the agent's bindings, slim metadata, and full
definitions; it never sees tables, URLs, or cloud credentials. The bridge needs
a cloud identity; KTO does not.

## Mapping to KTO

| KTO field | Catalog tool (tools table) | Shared MCP server tool | User-owned MCP server tool |
| --- | --- | --- | --- |
| `tool_id` | item `tool_id` | `mcp:{mcp_id}:{tool_name}` | `mcp:{mcp_id}:{tool_name}` |
| `name` | item `name` | `{target}___{tool}` | `{target}___{tool}` |
| `remote_name` | `naming.http`, default `http-tools___{tool_name}` | `naming.mcp`, default `{mcp_target}___{mcp_tool_name}` | same as shared |
| `version` | first 16 hex of SHA-256 over the canonical item (minus `version_exclude`), the served schema, effect, target, and remote name | binding `version` + `+` + `schema_fingerprint` (first 16 chars; schema hash when absent) | hash of the operation, owner, visibility, effect, target |
| `input_schema` | item `input_schema` when present, else converted from `function_signature` | discovery `input_schema` | operation `input_schema` (for example converted from OpenAPI), used as is |
| `effect` | `read` unless `effects.write_tools` or `tool_fields.effect` say `write` | same rule | same rule |
| `target` | `execution.gateway.target` (option A) or `execution.function.target` (option B) | same | same |
| `secret_ref` | `user-token` (option A), empty or the ticket reference (option B) | same | same |

`mcp_target` is `naming.mcp_targets[mcp_id]` when set, otherwise the `mcp_id`.
The `{target}___{tool}` name (three underscores) is the default gateway
tool-naming convention (configurable in `naming`); the same name is the access resource.

### What is served

A tool is served only when every check passes:

1. The agent item binds it: its ID in the tool list attribute, or its name in a
   MCP binding (`mcp_id`, `tool_names`).
2. Catalog tools: the item exists, `is_active` is `true`, and the schema is
   usable. Shared MCP bindings: `state` is the ready value and discovery has
   the tool with the binding's version (`require_version_match`).
3. The access rule allows it (below), except private user-owned tools, which
   are checked by owner instead (configurable).

Anything else is left out of `/bindings`, so the model never discovers it.
A tool whose signature or schema cannot be served is quarantined: not served,
and logged once per hour as `tool_quarantined` with its ID and the reason.

### Lifecycle

- **Catalog tools** are managed by administrators in the tools table. The
  bridge only reads them.
- **User-owned MCP servers** (table `tables.user_mcp`, disabled when `name` is
  `null`) hold `owner` (the user's `sub`), `visibility` (`private` or
  `public`), and `operations`, each with `tool_name`, `description`,
  `input_schema`, and optional `published_tool_id`. A private server's tools
  are served only to the owner (`owner` equals the verified `sub`) and only
  when the agent binds them. With `access_rule_for_private: true` the access
  rule applies on top of the owner check. Public servers follow the access
  rule.
- **Publishing**: an operation with `published_tool_id` is served once, under
  the catalog tool ID, with the catalog definition and the normal access rule.
  The private `mcp:{id}:{tool}` entry is not served, so the model never sees
  the same tool twice.
- **Changes**: any change to a served item, operation, or discovery
  fingerprint changes the KTO version; KTO answers `version_conflict` and the
  runtime discovers again. Binding changes change the revision.

## Access rule

Grant rows in the access table have `PK = <principal key>` and
`SK = RES#{target}___{tool}`. For each principal, the bridge runs one
single-partition query, bounded in pages: on DynamoDB a strongly consistent
`Query` with `PK = :key AND begins_with(SK, :prefix)`; on Cosmos DB
`SELECT VALUE c[@sort] FROM c WHERE c[@partition] = @value AND STARTSWITH(c[@sort], @prefix)`
on a container partitioned by `/PK` (parameterized, never concatenated):

| Principal | Default key | Source |
| --- | --- | --- |
| user | `USER#{sub}` | `sub` of the verified bearer |
| role | `ROLE#{group}` | each group in the bearer's `group_claims` (default `["groups"]`) |
| custom | `CUSTOM#{custom_id}` | optional claim `custom_id_claim` |
| agent | `AGENT#{agent_id}` | the verified product agent |
| public | `PUBLIC#all` | always queried |

```text
allowed = ((user ∪ roles ∪ custom) ∩ agent) ∪ public
```

With `attributes` configured, organizational attributes of the user can be
principals too, for example `"subject_templates": ["USER#{sub}", "ROLE#{group}",
"BU#{bu}", "SQUAD#{squad}"]`. The bridge reads them from `attributes.url` (for
example the platform's `/user/me`) with the user bearer, takes each configured
field by dot path (a string, number or list), caches them per bearer and
remembers them per user for calls without a bearer (`cache_seconds`). An
attribute is fetched only when a template or an injected argument uses it; a
failed fetch denies the request instead of dropping the principal.

A user grant without an agent grant is denied; an agent grant without a user,
role, or custom grant is denied; a public grant is allowed for everyone. Keys,
prefix, attribute names, and templates are configurable (`access.*`).
`access.mode: agent_only` serves every bound tool without the access table.

Groups come from the verified token, so calls without a bearer (for example a
tool target in option B) use the groups remembered from the user's last
verified call (`identity_cache_seconds`, default 60). Without them only the
user, agent, and public rows apply.

## Signature conversion

For catalog tools without `input_schema`, `function_signature` such as
`tickets.search(query: str, limit: int = 10) -> list` becomes an object schema
with `additionalProperties: false`:

| Python type | JSON Schema |
| --- | --- |
| `str`, `int`, `float`, `bool` | `string`, `integer`, `number`, `boolean` |
| `list`, `List[x]`, `list[x]`, `Sequence[x]` | `array` (with `items`) |
| `dict`, `Dict[str, x]` | `object` (with `additionalProperties`) |
| `Optional[x]`, `x \| None`, `Union[...]` | `anyOf` with `null`; not required |
| `Literal[...]` | `enum` |
| `Any`, no annotation | `{}` |
| unknown (`datetime`, custom classes) | `{"description": "Value of type <name>"}` |

Parameters without a default and without `None` in their type are required.
Literal defaults are kept as `default`. `**kwargs` allows additional
properties. `*args`, unparseable text, or a result outside KTO's schema
envelope quarantines the tool. Parsing uses Python's `ast` and never executes
the text. Storing `input_schema` on each catalog item is recommended; the
conversion is a compatibility fallback.

## Execution

### Option A: an MCP gateway as a KTO MCP target (default)

Any MCP gateway that routes `{target}___{tool}` names and authorizes each call
with a request interceptor or policy works (for example Amazon Bedrock
AgentCore Gateway or Azure API Management exposing MCP servers). Definitions
use target `mcp-gateway` and remote name `{target}___{tool}`. KTO sends
JSON-RPC `initialize` and `tools/call` with `params.name` set to that name and
the verified context headers (`X-Agent-ID`, `X-Actor-ID`, ...). The definitions
carry `secret_ref: user-token`; the bridge's `/credential` returns the verified
user bearer (without `Bearer `), `tool_bound: true`, only for that `secret_ref`
and that target, and only after checking that every subject of a delegation
chain holds the tool. KTO places the credential in the headers named by the
target's `credential_headers`:

```json
"credentials": {"kind": "http", "endpoint": "http://registry-bridge.platform.svc:8080", "token_file": "/var/run/kto/bridge-token"},
"targets": {
  "mcp-gateway": {
    "kind": "mcp",
    "url": "https://<gateway-host>/mcp",
    "credential_headers": ["X-User-Token"]
  }
}
```

| Gateway inbound auth | `credential_headers` |
| --- | --- |
| Interceptor or policy reads the user token from a header, other inbound auth not bearer-based | `["X-User-Token"]` |
| JWT inbound auth and the interceptor also reads `X-User-Token` | `["Authorization", "X-User-Token"]` (`Authorization` is sent as `Bearer <token>`) |
| IAM (SigV4) inbound auth | `["X-User-Token"]` plus `"aws_sigv4": {"service": "bedrock-agentcore", "region": "<region>"}` on the target, with workload identity on the KTO service account |

KTO accepts JSON or `text/event-stream` answers from the gateway and negotiates
MCP protocol versions `2025-11-25`, `2025-06-18`, and `2025-03-26`. Methods
other than `tools/call` are passthrough for a typical interceptor.

### Option B: direct function invocation

Set `execution.mode: function`. Definitions use the `http` target
`function-tools`; point it at the bridge:

```json
"targets": {"function-tools": {"kind": "http", "url": "http://registry-bridge.platform.svc:8080/execute"}}
```

`POST /execute` receives `{"name": "{target}___{tool}", "arguments": {...}}`
and the verified context headers, rechecks the binding, the access rows, and
the record, then invokes the HTTP-tool or MCP-tool function synchronously,
without retries. The event (request body) is the arguments, and the client
context carries the tool name:

| | AWS Lambda | Azure Functions |
| --- | --- | --- |
| Function | `execution.function.functions.<kind>.name` (+ optional `qualifier`) | `execution.function.functions.<kind>.url` (https) |
| Client context | Lambda `ClientContext.custom` | JSON in the `azure.functions.context_header` header (default `X-Tool-Context`, at most 4 KiB) |
| Authentication | the bridge's IAM role | Entra token for `azure.functions.scope` (`auth: entra`), or a function key file sent as `x-functions-key` (`auth: function_key`) |
| Failure | `FunctionError` | non-2xx answer |

`execution.function.payload` and `execution.function.client_context` are
templates with placeholders `{tool_id}`, `{tool_name}`, `{mcp_id}`,
`{mcp_tool_name}`, `{gateway_tool_name}`, `{arguments}`, `{sub}`,
`{tenant_id}`, `{agent_id}`, `{session_id}`, `{invocation_id}`; the default
client context is `{"tool_name": "{gateway_tool_name}"}`. A string that is
exactly one placeholder keeps the value's JSON type; `{{`/`}}` escape braces.

`execution.function.response` unwraps the answer: `result_path` (dot path, for
example `body`), `parse_json_string`, optional `status_path` (non-2xx fails)
and `error_path`. A function failure fails the call (`function_error: fail`,
default) or returns only `{"error": {"type": <errorType>}}` (`result`); error
messages and stack traces never reach the model.

KTO does not send the user bearer to tool targets. Protect `/execute` with
`execution.function.auth.mode: ticket` (recommended): definitions carry
`secret_ref: execution-ticket`, `/credential` mints an HMAC ticket bound to
tenant, user, agent, chat, tool version, target, invocation and finalized
arguments. Set KTO `credentials.kind` to `http_invocation` for this mode.
The bridge verifies injected arguments before issuance and atomically consumes
each invocation before calling the function. Tickets expire after 1–60 seconds.
The bridge must also allow bound writes in `kto.write_policy` to issue write tickets.

Set `execution.function.auth.replay_store` to a dedicated store shared by all
bridge replicas. For AWS, use a DynamoDB table with string partition key
`id`, TTL on `expires_at` and `dynamodb:PutItem` on that table.
For Azure, use a Cosmos DB container partitioned by `/id` with TTL enabled
and permission to create items in that container. Use one write region for
the replay store. A store failure denies dispatch. The `network` mode relies
on a NetworkPolicy that admits only KTO pods.

The functions have a 30-second timeout (`execution.function.timeout_seconds`):
keep KTO `timeout_seconds` at that value or less.

### Per-user credentials

KTO resolves a credential per subject and tool through `/credential`. When the
gateway or its targets resolve the credentials a user saved (for example by
user and tool from a secret store), the bridge returns no tool credential
except the user token for the gateway target; it never reads or returns saved
secrets.

### GetVault aliases

For tools that need an operator-held secret (an API key KTO injects as a
header through [GetVault](../../docs/features/get-vault.md)), the bridge can
grant alias names per user on `/definition`. `secret_aliases` maps a KTO tool
ID to alias rules:

```json
"secret_aliases": {
  "<billing tool id>": {
    "billing-api-key": {"groups": ["billing-support"], "agents": ["support-assistant"]},
    "billing-admin-key": {"subs": ["00u1admin0000example"]}
  }
}
```

An alias is granted when the verified user's `sub` is in `subs` or the user
holds one of `groups` (from `runtime_proof.group_claims`), and, when `agents`
is set, only for those agents. The definition then carries the granted names,
sorted, as `"secret_aliases": [...]`; when none is granted the field is left
out. The bridge returns names only: the secret source, header and approved
targets stay in the KTO `secrets` configuration, and both must allow a use. A
tool must still be bound and allowed by the access table before any alias is
considered. Without the setting no definition carries the field.

## Configuration

`BRIDGE_CONFIG` points to the JSON file; missing keys take the defaults shown
in `config.aws.example.json` and `config.azure.example.json`.

| Key | Meaning |
| --- | --- |
| `backend` | `aws` (default) or `azure`. |
| `tenant_id` | The single KTO tenant this deployment serves. |
| `runtime_proof` | How to verify the user bearer: `oidc` (`issuer`, `audience`, `jwks_url` or `jwks_file`, `tenant_id`, `actor_claim`, `group_claims`, `custom_id_claim`) or `static` (tests only). |
| `aws` | `region`; `endpoint_url` and `lambda_endpoint_url` for local emulators only. |
| `azure.cosmos` | `endpoint` (https), `database`, `containers` (`partition_key` per container: default `/id`, the access container must use `/<access.partition_attribute>`), `consistency_level`, `timeout_seconds`, `page_size`. |
| `azure.functions` | `auth` (`entra` with `scope`, or `function_key` with `key_file`), `context_header`. |
| `tables.tools` | Table (or container) name and key of the catalog. |
| `tables.agents` | Table, key, `tool_ids_path`, optional `additional_tool_ids_paths` (at most 8), `mcp_bindings_path` (dot paths for nested attributes), optional `active_path`. |
| `tables.user_mcp` | User-owned MCP servers: table (`null` disables), key, `owner`, `visibility`, `private_value`, `operations`, `access_rule_for_private`. |
| `tool_fields` | Attribute names of catalog items, optional `effect` attribute, `version_exclude`. |
| `mcp_binding_fields` | Field names inside a MCP binding and the ready value. |
| `operation_fields` | Field names inside a user-owned server operation. |
| `naming` | `{target}___{tool}` templates for catalog and MCP tools, `mcp_targets` map. |
| `discovery` | MCP schema discovery: `base_url` (https), `path` (with `{mcp_id}`), `auth` (`user` forwards the verified bearer, `service` uses `service_token_file`), `fields`, `cache_seconds`, `require_version_match`, `timeout_seconds`. |
| `access` | Access table, key attributes, `resource_prefix`, `subject_templates`, `agent_template`, `public_keys`, `mode`, caches. |
| `attributes` | `url` (https; `allow_http` for tests), `fields` (name → dot path, at most 16; names usable in `access.subject_templates` and `injected_arguments`), `timeout_seconds` (1–10), `cache_seconds` (0–600). Disabled when `url` is `null`. |
| `injected_arguments` | KTO tool ID → `{argument: attribute}`, for example `{"<rag tool id>": {"allowed_kb_ids": "kb_ids"}}`. The definition carries the user's values as `injected_arguments`, which KTO writes into the validated arguments, and the argument is removed from the schema the model sees. Without the user's attributes the tool is not served (503 `attributes_unavailable`), so it never runs unrestricted. |
| `secret_aliases` | KTO tool ID (at most 64) → `{alias: {"subs": [...], "groups": [...], "agents": [...]}}`, at most 16 aliases per tool named `[a-z][a-z0-9_.-]{0,62}`, each list at most 64 IDs, `subs` or `groups` not empty, no other keys. The [GetVault aliases](#getvault-aliases) this user and agent may use with the tool; an invalid setting stops the bridge at startup. Default `{}`: no definition carries the field. |
| `effects` | `default` and `write_tools` (KTO IDs or gateway names). |
| `kto.write_policy` | `/authorize` answer for write tools: `deny` (default) or `allow_bound`. |
| `execution` | `mode` (`gateway` or `function`) and the settings above. |
| `cache.tool_seconds` | Lifetime of cached catalog items for `/bindings` and `/metadata`; `/definition` always reads strongly consistent on DynamoDB; Cosmos DB uses the account or client consistency level. |

| Variable | Default | Meaning |
| --- | --- | --- |
| `BRIDGE_CONFIG` | required | Configuration file. |
| `BRIDGE_TOKEN_FILE` | required | Service token KTO sends; re-read when the file changes. |
| `BRIDGE_LISTEN` | `0.0.0.0:8080` | Listen address. |
| `BRIDGE_MAX_INFLIGHT` | `64` | Concurrent requests (1–256); extra connections get 503. |
| `BRIDGE_RATE_PER_SECOND` | `50` | Requests per second per client address (1–1000), including `/execute`. Excess gets 429 `rate_limited` with `Retry-After`; `/healthz` is exempt. At most 1024 clients are tracked; idle ones are dropped first. |
| `BRIDGE_RATE_BURST` | `100` | Burst per client address (1–2000). |

KTO configuration (one service for both ports):

```json
"registry":    {"kind": "http", "endpoint": "http://registry-bridge.platform.svc:8080", "token_file": "/var/run/kto/bridge-token"},
"credentials": {"kind": "http", "endpoint": "http://registry-bridge.platform.svc:8080", "token_file": "/var/run/kto/bridge-token"}
```

Add `"auth": {"kind": "http", ...}` to let the bridge turn the bearer into the
verified subject (`/identity` checks the token and that the agent exists), and
`"policy": {"kind": "http", ...}` when write tools are bound.

## Least privilege

### AWS

Attach to the bridge's role (IRSA or EKS Pod Identity). Lambda permissions are
needed only for option B.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadRegistry",
      "Effect": "Allow",
      "Action": ["dynamodb:GetItem", "dynamodb:Query"],
      "Resource": [
        "arn:aws:dynamodb:<region>:<account>:table/tools",
        "arn:aws:dynamodb:<region>:<account>:table/agents",
        "arn:aws:dynamodb:<region>:<account>:table/user-mcp",
        "arn:aws:dynamodb:<region>:<account>:table/tool-access"
      ]
    },
    {
      "Sid": "InvokeToolFunctions",
      "Effect": "Allow",
      "Action": "lambda:InvokeFunction",
      "Resource": [
        "arn:aws:lambda:<region>:<account>:function:http-tools",
        "arn:aws:lambda:<region>:<account>:function:mcp-tools"
      ]
    }
  ]
}
```

The bridge reads base tables only (no index permissions). Add the tables' KMS
key with `kms:Decrypt` when they use a customer-managed key. KTO has no AWS
role.

### Azure

Give the bridge's workload identity a Cosmos DB data-plane role with read
access only (the built-in "Cosmos DB Built-in Data Reader" or a custom role
with `Microsoft.DocumentDB/databaseAccounts/readMetadata` and
`.../sqlDatabases/containers/items/read` plus `executeQuery`), scoped to the
registry database. For option B, configure the function app to accept Entra
tokens for `azure.functions.scope` from that identity only, or mount a function
key as a file. Disable key-based (master key) access on the Cosmos DB account
if nothing else needs it.

## Items to confirm per platform

- **Gateway inbound auth**: JWT or IAM SigV4 (both option A; SigV4 needs
  `aws_sigv4` on the KTO target), and the header the interceptor reads the user
  token from.
- **Function event**: whether the functions expect the arguments as the event
  and the tool name in the client context, or another payload; adjust
  `execution.function.payload` and `client_context`.
- **Cosmos DB partition keys** of each container (Azure).
- **Access keys**: principal key formats, `RES#` prefix, and the
  `{target}___{tool}` target name used for catalog tools (`naming.http`) and
  MCP servers (`naming.mcp_targets`).
- **Group claim** names in the user token, and whether a custom principal
  exists.
- **Discovery endpoint** path, response fields, and whether it accepts the
  user bearer or needs a service token.
- **Schemas**: storing `input_schema` on catalog items avoids the signature
  fallback.

## Run

```bash
pip install -r requirements-aws.txt   # or requirements-azure.txt
export BRIDGE_CONFIG=$PWD/config.aws.example.json BRIDGE_TOKEN_FILE=/path/to/token
python3 -I bridge.py
```

Container:

```bash
docker build -t kto-registry-bridge:aws examples/registry-bridge
docker build --build-arg BACKEND=azure -t kto-registry-bridge:azure examples/registry-bridge
```

Pin the base image by digest before deploying. The image runs as uid 65532,
writes nothing, and works with `readOnlyRootFilesystem: true`.

## Tests

```bash
cd examples/registry-bridge
python3 -m unittest discover -s tests -p 'test_unit*.py'
python3 -m unittest discover -s tests -p 'test_e2e.py'   # needs docker and Go (or KTO_BINARY)
```

The unit tests alone cover every line and branch of `bridge.py` and both
backends, without the Azure SDKs; CI enforces it (`pip install coverage==7.17.5`):

```bash
python3 -m coverage run --branch --include='bridge.py,backends/*.py' -m unittest discover -s tests -p 'test_unit*.py'
python3 -m coverage report -m --fail-under=100
```

The end-to-end test is skipped when docker (or its daemon), Go with no
`KTO_BINARY`, or boto3 is missing.

The end-to-end test starts `amazon/dynamodb-local:3.3.2` in memory, creates
the four tables, runs a fake discovery endpoint, a fake MCP gateway that
requires `X-User-Token`, `X-Agent-ID`, and `{target}___{tool}` names (answering
`initialize` with `2025-06-18` and `tools/call` as `text/event-stream`), and a
fake function invoker, then drives the real KTO binary in `tool-api` mode. It
checks the catalog filtering (inactive, quarantined, non-ready, access denied,
private, published), the converted and stored schemas, execution of every tool
kind through both options, denial of a private tool to another user, and
`version_conflict` after a record change.

## Security

- Private network only: a ClusterIP Service and a NetworkPolicy that admits
  only KTO pods. Use TLS or a mesh with mTLS when traffic leaves the node.
- Every user request is checked against the verified bearer (`oidc` mode); a
  service token alone never authorizes a user action. When the identity
  provider can put the chat in the access token, set
  `runtime_proof.chat_session_claim`: the bridge then requires that claim and
  compares it with the requested chat. Without it, the requested chat is used,
  scoped to the verified actor. Static test identities may pin a chat with
  `chat_session_id`.
- Logs contain method, path, status, duration, and quarantine reasons; never
  tokens, arguments, or results.
- Bounded: 256 KiB request bodies (320 KiB for `/execute`), 10-second socket
  deadline for reading request headers and body, capped concurrency, bounded caches, discovery responses up to 1 MiB,
  results up to 16 MiB, no retries of function invocations.
