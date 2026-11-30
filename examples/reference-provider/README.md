# Reference provider

A small, readable implementation of every private HTTP port KTO calls when a
provider uses `kind: http`. Copy it, replace the JSON catalog with your own
database, and keep the HTTP layer.

- `provider.py`: the service (Python 3.12+, standard library only)
- `catalog.example.json`: example data for one tenant
- `test_provider.py`: tests that start the server and call every endpoint
- `Dockerfile`: non-root image for a cluster

The exact contracts are in [contracts](../../docs/reference/contracts.md). KTO
rejects unknown fields in provider responses, so the service returns exactly
the fields listed below.

## Run it

```bash
export PROVIDER_TOKEN_FILE=/path/to/service-token   # same file KTO reads (token_file)
export PROVIDER_CATALOG=$PWD/catalog.example.json
export PROVIDER_LISTEN=127.0.0.1:8090
python3 -I provider.py
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `PROVIDER_TOKEN_FILE` | required | Service token KTO sends as `Authorization: Bearer <token>`. Re-read when the file changes, so a rotated Secret applies without a restart. |
| `PROVIDER_CATALOG` | required | Catalog JSON. Reloaded when the file changes; an invalid new version is ignored and the last good one stays active. |
| `PROVIDER_LISTEN` | `0.0.0.0:8080` | Listen address. |
| `PROVIDER_MAX_INFLIGHT` | `64` | Concurrent requests (1–256); extra connections get 503. |
| `PROVIDER_RATE_PER_SECOND` | `50` | Requests per second per client address (1–1000). Excess gets 429 `rate_limited` with `Retry-After`; `/healthz` is exempt. At most 1024 clients are tracked; idle ones are dropped first. |
| `PROVIDER_RATE_BURST` | `100` | Burst per client address (1–2000). |

Point KTO at it (one service can back every port, or split them):

```json
"auth":        {"kind": "http", "endpoint": "http://kto-provider.platform.svc:8080", "token_file": "/var/run/kto/provider-token"},
"registry":    {"kind": "http", "endpoint": "http://kto-provider.platform.svc:8080", "token_file": "/var/run/kto/provider-token"},
"credentials": {"kind": "http", "endpoint": "http://kto-provider.platform.svc:8080", "token_file": "/var/run/kto/provider-token"},
"policy":      {"kind": "http", "endpoint": "http://kto-provider.platform.svc:8080", "token_file": "/var/run/kto/provider-token"},
"task_policy": {"kind": "http", "endpoint": "http://kto-provider.platform.svc:8080", "token_file": "/var/run/kto/provider-token"}
```

`internet_policy` in an `internet-tools` component uses the same shape. KTO
requires the token file to be a regular file without group-write or other
permissions (for example mode `0600` or `0640`).

Tests (CI requires 100% line and branch coverage of `provider.py`):

```bash
cd examples/reference-provider
python3 -I -m unittest discover -s . -p test_provider.py
# with coverage (pip install coverage==7.17.5)
python3 -m coverage run --branch --include=provider.py -m unittest discover -s . -p test_provider.py
python3 -m coverage report -m --fail-under=100
```

Container:

```bash
docker build -t kto-reference-provider examples/reference-provider
```

Pin the base image by digest before deploying (see the comment in the
`Dockerfile`). The image runs as uid 65532, writes nothing, and works with
`readOnlyRootFilesystem: true`. Mount the catalog and the token read-only.

## Requests and the runtime proof

Every request is `POST`, `Content-Type: application/json`, at most 256 KiB, and
carries two credentials:

- `Authorization: Bearer <service token>`: proves the caller is KTO. Compared
  in constant time; anything else gets 401.
- `X-Runtime-Authorization: Bearer <user token>`: the end user's original
  bearer. KTO sends it whenever the request is made on behalf of a user. The
  provider verifies it and checks that it belongs to the same tenant and actor
  as the subject in the body. A service token alone never authorizes a user
  action.

`runtime_proof` in the catalog selects how the user's bearer is verified:

| `mode` | Use |
| --- | --- |
| `static` | Tests only. `identities` maps a token held in an environment variable (`token_env`) to a tenant and actor, like KTO's `auth.kind: env` fixtures. |
| `oidc` | RS256 access tokens from a compatible OIDC issuer. Fields: `issuer`, `audience`, `jwks_url` (https; `allow_http_jwks: true` permits `http://` for tests or an in-cluster mirror only, default `false`) or `jwks_file`, `tenant_id` (fixed) or `tenant_claim`, `actor_claim` (default `sub`), `leeway_seconds` (default 60). Checks signature, issuer, audience, `exp` and `nbf`. |

By default, the actor is the verified token's `sub`, so catalog entries
use that stable subject ID as `actor_id`.

Any non-200 status is a denial for KTO. Responses use 401 (bad service token or
user proof), 403 (forbidden), 404 (unknown or unbound tool), 409 (the tool
context KTO sent no longer matches the catalog), 400, 405, 411, 413, 415, and
503 (a credential source is empty).

## Endpoints

| Path | What it decides | Response |
| --- | --- | --- |
| `/identity` | `auth.kind: http`. Verifies the user's bearer and that the actor may use `requested_agent_id`. | Subject: `tenant_id`, `actor_id`, `agent_id`, `session_id` |
| `/bindings` | Tools bound to the agent, if the actor may use the agent. Called on every discovery and execution. | `{"revision", "tools": [{"tool_id", "remote_name"}]}` |
| `/metadata` | Slim entries for the requested, bound tool IDs. | `[{"tool_id", "name", "description", "version"}]` |
| `/definition` | Full definition of one bound tool (point lookup). | `tool_id`, `name`, `description`, `version`, `input_schema`, `target`, `remote_name`, `effect`, optional `secret_ref` |
| `/groups` | Optional tool groups for organization; KTO filters them to the current bindings. | `{"groups": [{"id", "tool_ids"}]}` |
| `/credential` | Tool-bound credential. In a task plan (`delegation` has more than one subject), every subject in the chain must hold the tool and be admitted by the credential rule. | `{"credential", "tool_bound": true, "permission_intersection": true}` |
| `/authorize` | Every execution. Read tools are allowed; write tools need a matching `write_approvals` rule. Also called for each ancestor in a task plan. | `{"allowed": true or false}` |
| `/cache-policy` | Whether a read result may be cached as public data (only with `result_cache` enabled). | `{"classification": "public", "authorization_revision", "ttl_ms"}` or 403 |
| `/task-policy` | Whether the root agent may delegate, to which agents, and the ceilings. Values are clamped to KTO's limits. | `{"allowed", "allowed_agents", "max_tasks", "max_depth", "max_calls", "parallelism", "timeout_ms"}` |
| `/internet-policy` | Internet profile for every subject of the delegation chain. | `{"chain": [{"subject", "policy"}], "verified": true}` |
| `/internet-guardrail` | Text check for stages `query`, `search_result`, `page`, `fetch_destination`. Denies text that contains a blocked term. | `{"allowed", "public_data", "external_disclosure_approved"}` |

Guardrail flags: `public_data` is true only for `page` and `search_result`
when every policy in the chain has `public_cache: true`.
`external_disclosure_approved` is true for `query` when every policy allows
`external_queries`, and for `fetch_destination` when every policy has
`fetch_enabled`. KTO refuses a query or fetch without that approval.
`/storage-capability` is not implemented.

`GET /healthz` needs no credentials and returns `{"status": "ok"}`.

## Catalog

Per tenant (`tenants.<tenant_id>`):

| Key | Meaning |
| --- | --- |
| `agents.<agent_id>` | `revision` (change it whenever bindings change), `actors` (user IDs), `allowed_groups`, `bindings` (`tool_id` + `remote_name`). |
| `actor_groups.<actor_id>` | The user's organization, used by `allowed_groups` and rules. |
| `tools.<tool_id>` | Tool definition. `target` is an alias resolved by KTO's `targets`, never a URL. |
| `groups` | Optional tool groups. |
| `credentials` | Rules: `tool_id`, `secret_ref`, optional `agents`, `actors`, `groups`, and `source` (`{"env": "NAME"}` or `{"file": "/path"}`). |
| `write_approvals` | Rules: `tool_id`, `agents`, optional `actors` and `groups`. |
| `public_cache` | `tool_id` to cache lifetime in ms (1 to 30000). |
| `task_policies.<root agent>` | `allowed_agents`, `max_tasks`, `max_depth`, `max_calls`, `parallelism`, `timeout_ms`. |
| `internet` | `default` policy and per-agent overrides in `agents`. Fields are exactly those of `pkg/execution/internet` `Policy`; missing fields use defaults from `provider.py`. |
| `guardrail.blocked_terms` | Terms denied in Internet text for the whole tenant. |

A rule without `actors` and `groups` admits every actor that may use the agent.

### Access by user ID or by organization

An actor may use an agent when the actor ID is in `actors`, or when one of the
actor's groups is in `allowed_groups`. The example grants `sales-assistant` to
`bu:sales` and `researcher` to `idp:kto-users`.

Group names are free text. A useful convention is a prefix per source, such as
`bu:`, `department:`, `squad:`, and `idp:`. When the user's organization comes
from an application profile endpoint (business unit, department, squad, identity
provider groups), sync that profile into your database keyed by the token's
`sub`, or cache it per actor, and return it from
`Catalog.actor_groups`. Do not fetch it with the user's token on every
provider call.

## Mapping to a real database

All data access is in the `Catalog` class. Replace its methods with queries and
keep their meaning. A DynamoDB layout with point lookups only:

| Method | Key (partition / sort) | Notes |
| --- | --- | --- |
| `tenant`, `agent` | `TENANT#<t>` / `AGENT#<a>` | Item holds `revision`, `actors`, `allowed_groups`, `bindings`. |
| `actor_groups` | `TENANT#<t>` / `ACTOR#<sub>` | Synced from the user profile. |
| `bound_definition` | `TENANT#<t>` / `TOOL#<id>` | Look up by stable tool ID, not a name index. Check the binding first. |
| `groups` | `TENANT#<t>` / `GROUP#<id>` | Query on the sort key prefix. |
| `credential_rule` | `TENANT#<t>` / `CRED#<tool>#<secret_ref>` | Store a secret manager reference, never the secret. |
| `write_approved` | `TENANT#<t>` / `APPROVAL#<tool>#<agent>` | |
| `task_policy`, `internet_policy` | `TENANT#<t>` / `TASKPOLICY#<agent>`, `INTERNET#<agent>` | |

Guidelines:

- Bump the agent `revision` in the same write that changes its bindings. KTO
  compares revisions before running a call and rejects stale discoveries.
- Bump a tool's `version` whenever its schema, target, or effect changes.
- Use strongly consistent reads for `/bindings`, `/authorize`, and
  `/credential`, so a revoked binding or approval applies at once.
- Replace `read_secret` with your secret manager. Return a credential scoped
  to the tool and, for delegated calls, to the intersection of the chain.
- Add resource-level checks on `arguments` in `authorize` (record ownership,
  amount limits). Never log arguments.

## Security notes

- Private network only. Expose the service as a ClusterIP Service and allow
  ingress only from KTO pods with a NetworkPolicy. Use TLS or a mesh with mTLS
  when traffic leaves the node; KTO accepts plain `http` endpoints only for an
  independently protected transport.
- Rotate the service token by updating the mounted Secret. KTO and the provider
  both re-read the file, so update both mounts from the same Secret.
- Verify the user's bearer on every user request. Configure KTO with
  `"auth": {"kind": "oidc"}` (see [OIDC identity](../../docs/deployment/oidc.md))
  and keep `oidc` mode here too, so the provider never trusts the subject alone.
  `static` mode is a test fixture.
- Logs contain only method, path, status, and duration. Tokens, credentials,
  arguments, Internet content, and results are never logged or echoed in
  errors.
- Requests are bounded: 256 KiB bodies, a 10-second socket timeout, a cap on
  concurrent requests, and one request per connection. SIGTERM stops accepting
  connections and waits for in-flight requests.
