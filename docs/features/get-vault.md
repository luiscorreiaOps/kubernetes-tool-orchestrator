# GetVault: secret use without secret disclosure

<sub>🛠️ Model tool · <code>tool_orchestrator_get_vault</code> · native, on when <code>secrets</code> is configured</sub>

Some tools need a secret the user's own credential does not carry: an API key
for a partner service, a token for a reporting backend, a key that lives in a
vault. Handing that value to the model, or letting the model name where to read
it, would put it in prompts, transcripts, logs, and tool arguments.

`tool_orchestrator_get_vault` lets an agent **use** a secret with one approved
tool without ever **seeing** it:

- The agent asks for an operator-defined **alias** for one tool it is bound to.
- KTO answers with an opaque, short-lived, **single-use handle** (or a uniform
  `unavailable` state), never the value.
- The agent passes the handle beside the arguments when it calls that tool.
- At dispatch KTO redeems the handle, rechecks authorization, reads the value
  from AWS Secrets Manager, AWS Systems Manager Parameter Store, or HashiCorp
  Vault KV v2, and adds it **only to one request header** of that tool's target.
- The value is masked in the tool's result, never cached, and never written to
  an audit event, metric, span, or error.

GetVault is optional. Without a `secrets` block nothing changes: no meta-tool,
no route, no `secret_handles` field in the execute schema, no metrics. It is
available in `tool-api` mode only.

To pause GetVault for maintenance without a restart, use a [tool flag](tool-flags.md#pause-a-native-tool-for-maintenance) named like the tool.

## How it works

```mermaid
sequenceDiagram
  autonumber
  participant M as Agent (model)
  participant K as KTO
  participant R as Registry / bridge
  participant V as Secret backend
  participant T as Tool target (http / mcp)
  M->>K: tool_orchestrator_get_vault {alias, tool_id}
  K->>R: bindings + definition for the verified subject
  R-->>K: tool bound, secret_aliases: [alias]
  K->>K: operator catalog: alias allows tool + target, rate limits, audit reserved
  K-->>M: {state: granted, handle: kvh_..., expires_at}
  M->>K: tool_orchestrator_execute_tool {tool_id, version, arguments, secret_handles: [kvh_...]}
  K->>K: binding, schema, policy, dispatch guard (handles are not arguments)
  K->>K: open handle, burn it, compare binding
  K->>R: current definition still grants alias
  K->>V: GetSecretValue / GetParameter / KV v2 read (just in time)
  V-->>K: value
  K->>T: request with the value in the configured header only
  T-->>K: result
  K->>K: mask the value in the result, zero the buffer
  K-->>M: protected result
```

Two independent gates must both allow a use; either one alone grants nothing:

| Gate | Owned by | Says |
| --- | --- | --- |
| Operator catalog (`secrets.aliases`) | Platform operator, service configuration | Where the value lives, how it is injected, which tools and which targets may receive it. |
| Registry grant (`secret_aliases` on the definition) | Your registry or bridge, per verified subject | Which aliases **this** subject may use with **this** tool. |

The agent can never supply a URL, ARN, parameter name, Vault path, header, or
format. It only names an alias and a tool.

## Configuration

```json
"secrets": {
  "handle_key_file": "/var/run/kto-secrets/handle.key",
  "require_audit": true,
  "actor_grants_per_minute": 30,
  "alias_grants_per_minute": 120,
  "consumed_handles": 65536,
  "backends": {
    "aws-prod": {"kind": "aws_secrets_manager", "region": "us-east-1"},
    "ssm-prod": {"kind": "aws_ssm_parameter_store", "region": "us-east-1",
                 "endpoint": "https://vpce-0abc.ssm.us-east-1.vpce.amazonaws.com", "concurrency": 2},
    "vault": {"kind": "vault_kv2", "address": "https://vault.vault.svc:8200", "namespace": "team-billing",
              "kubernetes_auth": {"role": "kto", "token_file": "/var/run/secrets/vault/token"},
              "timeout_seconds": 5}
  },
  "aliases": {
    "billing-api-key": {
      "backend": "aws-prod",
      "secret_id": "arn:aws:secretsmanager:us-east-1:123456789012:secret:billing-api-AbCdEf",
      "version_stage": "AWSCURRENT",
      "inject": {"header": "X-Api-Key", "format": "raw"},
      "targets": ["billing-api"],
      "tools": ["billing.lookup_invoice", "billing.list_invoices"],
      "ttl_seconds": 60
    }
  }
}
```

### Top-level fields

| Field | Default | Description |
| --- | --- | --- |
| `handle_key_file` | required | Absolute path of the handle sealing key: 32 random bytes encoded as base64 or hex (for example `openssl rand -base64 32`). It must be a regular file, not group-writable and not readable by others (for example mode `0400` or `0440`), at most 256 bytes. Read once at startup. |
| `require_audit` | `true` | Refuse grants and redemptions whose audit events cannot be reserved in the audit queue, and refuse to start without an audit queue that reserves capacity. See [Audit events](#audit-events). |
| `actor_grants_per_minute` | 30 | Grants per tenant + actor per replica (0–600; 0 selects the default). Bursts of a quarter of the rate (at least 1). |
| `alias_grants_per_minute` | 120 | Grants per tenant + alias per replica, counted for unknown aliases too (0–600; 0 selects the default). |
| `consumed_handles` | 65536 | Redeemed handle IDs remembered until their expiry, at most 1,048,576. When the set is full of unexpired IDs, redemptions fail closed. |
| `backends` | required | 1–16 backends, named `[a-z][a-z0-9_.-]{0,62}`. |
| `aliases` | required | 1–64 aliases, named `[a-z][a-z0-9_.-]{0,62}`. |

Unknown fields, a trailing JSON document, or any invalid value stop startup
with an error that names the field.

### Backend fields

| Field | Applies to | Description |
| --- | --- | --- |
| `kind` | all | `aws_secrets_manager`, `aws_ssm_parameter_store`, or `vault_kv2`. |
| `region` | AWS | AWS region; also the SigV4 scope. |
| `endpoint` | AWS | Optional `https` endpoint without path or query, for example a VPC endpoint. Default `https://secretsmanager.<region>.amazonaws.com/` or `https://ssm.<region>.amazonaws.com/`. |
| `address` | Vault | `https` address of the Vault server, without path or query. |
| `namespace` | Vault | Optional Vault Enterprise namespace, sent as `X-Vault-Namespace`. |
| `kubernetes_auth.role` | Vault | Vault Kubernetes auth role. |
| `kubernetes_auth.token_file` | Vault | Absolute path of a projected service-account token (read on every login, at most 16 KiB). |
| `kubernetes_auth.mount` | Vault | Auth mount, default `kubernetes`. |
| `concurrency` | all | Simultaneous requests to this backend, 1–16 (default 4). A resolution waits for a slot until the call deadline. |
| `timeout_seconds` | all | Deadline of one resolution, 1–30 (default 5), within the call deadline. |
| `outbound` | all | Optional [outbound policy](../deployment/corporate-proxy.md) for this backend; by default the service `outbound` applies. |

Fields of another kind are rejected (for example `address` on an AWS backend).
There is no static token, access key, or root token option.

### Alias fields

| Field | Applies to | Description |
| --- | --- | --- |
| `backend` | all | Name of one backend. An alias never falls back to another backend. |
| `secret_id` | Secrets Manager | Full secret ARN in the backend region. |
| `version_stage` / `version_id` | Secrets Manager | Optional, at most one of them. |
| `json_key` | Secrets Manager | Optional top-level key of a JSON `SecretString`; its value must be a string. |
| `parameter` | Parameter Store | Parameter name (`/team/app/key`) or ARN in the backend region. |
| `parameter_version` / `parameter_label` | Parameter Store | Optional, at most one; sent as `name:version` or `name:label`. |
| `parameter_type` | Parameter Store | Expected type, `SecureString` (default) or `String`. Any other type returned is refused. |
| `mount`, `path`, `field` | Vault | KV v2 mount, secret path, and field. Segments cannot be `.` or `..`. |
| `version` | Vault | KV v2 version; 0 (default) reads the latest. |
| `inject.header` | all | Request header that carries the value. |
| `inject.format` | all | `raw` (default) or `bearer` (`Bearer <value>`). |
| `targets` | all | 1–16 target aliases that may receive the value. List only destinations you trust to receive it. |
| `tools` | all | 1–64 tool IDs whose calls may carry a handle for this alias. |
| `ttl_seconds` | all | Handle lifetime, 10–300 (default 60). |

**Targets.** Every alias target must be an `http` or `mcp` target in `targets`
without a `session_pool`. A `toolorchestrator`, CLI, workspace, or Internet
target fails startup, and so does an unknown target.

**Header rules.** The header name must match `[A-Za-z][A-Za-z0-9-]{0,63}` and is
refused when it is a framing, hop-by-hop, or context header (`Host`,
`Content-Length`, `Content-Type`, `Transfer-Encoding`, `Connection`,
`Keep-Alive`, `Proxy-*`, `TE`, `Trailer`, `Upgrade`, `Cookie`, `Set-Cookie`,
`Accept`, `Expect`, `Forwarded`, `X-Forwarded-For`, `X-Forwarded-Host`,
`X-Forwarded-Proto`, `Content-Encoding`, `Traceparent`, `Tracestate`,
`Baggage`, `Mcp-Session-Id`, `Mcp-Protocol-Version`, the context headers
`X-Tenant-ID`, `X-Actor-ID`, `X-Agent-ID`, `X-Session-ID`,
`X-Product-Agent-ID`, `X-Chat-Session-ID`, `X-Tool-Invocation-ID`,
`X-Tool-Trace-ID`, `X-Tool-Batch-ID`, and any `X-KTO-*`). On an `aws_sigv4` target, `Authorization`
and `X-Amz-*` are refused; on an `azure_entra` target, the Entra token header
is refused. If the tool's own resolved credential already uses the header at
dispatch, the call is refused instead of overwriting it.

**Values.** A resolved value must be 1–8192 bytes of printable ASCII (`0x20`–`0x7E`)
without leading or trailing spaces. Anything else is refused (`value_invalid`).

## Backends

All three adapters share one hardened client per backend: HTTPS only, TLS
verified against the system roots plus the outbound `ca_file`, redirects never
followed (a 3xx is a refusal), at most 64 KiB of an answer read, a concurrency
limit, a deadline, and no retries beyond the single Vault re-login below. A
backend answer or error text is never returned, logged, or wrapped; only a
fixed reason code is kept.

### AWS Secrets Manager

KTO calls `GetSecretValue` (JSON 1.1, `X-Amz-Target: secretsmanager.GetSecretValue`)
signed with SigV4, using the pod's workload identity: EKS Pod Identity
(`AWS_CONTAINER_CREDENTIALS_FULL_URI` with `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`)
or IRSA (`AWS_ROLE_ARN` with `AWS_WEB_IDENTITY_TOKEN_FILE`). Static access keys
are never read; startup fails without workload identity. Only `SecretString` is
used; a secret that has only `SecretBinary` is refused (`value_type_mismatch`).

```json
"backends": {"aws-prod": {"kind": "aws_secrets_manager", "region": "us-east-1"}},
"aliases": {
  "partner-key": {
    "backend": "aws-prod",
    "secret_id": "arn:aws:secretsmanager:us-east-1:123456789012:secret:partner/api-Q1w2E3",
    "json_key": "api_key",
    "inject": {"header": "X-Partner-Key"},
    "targets": ["partner-api"], "tools": ["partner.search"]
  }
}
```

Least-privilege policy for the service's role: read only, on exact ARNs.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "secretsmanager:GetSecretValue",
      "Resource": "arn:aws:secretsmanager:us-east-1:123456789012:secret:partner/api-Q1w2E3"
    },
    {
      "Effect": "Allow",
      "Action": "kms:Decrypt",
      "Resource": "arn:aws:kms:us-east-1:123456789012:key/1111aaaa-22bb-33cc-44dd-555555eeeeee",
      "Condition": {"StringEquals": {"kms:ViaService": "secretsmanager.us-east-1.amazonaws.com"}}
    }
  ]
}
```

The `kms:Decrypt` statement is needed only when the secret uses a
customer-managed key. Do not grant `secretsmanager:ListSecrets`,
`DescribeSecret`, `PutSecretValue`, or wildcards; KTO never calls them.

### AWS Systems Manager Parameter Store

KTO calls `GetParameter` with `WithDecryption: true`
(`X-Amz-Target: AmazonSSM.GetParameter`), signed like Secrets Manager. The
returned `Type` must equal `parameter_type` (default `SecureString`).

```json
"backends": {"ssm-prod": {"kind": "aws_ssm_parameter_store", "region": "us-east-1"}},
"aliases": {
  "reports-token": {
    "backend": "ssm-prod",
    "parameter": "/reports/api-token",
    "parameter_label": "prod",
    "inject": {"header": "Authorization", "format": "bearer"},
    "targets": ["reports-mcp"], "tools": ["reports.run"],
    "ttl_seconds": 30
  }
}
```

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "ssm:GetParameter",
      "Resource": "arn:aws:ssm:us-east-1:123456789012:parameter/reports/api-token"
    },
    {
      "Effect": "Allow",
      "Action": "kms:Decrypt",
      "Resource": "arn:aws:kms:us-east-1:123456789012:key/1111aaaa-22bb-33cc-44dd-555555eeeeee",
      "Condition": {"StringEquals": {"kms:ViaService": "ssm.us-east-1.amazonaws.com"}}
    }
  ]
}
```

For the default `alias/aws/ssm` key no `kms:Decrypt` statement is needed. Do not
grant `ssm:GetParameters`, `GetParametersByPath`, or `DescribeParameters`.

### HashiCorp Vault KV v2

KTO logs in with the Kubernetes auth method (`POST /v1/auth/<mount>/login` with
`role` and the projected service-account token) and reads
`GET /v1/<mount>/data/<path>[?version=N]` with `X-Vault-Token`. The client token
is kept only in memory and renewed by logging in again at 90% of its lease; a
login answer without a positive `lease_duration` is refused. When a read is
refused with 403 (for example a token revoked early), KTO logs in once more and
reads once more. The field must be a string.

```json
"backends": {
  "vault": {"kind": "vault_kv2", "address": "https://vault.vault.svc:8200", "namespace": "team-billing",
            "kubernetes_auth": {"role": "kto-billing", "token_file": "/var/run/secrets/vault/token"},
            "outbound": {"ca_file": "/etc/kto/vault-ca.pem"}}
},
"aliases": {
  "ledger-key": {
    "backend": "vault", "mount": "secret", "path": "billing/ledger", "field": "api_key", "version": 0,
    "inject": {"header": "X-Ledger-Key"},
    "targets": ["ledger-api"], "tools": ["ledger.post_entry"]
  }
}
```

Project a token with its own audience for Vault:

```yaml
volumes:
  - name: vault-token
    projected:
      sources:
        - serviceAccountToken: {path: token, audience: vault, expirationSeconds: 600}
```

Vault policy, read only on the exact path:

```hcl
path "secret/data/billing/ledger" {
  capabilities = ["read"]
}
```

```sh
vault write auth/kubernetes/role/kto-billing \
  bound_service_account_names=tool-orchestrator-api \
  bound_service_account_namespaces=tool-orchestrator-system \
  audience=vault token_policies=kto-billing token_ttl=15m token_max_ttl=30m
```

Do not grant `list`, `create`, `update`, `delete`, or `metadata/*` access.

## Registry contract: `secret_aliases`

The tool definition your registry returns for the verified subject may carry:

```json
{
  "tool_id": "billing.lookup_invoice",
  "version": "4",
  "target": "billing-api",
  "remote_name": "lookup_invoice",
  "effect": "read",
  "input_schema": {"type": "object", "properties": {"invoice": {"type": "string"}}, "additionalProperties": false},
  "secret_aliases": ["billing-api-key"]
}
```

| Rule | Detail |
| --- | --- |
| Meaning | The aliases **this subject** may use with **this tool**. Compute it per user, agent, and tenant, like `injected_arguments`. |
| Limits | At most 16 distinct names matching `[a-z][a-z0-9_.-]{0,62}`. A malformed list grants nothing. |
| Discovery | With GetVault enabled, `tool_orchestrator_search_tools` and `POST /v1/search` show the granted names in `secret_aliases`; never a backend, ARN, path, or header. |
| Recheck | KTO reads the definition again when the handle is redeemed: the alias must still be granted for the same version and target. |
| Providers | The `memory` and `http` registry providers carry the field. The Kubernetes catalog (`ToolDefinition`) does not, so tools served from it receive `unavailable`. The [registry bridge example](../../examples/registry-bridge/README.md#getvault-aliases) computes it from its `secret_aliases` setting (per tool: aliases granted by user `sub`, group, and optionally agent); a custom registry returns it from its `/definition` port. |

## API

### Meta-tool and route

When `secrets` is configured the MCP facade lists `tool_orchestrator_get_vault`
and the HTTP API accepts `POST /v1/get-vault`, both with the same input:

| Field | Required | Description |
| --- | --- | --- |
| `alias` | yes | Alias name. |
| `tool_id` | yes | A tool bound to the calling agent. |
| `version` | no | Discovered version; when absent, the current version is used and bound. |
| `purpose` | no | Up to 128 bytes, kept masked in the grant audit event. |

Granted:

```json
{"state": "granted", "handle": "kvh_Vb3N...", "expires_at": "2026-11-30T12:01:00Z",
 "tool_id": "billing.lookup_invoice", "version": "4", "alias": "billing-api-key"}
```

Every refusal after input validation is the same body with status 200:

```json
{"state": "unavailable"}
```

That includes an alias the operator never defined, an alias the registry does
not grant, an alias that does not allow the tool or its target, an unbound tool,
a version mismatch, an unavailable registry, missing audit capacity, and
GetVault being disabled.

| Status / code | When |
| --- | --- |
| 200 `granted` / `unavailable` | As above. |
| 400 `invalid_arguments` | Missing or malformed `alias` / `tool_id`, oversized `version` or `purpose`, unknown fields. |
| 401 `unauthorized` | No verified execution context. |
| 429 `overloaded` with `Retry-After` | A grant rate limit was reached. |

### Consuming a handle

Pass handles in `secret_handles`, beside `arguments`, in any execution path:
`POST /v1/execute`, `tool_orchestrator_execute_tool`, each call of
`POST /v1/execute-batch` and `/v1/execute-batch/events`, and root-level calls of
`POST /v1/tasks/execute`.

```json
{"tool_id": "billing.lookup_invoice", "version": "4",
 "arguments": {"invoice": "INV-2041"},
 "secret_handles": ["kvh_Vb3N..."]}
```

| Rule | Detail |
| --- | --- |
| Count | At most 4 distinct handles per call, each at most 512 bytes. Two handles for the same header are refused. |
| Separation | Handles never enter schema validation, policy or dispatch-guard arguments, cache keys, audit events, or the downstream body. |
| In arguments | With GetVault enabled, a call whose arguments contain a handle (`kvh_…`) is refused with 400 `invalid_arguments`; it is never injected. |
| Single use | A handle is consumed before its binding is compared. A handle presented by another tenant, actor, agent, or chat, for another tool, version, or target, is refused **and burned**. |
| Binding | Tenant, actor, product agent, chat session, tool ID, tool version, target, alias, expiry, a random 128-bit ID, and the process instance. |
| Cache | A call with handles is never answered from nor stored in the result cache. |
| Delegation | A delegated sub-agent of a task plan cannot redeem handles. |
| Durable invocations | The durable inbox refuses calls with handles (400), so a handle is never journaled. |
| Masking | The injected value, its JSON-escaped form, and the value without `Bearer ` are masked in inline, large, and streamed results. |

A refused redemption fails the call with 503:

```json
{"code": "unavailable", "message": "secret handle unavailable"}
```

The same body is returned for an unknown, tampered, expired, replayed, or
mismatching handle, a revoked registry grant, a failed backend, and missing
audit capacity. In a batch it is that item's error; over MCP it is the
JSON-RPC error with `data.code` `unavailable`. The tool is not called.

## Worked example

A runtime lets a support agent look up invoices in a partner billing API that
requires an API key.

1. **Operator** stores the key in Secrets Manager, grants the KTO role
   `secretsmanager:GetSecretValue` on that ARN, configures the alias
   `billing-api-key` for tool `billing.lookup_invoice` on target `billing-api`
   (header `X-Api-Key`).
2. **Registry** checks the user's access when it builds the definition: users
   in the billing support group get `"secret_aliases": ["billing-api-key"]`;
   everyone else gets no list. With the registry bridge example this is
   `"secret_aliases": {"billing.lookup_invoice": {"billing-api-key": {"groups": ["billing-support"]}}}`.
3. **Agent** discovers the tool; the search result shows
   `"secret_aliases": ["billing-api-key"]`.
4. **Agent** calls `tool_orchestrator_get_vault`:

   ```json
   {"alias": "billing-api-key", "tool_id": "billing.lookup_invoice", "purpose": "customer asked about INV-2041"}
   ```

   and receives `{"state":"granted","handle":"kvh_…","expires_at":"…","tool_id":"billing.lookup_invoice","version":"4","alias":"billing-api-key"}`.
5. **Agent** calls `tool_orchestrator_execute_tool` with the arguments and
   `"secret_handles": ["kvh_…"]`.
6. **KTO** runs the normal checks, redeems the handle, confirms the registry
   still grants the alias, reads the secret, and sends:

   ```http
   POST /lookup HTTP/1.1
   Host: billing.partner.example
   Content-Type: application/json
   X-Api-Key: <value>
   X-Tenant-ID: acme
   ...

   {"name": "lookup_invoice", "arguments": {"invoice": "INV-2041"}}
   ```

7. If the billing API echoes the key in its answer, the agent sees
   `[REDACTED]` in its place. A second call needs a new handle.

## Audit events

Each step emits an event to the audit queue (JSON lines on standard output):

| `component` | `outcome` | When |
| --- | --- | --- |
| `secret-grant` | `granted` / `unavailable` | Every `get_vault` request that passes input validation and rate limits (when audit is required and no capacity can be reserved, the request is refused without an event). |
| `secret-consume` | `consumed` / `rejected` | Every handle presented at dispatch. On the owner replica of a forwarded handle, `consumed_for_peer` / `rejected`. |
| `secret-resolve` | `resolved` / `failed` | Every backend resolution after a successful consume; `duration_ms` is the backend latency. |

Fields: `timestamp`, `invocation_id`, masked `tenant_id`, `actor_id`,
`agent_id`, `session_id`, `tool_id`, `version`, `target`, `secret_alias`,
`secret_handle_id` (a 16-hex-digit fingerprint of the handle's random ID, which
is neither the handle nor usable as one), `purpose` (grant only, masked),
`error_reason`, and trace IDs. The execution's own `tool-execution` event
follows. No event contains a value, a hash of a value, or a handle.

With `require_audit` (default) or the service-wide `audit_required`, KTO
reserves audit queue capacity before each grant, before each consume, and
before each resolve; when none is available it answers `unavailable` and does
not continue. The service refuses to start with `require_audit` unless its
observer can reserve capacity (the service's bounded audit queue always can).
A reservation guarantees the event is queued, not that a log pipeline retained
it; durable retention is the pipeline's job. These events are not exported as
OTLP spans.

`error_reason` is one of:

| Reason | Meaning |
| --- | --- |
| `tool_unavailable` | Tool unbound, version mismatch, flag-denied, or registry unavailable at grant. |
| `alias_not_granted` | The registry definition does not (or no longer) grant the alias. |
| `alias_unknown`, `tool_not_allowed`, `target_not_allowed` | Operator catalog refusal. |
| `handle_invalid`, `handle_expired`, `handle_replayed`, `instance_mismatch`, `binding_mismatch` | Handle refusal. |
| `consumed_capacity` | The redeemed-handle set is full of unexpired IDs. |
| `delegated_context` | A delegated sub-agent presented a handle. |
| `audit_unavailable` | No audit capacity for the next step. |
| `owner_unavailable` | The replica that granted the handle did not answer a forwarded redemption. |
| `backend_unreachable`, `backend_timeout`, `backend_overloaded`, `backend_auth_failed`, `backend_rejected` | Backend failure (connection or TLS, deadline, concurrency, workload identity or Vault login, non-200 answer including redirects). |
| `response_too_large`, `response_invalid`, `value_type_mismatch`, `value_invalid` | Answer or value refusal. |

## Metrics

| Metric | Description |
| --- | --- |
| `tool_orchestrator_secret_grants_total{outcome}` | `granted`, `unavailable`, `rate_limited`. |
| `tool_orchestrator_secret_redemptions_total{outcome}` | `resolved`, `rejected` (handle, registry grant, delegation, or consume-audit refusal), `unresolved` (backend or audit failure after consume). |
| `tool_orchestrator_secret_resolutions_total{backend_kind,outcome}` | `resolved` or an `error_reason` per backend kind. |

No label carries an alias, identity, ARN, path, or value.

## Multiple replicas

Without peers, a handle is sealed with the replica's process instance ID and
only that replica can redeem it; another replica, or the same one after a
restart, answers `unavailable` (`instance_mismatch`).

With [large results peers](large-results.md) (`peer_service` and `peer_tls`),
no session affinity is needed. A handle names the replica that granted it,
bound to the sealed payload so it cannot be changed. When an execution
reaches another replica, that replica:

1. confirms the named owner is a current address of the headless peer Service
   (an unknown address is never contacted: `instance_mismatch`);
2. forwards the redemption once over mTLS on the peer port, with the caller's
   own credential and context headers;
3. receives only the alias and audit fingerprint, never the value, and then
   rechecks the registry grant and resolves the value from the backend itself.

The owner authenticates the caller again, accepts only handles that name it,
audits `secret-consume` (`consumed_for_peer`) before answering, and keeps the
single-use set, so a handle is still redeemed at most once across all
replicas. The redemption route exists only on the peer listener. A restarted
owner, or one that does not answer (`owner_unavailable`), makes the runtime
request a new handle. Rate limits apply per replica.

The handle key file can be shared by all replicas or differ per replica; it is
read at startup. Rotating it means restarting, which invalidates every
outstanding handle.

## Live validation

`pkg/native-tools/secrets/live_test.go` (build tag `live`, never run in CI) drives a real
grant, redemption and tool call through the HTTP API against real AWS Secrets
Manager, Parameter Store and Vault. A local tool target checks it received the
value; the test fails if the model answer or any audit event contains it. It
reads `KTO_LIVE_*` variables (region, ARN, parameter names, Vault address,
role and path, a service-account token, short-lived STS credentials and the
expected value) and is skipped without them:

```bash
go test -tags live -run TestLive -v ./pkg/native-tools/secrets
```

## Operations and troubleshooting

| Symptom | Check |
| --- | --- |
| Startup fails naming `secrets` | The field in the message: unknown field, alias target not `http`/`mcp`, `session_pool` target, reserved header, ARN region, key file mode or size. |
| Startup fails with `requires workload identity` | EKS Pod Identity association or IRSA annotation on the service account. |
| `get_vault` always `unavailable` | The `secret-grant` event's `error_reason`: `alias_not_granted` (registry), `alias_unknown` / `tool_not_allowed` / `target_not_allowed` (operator catalog), `tool_unavailable` (binding or version). |
| Execution fails with `secret handle unavailable` | The `secret-consume` / `secret-resolve` events: `instance_mismatch` (another replica without peers, or a restarted one), `owner_unavailable`, `handle_expired` (TTL), `handle_replayed`, `binding_mismatch`, or a backend reason. |
| `backend_auth_failed` | AWS: workload identity credentials. Vault: role binding, audience, token file. |
| `backend_rejected` | IAM or Vault policy on the exact resource, a missing secret or version, or a redirect. |
| `value_invalid` | The stored value has control characters, surrounding spaces, non-ASCII bytes, or exceeds 8 KiB. |

## Security requirements mapping (S01–S10)

| ID | How GetVault meets it |
| --- | --- |
| S01 | Discovery shows alias names only; use needs both the registry grant for the subject and the operator alias; every refusal is the same `{"state":"unavailable"}` or `secret handle unavailable`; no listing of backends or aliases exists. |
| S02 | Aliases, sources, headers, formats, targets, and tools exist only in the service configuration, validated strictly at startup; the agent names only an alias and a bound tool. |
| S03 | AWS uses EKS Pod Identity or IRSA (no static keys); Vault uses Kubernetes auth with a projected token (no static or root token option); least-privilege examples above. |
| S04 | The value is never in an answer, error, audit event, metric, span, cache, large result, workspace, or handoff; results are masked as defense in depth. |
| S05 | Injection only into one configured header of `http` or `mcp` targets listed for the alias; CLI, workspace, Internet, and `toolorchestrator` targets are refused at startup and at dispatch. |
| S06 | Handles are sealed (AES-256-GCM), bound to subject, tool, version, target, and alias, single use, 10–300 s; authorization is rechecked at redemption; values are not cached; restart invalidates handles. |
| S07 | HTTPS with verified TLS through the outbound policy, no redirects, 64 KiB answers, per-backend deadline and concurrency, per-actor and per-alias grant limits, no fallback between backends. |
| S08 | Grant, consume, and resolve events with identity, alias, tool, target, purpose, decision, and correlation, without value or handle; reserved before each step when audit is required. |
| S09 | Values are fetched per call and their buffers zeroed after dispatch (best effort under Go's runtime and the HTTP stack); no leases or dynamic credentials are issued. |
| S10 | Read and use only: no write, rotate, delete, list, or enumerate operation exists. |

## Scope

- Supported sources: AWS Secrets Manager (`SecretString`), AWS Parameter Store,
  and Vault KV v2. Dynamic secrets, leases, Azure Key Vault, GCP Secret Manager,
  GitLab, and GitHub are not part of this version.
- KTO's own internal credentials (registry, policy, OTLP, proxy) keep their
  existing file-based mechanisms; GetVault serves agent tool calls only.
- **S11:** before enabling GetVault in production, complete a threat model of
  your deployment and an independent security review of this feature and its
  configuration, and pin and scan the exact image you deploy.
