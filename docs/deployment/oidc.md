# OIDC authentication

With `"kind": "oidc"`, the tool API verifies the caller's access token itself
against the identity provider's published keys (JWKS). No custom `/identity`
service is needed. The verified `Authorization` header is still kept for
downstream identity-bound calls (registry, credentials, policy).

## Generic issuer example

One tenant per deployment, with the verified user ID (`sub`) as the actor:

```json
{
  "auth": {
    "kind": "oidc",
    "issuer": "https://identity.example.test/issuer",
    "audience": "api://kto",
    "jwks_url": "https://identity.example.test/issuer/v1/keys",
    "tenant": "<tenant-id>",
    "algorithms": ["RS256"]
  }
}
```

The `issuer` must equal the token's `iss` exactly, as shown in the authorization
server's discovery document. Configure the token audience explicitly for this API.
KTO does not automatically discover endpoints or use `azp` as an audience.

## Fields

| Field | Default | Meaning |
| --- | --- | --- |
| `issuer` | required | HTTPS issuer, compared exactly with `iss`. |
| `audience` | required | Must equal `aud` or be one of its entries. |
| `jwks_url` | required | HTTPS JWKS endpoint. `allow_http_jwks: true` permits `http://`, for tests or an in-cluster mirror only. |
| `tenant` | - | Static tenant for every caller. Recommended when the token has no tenant claim. |
| `tenant_claim` | - | String claim name or dotted path holding the tenant. Set exactly one of `tenant` and `tenant_claim`. |
| `actor_claim` | `sub` | String claim name or dotted path used as the actor. |
| `chat_session_claim` | - | Optional signed string claim (name or dotted path) that identifies the chat. When set, it must equal `X-Chat-Session-ID` and tokens without it are rejected. |
| `algorithms` | `["RS256"]` | Allowlist from `RS256`, `RS384`, `RS512`, `PS256`, `ES256`, `ES384`. `none` and HMAC algorithms are never accepted. |
| `required_groups` | none | Optional; every listed group must appear in the `groups_claim` array (up to 32 entries). |
| `groups_claim` | `groups` | Claim name or dotted path checked by `required_groups`. |
| `clock_skew_seconds` | 60 | Tolerance for `exp`, `nbf`, and `iat` (0 to 300). |
| `jwks_refresh_seconds` | 300 | Scheduled key refresh interval (60 to 86400). |
| `outbound` | service `outbound` | Optional corporate proxy for the JWKS fetch; see [corporate proxy](corporate-proxy.md). |

## Required request headers

| Header | Subject field |
| --- | --- |
| `Authorization: Bearer <access token>` | tenant and actor |
| `X-Product-Agent-ID` | agent |
| `X-Chat-Session-ID` | session |

Both context headers are required, at most 128 bytes, and free of control
characters. The IdP login session is independent of the chat: the token's
`sid` claim is ignored. By default the chat comes from `X-Chat-Session-ID`,
so a caller holding a valid token can choose among the actor's own chats;
other actors' chats stay out of reach. When the issuer or a trusted token
exchange can put the chat in the access token after checking the actor's
access to it, set `chat_session_claim`: the header must then equal that
signed claim, and tokens without it are rejected.

## Access control

The token proves who the user is. Which agents that user may run is decided by
the registry: an agent binding lists its allowed actors, so a valid token for an
actor that the agent does not list is denied. Keep fine-grained rules (business
unit, department, squad) in the registry's agent bindings. Use
`required_groups` only as a coarse gate, such as one access group for all KTO
users.

## Verification

A token is rejected when it is larger than 8 KiB, does not have exactly three
segments, uses an algorithm outside the allowlist, has a `crit` header, has no
`kid` or an unknown `kid`, fails signature verification, or has a wrong `iss` or
`aud`, a missing or expired `exp`, or an `nbf` or `iat` in the future beyond the
clock skew. Header and claims JSON are size- and depth-bounded, and duplicate
members are rejected. The tenant and actor claims must be strings of at most 128
bytes without control characters.

## Key handling and failure behavior

- Keys are fetched on the first request, with a 3 second timeout, no redirects,
  a 64 KiB response limit, and at most 32 keys. RSA keys need a modulus of at
  least 2048 bits; EC keys must be P-256 or P-384 and match the token
  algorithm. Encryption keys and unsupported key types are ignored.
- Keys are refreshed every `jwks_refresh_seconds`. A token with an unknown `kid`
  triggers at most one extra fetch every 30 seconds, which picks up key
  rotation.
- If a fetch fails, the last good keys keep working and the fetch is retried
  after 30 seconds. Keys older than 24 hours are no longer trusted and requests
  fail until a fetch succeeds.
- Any verification failure returns `401` without details.

## Realm and client role mappings

The authenticator supports compatible OIDC issuers by configuration. There is no provider-name switch in the authorization code.
For a realm issuer, a generic profile can use:

```json
{
  "auth": {
    "kind": "oidc",
    "issuer": "https://identity.example.test/realms/example",
    "audience": "kto-api",
    "jwks_url": "https://identity.example.test/realms/example/protocol/openid-connect/certs",
    "tenant": "tenant-example",
    "algorithms": ["RS256"],
    "groups_claim": "realm_access.roles",
    "required_groups": ["operator"]
  }
}
```

For client roles, configure `resource_access.kto-api.roles` instead. A groups
mapper can also publish an ordinary `groups` array. Ensure the access token
actually includes the API audience: being the authorized party (`azp`) does
not grant access to another resource. An ID token without the required API
audience is rejected. Obtain endpoint values from the configured issuer's
[discovery document](https://www.keycloak.org/securing-apps/oidc-layers).

For `groups_claim`, `actor_claim`, `tenant_claim` and `chat_session_claim`, an exact literal key wins
before nested lookup. If the literal exists with null, a wrong type or an
insufficient group, KTO does not fall back to a nested value. Missing or
non-object intermediate fields cannot grant access. Arrays cannot be traversed
by index. Paths keep the existing 64-byte configuration limit. For client IDs
containing dots, publish a mapper alias without dots or a flat literal claim;
there is no escaping syntax for a dotted object member.

The bridge has its own issuer/audience/algorithm configuration. Configure it to
validate the same runtime proof and grants. Its separate service credential
must never stand in for that proof. The reference bridge supports RS256; do not
select a broader native algorithm profile without checking every verifier in
the path. No login token or cloud credential is forwarded to workspace child
processes by this mapping.

Cryptographic fixtures cover nested realm/client roles, literal precedence,
invalid types and missing fields, and rejection of `azp` without the required
`aud`. An isolated interoperability test also exercised the native executable
against a real OIDC server (Keycloak 26.8.2), HTTPS with an explicitly trusted
temporary certificate, client-credentials access tokens, realm-role and audience
mappers, and signed JWKS. The valid token executed a guarded test tool; wrong
audience, missing role, altered signature, missing bearer, unbound agent, stale
dispatch receipt and uncommitted required audit were rejected.

That test used temporary service clients and a local policy fixture, not an
interactive user login or the production realm, gateway, multiagent runtime or
approval store. Record their TLS trust, mappers and end-to-end positive/negative
tests separately before enabling a deployment. The issuer implementation is a
compatibility target; the contract remains generic OIDC.
