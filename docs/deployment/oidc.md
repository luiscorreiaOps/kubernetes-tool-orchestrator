# OIDC authentication

With `"kind": "oidc"`, the tool API verifies the caller's access token itself
against the identity provider's published keys (JWKS). No custom `/identity`
service is needed. The verified `Authorization` header is still kept for
downstream identity-bound calls (registry, credentials, policy).

## Okta example

One tenant per deployment, with the Okta user ID (`sub`) as the actor:

```json
{
  "auth": {
    "kind": "oidc",
    "issuer": "https://<org>.okta.com/oauth2/<authz-server-id>",
    "audience": "api://kto",
    "jwks_url": "https://<org>.okta.com/oauth2/<authz-server-id>/v1/keys",
    "tenant": "<tenant-id>",
    "algorithms": ["RS256"]
  }
}
```

The `issuer` must equal the token's `iss` exactly, as shown in the authorization
server's `/.well-known/openid-configuration`. The `audience` is the value
configured on the Okta authorization server.

## Fields

| Field | Default | Meaning |
| --- | --- | --- |
| `issuer` | required | HTTPS issuer, compared exactly with `iss`. |
| `audience` | required | Must equal `aud` or be one of its entries. |
| `jwks_url` | required | HTTPS JWKS endpoint. `allow_http_jwks: true` permits `http://`, for tests or an in-cluster mirror only. |
| `tenant` | - | Static tenant for every caller. Recommended when the token has no tenant claim. |
| `tenant_claim` | - | String claim holding the tenant. Set exactly one of `tenant` and `tenant_claim`. |
| `actor_claim` | `sub` | String claim used as the actor. |
| `algorithms` | `["RS256"]` | Allowlist from `RS256`, `RS384`, `RS512`, `PS256`, `ES256`, `ES384`. `none` and HMAC algorithms are never accepted. |
| `required_groups` | none | Optional; every listed group must appear in the `groups_claim` array (up to 32 entries). |
| `groups_claim` | `groups` | Claim checked by `required_groups`. |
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
characters. The session is the chat session, not the Okta login session: the
token's `sid` claim is ignored.

## Access control

The token proves who the user is. Which agents that user may run is decided by
the registry: an agent binding lists its allowed actors, so a valid token for an
actor that the agent does not list is denied. Keep fine-grained rules (business
unit, department, squad) in the registry's agent bindings. Use
`required_groups` only as a coarse gate, such as one Okta group for all KTO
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
