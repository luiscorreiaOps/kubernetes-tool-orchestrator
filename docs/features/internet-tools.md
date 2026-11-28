# Optional Internet tools

The `internet-tools` process is a separate execution worker. It performs native
Go search-result handling, bounded HTML/plain-text extraction, and focused
excerpts. It does not run a browser, JavaScript, another crawler application, or
an LLM. The agent runtime retains research planning, inference, source comparison,
conversation state, and actual billed-token accounting.

```mermaid
sequenceDiagram
    participant R as Verified Python runtime
    participant O as Tool Orchestrator
    participant P as Private policy and guardrail
    participant S as External search provider
    participant W as Public website
    R->>O: Execute bound web_search
    O->>P: Resolve current scoped policy and ancestry
    O->>P: Approve query and external disclosure
    alt Approved
        O->>S: Bounded query without user credentials
        S-->>O: Search candidates
        O->>P: Check allowed result content
        O-->>R: Untrusted excerpts and signed source references
        R->>O: Execute bound web_read with source reference
        O->>P: Revalidate policy and destination approval
        alt Approved public-data cache entry
            O->>P: Recheck cached page content
        else Fetch needed
            O->>W: HTTPS GET to validated pinned public IP
            W-->>O: Bounded HTML or plain text
            O->>P: Check extracted content and cache eligibility
        end
        O-->>R: Focused untrusted plain text and source
    else Denied or uncertain
        O-->>R: Controlled refusal without provider fallback
    end
```

## User controls and platform ceiling

The private policy integration maps simple application controls to `Policy`:

| User choice | Effective policy |
| --- | --- |
| Off | No bound Internet tools, or `enabled: false` |
| Approved sites | `public_internet: false` and `allowed_domains` |
| Broader public research | `public_internet: true`, with optional denied domains |
| Content categories | `blocked_categories` and optional `allowed_topics`, enforced by the required private guardrail |
| Optional curated domain base | `use_domain_blocklist: true`; a missing base denies the operation |
| Provider | `preferred_provider` within `allowed_providers` |
| Paid fallback | `brave_fallback: true`, permitted by every ancestor |
| Page reading | `fetch_enabled` |
| Public page caching | `public_cache`; a separate current classification must also approve it |

Users may narrow the platform ceiling. Delegation intersects every ancestor's
policy. Category names and permitted topics are a contract with the configured
guardrail provider, not a built-in semantic classifier. Domain lists and strict
SafeSearch cannot reliably identify every category or sensitive disclosure.
The guardrail must enforce the selected categories/topics and deny on uncertainty.
Query and fetch-destination stages require explicit external-disclosure approval.
The private backend must check current policy revisions on every guardrail call;
it must not trust an old chain supplied by a worker. No built-in classifier is
advertised as guaranteeing that a query is safe.

## Providers and license separation

SearXNG is an independently installed external HTTP service. Enable JSON results
in that service and configure its `/search` base endpoint. The orchestrator sends
POST form requests with `format=json` and `safesearch=2`; it bounds the response
itself because SearXNG does not expose a result-count parameter in this contract.
Self-hosted search engines can still send queries to external upstream engines.

Brave uses only its fixed HTTPS search API and a bounded key file. It is selectable
as primary or explicit fallback. Provider credentials, search terms, cookies,
user bearers, and page content are never included in audit events. Public page
requests carry neither the runtime bearer nor the Brave key. A security/privacy
denial, missing Brave credential, or provider authorization rejection does not
become a fallback. Operational failures can trigger at most one configured Brave
attempt, consuming another request allowance. The provider's own account limits
must bound aggregate paid usage across replicas.

SearXNG's AGPL implementation is not copied, linked, or bundled in the release.
Operate it independently and review its license obligations for that deployment.
The Apache-licensed core does not remove third-party license or API-contract
obligations. Curated feeds are optional operator-provided data. Review each feed's
provenance and license before redistributing it; the release bundles no feed.
[`blocklist-presets.json`](../../deploy/internet-worker-pool/blocklist-presets.json)
lists reviewed external feeds with a pinned revision, SHA-256, and license, so
you can download one without maintaining domain lists by hand.

## Configuration and binding

```json
{
  "mode": "internet-tools",
  "internet": {
    "enabled": true,
    "searxng_endpoint": "http://searxng.search.svc:8080",
    "reference_key_file": "/var/run/tool-orchestrator/source-key",
    "brave_key_file": "/var/run/tool-orchestrator/brave-key",
    "concurrency": 4,
    "protected_domains": ["company.example.com"],
    "user_agent": "KTO/0.1 (+https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator)"
  },
  "internet_policy": {
    "kind": "http",
    "endpoint": "https://policy.example.com",
    "token_env": "PRIVATE_POLICY_TOKEN"
  }
}
```

Page reads and SearXNG/Brave requests send the `User-Agent` header from the
optional `user_agent` field. When it is omitted, the worker sends
`KTO/0.1 (+https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator)`.
Several sites, including Wikimedia, reject Go's generic default agent. A
configured value must be 1–256 bytes of printable ASCII without leading or
trailing spaces; any other value fails startup. Identify the operator and a
contact URL as the site's bot policy asks. The header carries no user, tenant,
or query data.

This excerpt is not a complete service configuration. Configure the registry,
identity integration, resource limits, telemetry credential, and private network
policy independently. Generic `result_cache` must be disabled for this mode;
otherwise a generic cache could bypass the worker's current guardrails. Bind
read-only definitions with `target: internet`, `remote_name: web_search` or
`web_read`, and no credential reference. A search schema accepts only `query`.
A read schema accepts only `source_id` and optional `focus`. The model cannot
select a provider, URL, policy, credential, or destination network.

Source references are HMAC-signed and expire after five minutes. They bind the
canonical URL to the entire tenant/actor/agent/chat policy chain, blocklist
revision, and extractor revision. All replicas must mount the same 32–64 byte
signing key; references require no persistent database or sticky session. Rotation
invalidates existing references. A reference is integrity-protected, not encrypted;
do not log it or treat it as an anonymous identifier.

## Boundaries, caching, and diagnostics

Only public HTTPS hostnames on port 443 are fetched. Credentials in URLs,
redirects, compression, private/reserved/metadata addresses, ambiguous schemes,
and unsupported content types are rejected. All resolved addresses must be public;
the transport dials a validated numeric address while TLS checks the original
hostname. Environment proxies are not inherited. Enforce a separate network
policy that blocks private/metadata ranges and allows only the private search and
policy integrations intentionally needed by this worker. Application checks do
not replace cluster networking, and a mesh must not reroute a validated public
request into a private destination.

Hard ceilings include five results, 20 provider candidates per search, 512 KiB
per provider response and page read, 16 KiB response headers, 64 HTML levels,
16,384 HTML tokens, 64 distinct attributes per tag, 32 KiB extracted text, 2 KiB
excerpts, and 16 KiB serialized output. Policy may lower result/output limits.
A search asks the provider for four times the effective result limit, at most 20
candidates. Domain, blocklist, and guardrail filtering run on those candidates in
provider order until the result limit is reached, so filtered domains do not use
result slots; only candidates rejected before that point count as omitted.

A page longer than 512 KiB is not rejected. The worker reads only the first
512 KiB, extracts text from that prefix, and marks the source `truncated`. The
same applies when extraction reaches the HTML token ceiling. Compression,
unsupported types, and charsets are still refused before any read. A page that
exceeds the nesting, attribute, or 64 KiB single-token ceilings fails with
`limit_exceeded` (HTTP 413, "tool operation exceeds envelope"), which is
distinct from a policy denial (`forbidden`, HTTP 403). A connection failure
while reading the body is reported as `unavailable`. A full source is omitted if it cannot fit the
serialized response; signatures and JSON are never cut in half. All content is
marked `untrusted`, including content that passed a detector.

The per-replica page cache is limited to 128 entries, 1 MiB payload, and 30 seconds.
Only explicitly approved public data is cached, within the complete execution
scope and current policy fingerprint. Current guards run again on cache hits.
Detected sensitive patterns prevent insertion; denied or reclassified entries are
removed. Idle expiry runs every second and shutdown clears references. Go garbage
collection is not a promise of forensic memory erasure. Caches are not backed up.
The rate table is bounded to 1,024 actors and 1–60 operations per actor per minute,
across that actor's agents within a replica. Global quotas require the platform's
shared admission policy and provider billing ceiling; replicas do not share a
local in-memory rate counter.

Internet audit events use component `internet`, `tool_id` `web_search` or
`web_read`, and the bound definition's `version`. The outcome is `success`, or
`failure:<stage>:<reason>` with controlled stage and reason codes (for example
`failure:fetch:site_http_error`); empty parts are omitted. Events never contain
query text, URLs, or page content.

Audit distinguishes controlled policy/guardrail, DNS, TLS, connection, provider
authorization, rate-limit, site HTTP, format, and envelope failures. Public errors
contain no raw upstream diagnostics. Correlate generated invocation IDs with core
tool events. A failed candidate is omitted while other approved results survive.
An HTTP 200 from SearXNG does not by itself establish a healthy search: an empty
result list with `unresponsive_engines` is reported as a controlled provider
outage. A genuinely empty search remains successful, and useful partial results
survive individual engine errors. Existing fallback authorization still applies;
engine failure never grants permission to disclose a query to another provider.
HTML removal and masking reduce exposure; authorization for CLI/cloud/database
actions remains an independent boundary tied to the original authenticated intent.

References: [SearXNG API](https://docs.searxng.org/dev/search_api.html),
[SearXNG license](https://github.com/searxng/searxng/blob/master/LICENSE),
[Brave API](https://api-dashboard.search.brave.com/app/documentation/web-search/get-started),
[SSRF controls](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html),
[prompt-injection controls](https://cheatsheetseries.owasp.org/cheatsheets/LLM_Prompt_Injection_Prevention_Cheat_Sheet.html).
