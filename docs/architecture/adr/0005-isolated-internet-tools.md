# ADR 0005: Isolated optional Internet tools

Status: accepted design; native execution and adversarial validation required.

Internet tools are optional workers, independent of CLI sessions and ordinary
HTTP/MCP tools. The runtime retains inference, multi-step research, comparison,
claim evaluation, and conversation/token/cost budgets. The initial useful
primitives are bounded search, source reading, and focused text extraction.
They do not execute JavaScript, submit forms, download binaries, run a browser,
or load a third-party extraction application.

SearXNG is an independently operated external HTTP service. Its AGPL implementation
is not embedded, linked, copied, or redistributed in the core release. Brave is an
optional paid provider or explicitly enabled fallback. Provider choice, external
query approval, credentials, and spending limits belong to protected policy.
Security/privacy/guardrail denials never trigger fallback. Self-hosting SearXNG
does not prevent it from forwarding queries to external engines.

The worker has no Kubernetes token, cloud identity, internal storage access,
controller privileges, or CLI capability. A Brave key is read only for Brave's
fixed approved API endpoint. The runtime bearer reaches only private identity,
resource-policy, guardrail, and credential ports. Public-site requests receive no
user bearer, provider key, cookies, or inherited authorization headers.

Both application and networking enforce the boundary. Public fetches validate
scheme/port/host, all resolved addresses, and the actual pinned dial destination.
Private, loopback, link-local, reserved, metadata, and operator-protected domains
are denied. Redirects are disabled initially. Compressed and decoded bytes,
headers, documents, parser depth/tokens, concurrent work, and total time have hard
bounds. Do not weaken validation to accommodate an unreviewed proxy or mesh.

Profiles make user control straightforward: off, approved sites/topics, and
category-filtered research. Users may narrow the platform ceiling. Policies and
category settings never come from model arguments. Optional versioned curated
blocklists are data, not executable configuration. Distribution prioritizes
permissive licensing, pinned integrity, bounded imports, and documented provenance.
A domain/term list and SafeSearch do not provide complete semantic enforcement.
Required semantic query/result guardrails deny on failure or uncertainty.

External content remains untrusted after extraction. Remove executable markup
and irrelevant navigation; return short plain-text excerpts, source references,
and timestamps. Never claim that sanitization or a detector certifies a page as
safe. A page cannot authorize later CLI, credential, or cloud operations. Such
operations must independently match the authenticated user's original request
and resource policy.

Result/source caching requires current authorization and data-classification
approval, context isolation, policy/blocklist/extractor-version invalidation,
finite TTL/count/bytes, and cleanup. Public visibility alone does not imply the
absence of personal data. Do not share by tenant alone or persist sensitive
queries/content by default. Cache entries and source references are separate
from durable backup.

Operator events use controlled causes and invocation correlation for DNS, TLS,
connection/proxy, rate limits, provider/server failures, policy/guardrail denial,
invalid/excess content, cache behavior, and allowed fallback. Omit raw queries,
sensitive URLs, content, keys, and headers. Partial source failure retains useful
allowed results. Bounded failure must not become a global retry loop or a reason
to bypass authorization.

References:
- [SearXNG search API](https://docs.searxng.org/dev/search_api.html).
- [SearXNG license](https://github.com/searxng/searxng/blob/master/LICENSE).
- [Brave Search API](https://api-dashboard.search.brave.com/app/documentation/web-search/get-started).
- [OWASP SSRF prevention](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html).
- [OWASP prompt-injection prevention](https://cheatsheetseries.owasp.org/cheatsheets/LLM_Prompt_Injection_Prevention_Cheat_Sheet.html).
- [Trafilatura extraction concepts](https://trafilatura.readthedocs.io/en/latest/corefunctions.html).
- [Crawl4AI focused-content concepts](https://docs.crawl4ai.com/core/markdown-generation/).
- [Firecrawl extraction concepts](https://docs.firecrawl.dev/features/scrape).
