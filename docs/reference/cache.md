# Optional public-result cache

Status: implementation in progress; disabled by default.

Caching is a performance policy, never an authorization decision. Enable it only
with both an execution Policy and a CacheAuthorizer from the trusted platform.
The latter must attest that the selected result is public, contains no personal
data, is authorized for the current subject and arguments, and has a current
authorization revision. A tool author's catalog declaration is insufficient.

Only explicitly permitted reads are eligible. Writes, errors, credentials,
unknown classifications, and sensitive outputs are ineligible. Classification
errors bypass the cache and use the normal authorized execution path. They never
permit a cache hit. Every hit still validates arguments, current bindings,
definition versions, resource Policy, and delegation ancestry. The existing
runtime remains responsible for model/inference policy and result interpretation.

Keys use a process-private HMAC and bind the full verified subject, definition,
binding revision, authorization revision, exact arguments, and delegated task
identity/ancestry. They contain no plaintext identifiers, arguments, or secrets.
The memory cache is local to a Core and never shared implicitly across replicas,
users, sessions, or child tasks. Only protected JSON is stored and defensive
copies are returned. It is not part of backup or durable task recovery.

The hard ceilings are 1,024 entries, 8 MiB of result payload, 64 KiB per result,
and a 30-second lifetime. Entry count separately bounds key and bookkeeping
overhead. Operators choose smaller budgets. Expired entries are never served;
owned buffers are cleared when removed. Lookup/insertion reclaim expired entries
within the fixed entry bound. No background refresh, automatic retry, unbounded
single-flight wait, or extra model call is introduced.

This initial cache intentionally excludes personal-data caching. Pattern masking
alone cannot prove that arbitrary data is public or free of personal information.
An application that cannot provide the trusted classification/access contract
must leave caching disabled. Target-side record authorization remains necessary.
