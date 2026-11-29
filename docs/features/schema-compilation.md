# Bounded schema compilation reuse

KTO reuses the already bounded JSON tree for schema compilation and argument
validation. The parser still rejects duplicates and enforces the existing byte,
depth, node, collection and numeric limits. The validator still uses the supported
Draft 7 subset and preserves `json.Number`; it does not convert arguments to
floating-point values or enable references/unsupported dialects.

An optional cache also reuses compiled schemas for authorized discovery,
preflight and execution:

```json
{
  "schema_cache": {
    "enabled": true,
    "entries": 32,
    "schema_bytes": 131072,
    "per_tenant_entries": 8,
    "ttl_seconds": 60
  }
}
```

Caching is disabled by default. Parsed-tree reuse is active independently of the
cache. No language bridge, native extension or new dependency is introduced.

## Limits and isolation

| Setting | Default when enabled | Supported range |
| --- | --- | --- |
| `entries` | 64 | 1–128 globally per Core |
| `schema_bytes` | 524288 | 1024–2097152 serialized-schema bytes |
| `per_tenant_entries` | min(16, entries) | 1–entries |
| `ttl_seconds` | 60 | 1–300; zero selects the default |

An entry is keyed by the verified tenant, actor, agent and chat Subject, tool ID,
version and SHA256 of the exact schema bytes. Whitespace/order changes to schema
bytes conservatively cause a miss. Neither routes, credentials, arguments,
results, grants, approvals nor policy decisions are cached here. Fresh binding,
definition/version and resource-policy checks still run on every execution;
final dispatch approval remains independent. A changed schema cannot borrow an
old compilation even if a backend incorrectly reuses its version string.

The per-tenant cap and global entry/byte budgets use least-recent eviction.
A schema larger than the configured cache byte budget is validated without being
stored; it does not evict all entries or bypass the normal schema limits.
Only successful compilations are cached. Expiry is checked lazily on access,
and Core.Close releases all owned entry references. TTL is not a promise of
immediate physical heap erasure or an authorization-revocation mechanism.

The byte budget counts serialized schema size, not total compiled heap. The
validator, regexes and map keys add overhead; choose limits that fit the process
and container memory budget and profile the actual schemas. Serializing bounded,
reference-free cache misses prevents duplicate compilation storms. Waiters can
cancel; compilation already running inside the library is not forcibly preempted.
The cache creates no maintenance goroutine or network listener.

## Validation and measurements

Tests cover tenant/actor/agent/chat isolation, version/content changes, discovery
warming, revocation after a hit, expiry, LRU and byte-budget eviction, oversized
entries, invalid schemas, cancellation, shutdown and concurrent reuse with the
race detector. Differential tests compare the old byte-loader path with the
parsed-tree path for arrays, invalid values, large integers and exponents. Schema
and argument limits remain unchanged.

The local CPU benchmark on Go 1.26.11 / gojsonschema v1.2.0 / linux amd64, Intel
Core Ultra 7 155U, reported the following medians of five benchmark averages:

| Core CPU case | Before | Tree reuse, cache disabled | Warm compilation cache hit |
| --- | --- | --- | --- |
| 1 string field | 20.360 µs/op | 16.369 µs/op | 7.126 µs/op |
| 32 string fields | 243.878 µs/op | 191.002 µs/op | 44.904 µs/op |

The warm hit was about 2.86× / 5.43× faster in these specific CPU cases. This is
not model latency, an HTTP round trip, cold pod readiness, image pull, real tool
execution or a production throughput/p95 claim. The test uses local fixture
providers and a no-op executor; cold misses, schema churn and parallel-miss
contention need their own workload measurement. Final timed runs were performed
after the heavy validation jobs had finished.

See [benchmark method and historical harness](../../benchmarks/schema/README.md)
and [current benchmark source](../../pkg/orchestrator/schema_benchmark_test.go).
The baseline is commit `5e260aaeb1145713aad26665d1245bdb9bd7c218`. Raw local
measurements are retained under `/tmp/kto-stage-d-schema-before.txt` and
`/tmp/kto-stage-d-schema-after.txt`; generated artifacts are not required at runtime.

## Rust evaluation boundary

Rust remains a conditional experiment for parser, schema validation and the pod
supervisor. This increment measures and improves the existing Go baseline; it
does not benchmark or adopt a Rust implementation. Any future comparison must
preserve the same numeric precision, duplicate rejection, bounds, protection
pipeline and cancellation behavior, including bridge/IPC and lifecycle costs.
A fast permissive parser or a minimal process launcher is not an equivalent
replacement for the current contracts.

## Aggregate cache metrics

When this cache is enabled, the existing collector-authenticated `/metrics`
endpoint emits ten fixed, unlabelled series with the prefix
`tool_orchestrator_schema_cache_`:

| Suffix | Meaning |
| --- | --- |
| `hits_total` | Eligible lookups that reused a compiled entry |
| `misses_total` | Eligible lookups that attempted compilation |
| `compilations_total` | Finished compilation attempts, including failures |
| `compile_errors_total` | Failed compilation attempts; failures are not stored |
| `compile_seconds_total` | Cumulative wall duration inside compilation, excluding time waiting for the miss gate |
| `evictions_total` | Resident entries removed for tenant/global entry or byte quotas |
| `expirations_total` | Expired entries removed lazily by a subsequent lookup |
| `oversized_bypasses_total` | Successful compilations too large for the configured cache byte budget |
| `resident_entries` | Resident entry references, including lazily expired entries until lookup |
| `schema_bytes` | Serialized bytes associated with those resident entries; not compiled heap or RSS |

Counters reset with the Core/process. Lookups rejected before the gate for invalid
length, cancellation or a closed cache do not count as hits/misses. Invalid
bounded schemas that reach compilation count as misses and compile errors. A
miss can include a valid schema that will not be stored. These are schema
lookups, not tool invocations: discovery/preflight/execute can contribute more
than one lookup per call. Closing the cache clears gauges, not cumulative counters.

Collection reads atomics without waiting for compilation or scanning schemas.
Samples can change between reads during concurrent activity; they are not a
transactional snapshot. There are no tenant, actor, session, tool, schema or
credential labels or values. Use hit ratio, compilation duration and evictions
with actual workload CPU/memory measurements before tuning the cache. These
metrics do not establish a production latency improvement by themselves.
