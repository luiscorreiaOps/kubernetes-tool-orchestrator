# Trace correlation privacy profile

KTO optionally correlates authenticated requests, logical tool invocations,
private integration calls and approved targets using bounded `traceparent` v00
identifiers. Execution audit events carry `trace_id`, `span_id` and optional
`parent_span_id`. With `otlp` configured, KTO also exports one span per tool
execution and workspace transfer (see [observability](observability.md#span-export-otlp)),
using these IDs. It does not install a tracing SDK or certify an end-to-end
trace: the runtime and targets must export their own spans with the same trace.

```json
{
  "trace_context": {
    "enabled": true,
    "trust_incoming": false
  },
  "targets": {
    "example-worker": {
      "kind": "http",
      "url": "https://worker.example.test/execute",
      "propagate_trace_context": true
    }
  }
}
```

Both tracing and target propagation are disabled by default. Enable
`trust_incoming` only at an appropriate authenticated runtime boundary to keep
the upstream trace ID. Otherwise KTO starts fresh local correlation, even when
the caller sends a syntactically valid header. This setting trusts correlation
syntax only: headers never supply identity, ownership, approval, grants,
idempotency or permission to read a trace.

## Supported wire profile

The profile uses the [W3C traceparent v00 format](https://www.w3.org/TR/trace-context/#traceparent-header):
32 lowercase hexadecimal characters for a nonzero trace ID, 16 for a nonzero
parent ID and two for flags, with fixed separators and a total length of 55.
Only the sampled bit is carried forward; other flag bits are cleared. Missing,
duplicate, malformed or unsupported-version headers start a new local context
instead of rejecting an otherwise authorized tool call. New local roots use an
unsampled flag; propagation itself does not start sampling or export data.

Arbitrary `tracestate` and `baggage` are dropped at this privacy boundary. This
is intentionally a limited profile, not a full trace-context forwarding library.
Do not encode user data, credentials or secrets into upstream identifiers. Even
syntactically valid correlation IDs can be chosen by a caller and must be
handled as untrusted metadata.

Each invocation receives its own random span ID, independent of its generated
`invocation_id`. Batch children share their request trace and parent while
keeping distinct span/invocation IDs and existing call IDs. The API returns
`X-Tool-Trace-ID` for authenticated traced requests; `X-Tool-Invocation-ID`
continues to identify a single execution. No tracing header can choose that
invocation ID or alter the verified Subject.

## Propagation boundaries

- Private HTTP integration ports carry the current traceparent when present.
  Their service credential and runtime proof remain independently verified.
- HTTP/MCP targets receive it only with `propagate_trace_context: true`. Each
  protocol request uses the logical invocation as its parent; KTO does not
  create/export a separate transport span per request in this increment.
- Trace headers are reserved and cannot be configured as credential headers.
  Enabling correlation does not forward the runtime proof or service token to
  an ordinary tool target.
- Public Internet requests do not receive this metadata. CLI child environments
  are not extended with trace values. Existing CLI lifecycle records can still
  be joined to the execution event by `invocation_id`.
- Async durable recovery does not persist this context yet. A coordinator must
  explicitly persist validated correlation or a span link before claiming trace
  continuity across restart. The invocation's durable identity remains separate.

## Collection and remaining integration

The existing structured audit queue carries these fields for tool executions,
including failures and cache hits. It remains best effort. Keep trace/span IDs
out of metric labels and use them as parsed fields in logs. Trace IDs alone do
not authorize access: apply tenant and actor restrictions, purpose and retention
rules to dashboards and any runtime timeline. Operators must not merge access
scopes merely because two requests chose the same upstream trace ID.

The execution fields describe logical invocation correlation; they are not
complete SDK spans. Request-only parent IDs need not correspond to an exported
parent span. The KTO span export has no sampling (every execution) and no
retries; the runtime/target instrumentation remains separate work before the
full turn is visible in an end-to-end distributed trace. No arguments, prompt text,
results, credentials, URLs or arbitrary inbound metadata are added to execution
events by this feature.
