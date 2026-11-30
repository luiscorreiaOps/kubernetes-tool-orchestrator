# Large results

<sub>🛠️ Model tool · <code>tool_orchestrator_read_result</code> · native, on when <code>large_results</code> is configured</sub>

Some tools return more than a model should read at once: a report, a query with
thousands of rows, a long log. Sending it all to the model fills the context
window, slows inference, and can stall the agent. Rejecting it loses the data.

With large results enabled, KTO returns small results as usual. A bigger result
is masked, kept for a few minutes, and the model receives a preview plus a
reference. The model then reads the rest page by page, or searches it, through a
third meta-tool. The agent never waits on an unbounded response and never
receives more than one page at a time.

```mermaid
sequenceDiagram
  participant M as Model
  participant R as Runtime
  participant K as KTO
  participant T as Tool
  M->>R: execute_tool(sales_report)
  R->>K: POST /v1/execute
  K->>T: Call tool
  T-->>K: 2 MB JSON
  K->>K: Mask and keep for 10 minutes
  K-->>R: preview + result_ref + total_bytes
  R->>M: Tool result (small)
  M->>R: read_result(result_ref, query="refund")
  R->>K: POST /v1/results/read
  K-->>R: Matches with surrounding text
```

## Enable it

```json
"large_results": {
  "inline_bytes": 16384,
  "max_bytes": 4194304,
  "ttl_seconds": 600,
  "peer_service": "tool-orchestrator-api-peers.tool-orchestrator-system.svc.cluster.local",
  "peer_tls": {
    "ca_file": "/var/run/tool-orchestrator/peer-ca.pem",
    "cert_file": "/var/run/tool-orchestrator/peer-cert.pem",
    "key_file": "/var/run/tool-orchestrator/peer-key.pem"
  }
}
```

| Field | Default | Range | Meaning |
| --- | --- | --- | --- |
| `inline_bytes` | 16 KiB | 1 KiB – 64 KiB | Results up to this size are returned directly. |
| `max_bytes` | 4 MiB | above `inline_bytes`, up to 16 MiB | Largest result KTO reads from a tool and keeps. Larger responses fail with `execution_failed`. |
| `page_bytes` | 16 KiB | 1 KiB – 32 KiB | Largest page returned by one read. |
| `ttl_seconds` | 600 | 30 – 1800 | How long a result can be read. |
| `actor_bytes` | 32 MiB | at least `max_bytes` | Kept bytes per user; their oldest results are dropped first. |
| `total_bytes` | 256 MiB | at least `actor_bytes`, up to 1 GiB | Kept bytes per replica. Count it in the container memory limit. |
| `entries` | 1024 | up to 4096 | Kept results per replica. |
| `peer_service` | none | | Headless Service of the API replicas and the DNS identity verified by mTLS. |
| `peer_port` | 8443 | | Dedicated HTTPS port on each replica, distinct from the API port. |
| `peer_tls` | none | required with a peer service | Mounted CA, certificate and key. Certificates need the peer service DNS SAN and both server and client authentication usages. Use a CA dedicated to the peers. |

It applies to HTTP, MCP, and forwarded CLI targets in `tool-api` mode. Without
`large_results`, the previous behavior stays: results above 64 KiB are rejected.

## What the model sees

```json
{"large_result": {
  "result_ref": "kr1_...", "total_bytes": 2097152, "next_offset": 8192,
  "preview": "{\"rows\":[{\"id\":1,...",
  "expires_in_seconds": 600, "page_bytes": 16384,
  "how_to_continue": "Call tool_orchestrator_read_result with this result_ref and next_offset to read more, or with query to search the full result."
}}
```

`tool_orchestrator_read_result` (MCP) and `POST /v1/results/read` (HTTP) accept:

| Field | Meaning |
| --- | --- |
| `result_ref` | Reference from the envelope. |
| `offset`, `limit` | Byte offset and page size (capped at `page_bytes`). |
| `query`, `max_matches` | Case-insensitive search; returns up to 20 matches with surrounding text. |

The response has `content` (or `matches`), `offset`, `next_offset`,
`total_bytes`, and `complete`.

## Streamed results (optional)

For an `http` target with `"stream_results": true`, KTO reads the result body
as it arrives instead of waiting for all of it. A result that ends within the
inline budget, or before its first redaction window, is answered exactly as
above. A longer one returns its first page as soon as that text is redacted:

```json
{"large_result": {"result_ref": "kr1_...", "total_bytes": 32768, "pending": true,
  "preview": "...", "next_offset": 8192, "...": "..."}}
```

While `pending` is true, `total_bytes` is the text redacted so far and grows;
pages and searches cover only that text and report `complete: false`. Read
again from `next_offset` until a page reports `complete: true`.

- Only redacted text is published. The stream is redacted with the same
  windows and overlap as a whole result (byte-for-byte the same output), so a
  value that crosses a network chunk or window boundary is still redacted.
  A window is published only once its overlap has arrived.
- The body must still be one JSON document of at most `max_bytes`; this is
  checked as it arrives without keeping a second copy. Storage for `max_bytes`
  is reserved against the quotas when streaming starts and released to the real
  size at the end.
- The stream ends at the call's deadline, on revocation (`revocation_check_seconds`)
  or when the stored result is evicted. Leaving before the first page cancels it.
  The target's concurrency slot is held until the body is read.
- A stream that fails after its first page (invalid or oversized document,
  connection loss, deadline, revocation) keeps no content: reads
  return `execution_failed` ("the rest of this result failed after its first
  page; run the tool again"). Each stream ends with a `large-result-stream`
  audit event (`outcome`, `error_reason`, `result_bytes`). A stored result
  that is evicted or expires while streaming ends the stream; reads then get
  `404 not_found`, as for any expired reference.
- At most 32 streams run in the background per replica; beyond that a result
  is read whole before the call returns, as without streaming.

## Security

- A reference is readable only by the same tenant, user, agent, and session, and
  by delegation ancestors of a sub-task. Every page rechecks the current tool
  binding, route, version and flags for the original execution chain. Denied
  callers receive the same response as for an expired reference.
- Before the result is kept it is masked as inline results are: sensitive
  fields by name (also inside a JSON document carried in a string, such as an
  MCP `content[].text`), secret and personal-data patterns, and the call's
  credential, except the categories `result_reveal` allows for the tool.
  Masking scans overlapping windows, so a value that crosses a window boundary
  is still redacted.
- Masking uses the RE2 engine (same syntax and match semantics as Go's
  `regexp`) and runs at about 30 MB/s per core: about 0.15 s for 4 MiB and
  0.6 s for 16 MiB. At most 4 results are masked at once per replica; a call
  that waits past its deadline fails with `timeout` instead of piling up CPU work.
- Results are kept in memory only, never on disk, and expire after `ttl_seconds`.
  They are never placed in the result cache.
- With several replicas, a read that reaches a replica without the result is
  forwarded once to the owner, with the caller's own credential. The owner
  address is taken from the reference and accepted only if the headless peer
  Service currently resolves to it, so a forged reference cannot make KTO call
  any other address. The receiving listener requires a peer certificate and
  validates the runtime bearer again. The same peer listener also serves
  [GetVault](get-vault.md#multiple-replicas) handle redemptions forwarded to the
  replica that granted them. Mount the TLS files, allow replica-to-replica
  traffic on the peer port, and restart replicas after certificate rotation.
  The Helm chart adds these network rules when the peer service is declared in
  its values, and always with `existingConfigMap` (it cannot read that
  ConfigMap); keep the chart's peer port aligned with `peer_port`. With
  kustomize, add equivalent NetworkPolicy rules yourself.
- Memory is bounded by `total_bytes`, `actor_bytes`, and `entries`; a restarted
  replica loses its results and the model is told to run the tool again.
