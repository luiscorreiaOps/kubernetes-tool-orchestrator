# ADR 0010: Keep Go for schema validation, parsing, and the session runtime

Status: decided after measurement; the large-result redaction path remains open.

## Context

Rust candidates were built outside the product tree for three components: a
bounded JSON parser, a JSON Schema validator behind a framed stdio protocol, and
the workspace session runtime. Adoption required equivalent limits and
semantics, a gain that survives integration (including inter-process cost), and
reproducible measurements. Go 1.26, Rust 1.98, linux/amd64, one workstation;
medians of repeated runs, not production latency.

## Measurements

| Path | Go | Rust candidate | Note |
| --- | --- | --- | --- |
| Cached argument validation, 1 field | 2.2 µs | 17 µs | Rust includes the stdio round trip |
| Cached argument validation, 32 fields | 46 µs | 36 µs | gain disappears next to network and model time |
| Session runtime start (p50) | 1.05 ms | 0.17 ms | Kubernetes exec costs tens of milliseconds |
| Session runtime request (p50) | 1.29 ms | 0.38 ms | same contract corpus |
| Idle session process RSS | 2.9 MiB | 0.65 MiB | per session pod |

A 28-case contract corpus (commands, exit codes, timeouts, truncation, import,
export, traversal, symlinks, FIFOs, environment filtering, background
processes, malformed envelopes) ran against both runtime images with the same
read-only, no-network, no-capability settings. Results matched except the order
of environment variables and one Go defect: a successful command whose
background descendant kept stdout open returned 126. The Go runtime now reports
the command's own status.

The large-result path does not build a JSON tree; it validates with
`json.Valid` and redacts text in overlapping windows. A tree-building parser has
nothing to replace there.

Replacing the Go schema library with a stricter arbitrary-precision one fixed
one case (`const` with integers above 2^53) but made uncached compilation and
validation about 2.4 times slower. The change was not kept.

## Decision

Keep Go for schema compilation and validation, JSON parsing, and the session
runtime. Do not add a second toolchain, lockfile, or image to the product for
these gains. The controller stays in Go.

## Open item: large-result redaction cost

Redaction of large results scans twelve regular expressions per window and runs
at about 1.6 MB/s: about 0.6 s per MiB and 10 s of CPU for a 16 MiB result. The
same patterns in ASCII mode with Rust's `regex` crate scan 16 MiB in about
130 ms. Before raising large-result limits or concurrency, reduce this cost
(for example combining patterns, literal prefilters, or a separate redaction
engine) and prove identical redaction on a differential corpus, including
matches that cross window boundaries. Until then, size `large_results` limits
and per-target concurrency with this CPU cost in mind.
