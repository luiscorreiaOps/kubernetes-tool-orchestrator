# Schema benchmark method

Go is pinned by `go.mod`. The baseline source is commit
`5e260aaeb1145713aad26665d1245bdb9bd7c218`; `baseline_test.go.txt` preserves
the pre-change harness for that source. It measures strict argument/schema
validation and the Core CPU path with a no-op in-process executor. It does not
measure HTTP, model inference, tool work, scheduling, image pull, proxies or a
production cluster.

The current harness lives in `pkg/orchestrator/schema_benchmark_test.go`.
Run it with an otherwise idle validation workload:

```sh
go test ./pkg/orchestrator -run '^$' \
  -bench '^BenchmarkSchema(Validation|Core|CoreCached)$' \
  -benchmem -benchtime=300ms -count=5
```

To reproduce the historical baseline, extract its source into a temporary
directory and add the preserved harness. This does not switch or edit main:

```sh
kto_schema_baseline_dir=$(mktemp -d /tmp/kto-schema-baseline.XXXXXX)
git archive 5e260aaeb1145713aad26665d1245bdb9bd7c218 | tar -x -C "$kto_schema_baseline_dir"
cp benchmarks/schema/baseline_test.go.txt "$kto_schema_baseline_dir/pkg/orchestrator/schema_benchmark_test.go"
(
  cd "$kto_schema_baseline_dir"
  go test ./pkg/orchestrator -run '^$' \
    -bench '^BenchmarkSchema(Validation|Core)$' \
    -benchmem -benchtime=300ms -count=5
)
```

Remove only the temporary directory you created when finished. Record Go and
library versions, CPU, environment and raw results. Compare medians of the five
reported averages; they are not per-request p50/p95 samples or confidence
intervals. Thermal state and other host work can affect the measurements.

The cached variant primes a schema and measures reuse of that same context,
tool, version and schema bytes. It is a warm-hit case, not a claim about cold
compilation, high churn, parallel misses or overall multiagent latency. Binding,
policy and dispatch checks remain part of Core; the benchmark uses the local
fixture providers, with no external-service latency.
