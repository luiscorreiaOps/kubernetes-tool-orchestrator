package orchestrator

import (
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
	"io"
	"runtime/metrics"
	"time"
)

var metricOutcomes = []string{"ok", codeUnauthorized, codeForbidden, codeVersionConflict, codeOverloaded, codeTimeout, codeUnavailable, "internal", "invalid_schema", "execution_failed", codeInvalidArguments, codeLimitExceeded}
var durationBounds = []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second, 5 * time.Second, 15 * time.Second, 60 * time.Second, 120 * time.Second}

func outcomeIndex(code string) int {
	for i, value := range metricOutcomes {
		if value == code {
			return i
		}
	}
	return 7
}
func AuditID(value string) string {
	if !ValidText(value, MaxIdentifierBytes) {
		return "[invalid]"
	}
	return protection.Mask(value, nil)
}
func (c *Core) record(code string, elapsed time.Duration) {
	c.outcomes[outcomeIndex(code)].Add(1)
	c.durationNS.Add(uint64(elapsed))
	for i, bound := range durationBounds {
		if elapsed <= bound {
			c.durations[i].Add(1)
		}
	}
}

// Metrics emits a bounded Prometheus/OpenMetrics-compatible series set. No
// identifiers, URLs, arguments, user data, or arbitrary labels are exported.
func (c *Core) Metrics(w io.Writer) {
	processMetrics(w)
	if observer, ok := c.options.Observer.(interface{ Dropped() uint64 }); ok {
		_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_audit_events_dropped_total counter\ntool_orchestrator_audit_events_dropped_total %d\n", observer.Dropped())
	}
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_execution_attempts_total counter")
	for i, code := range metricOutcomes {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_execution_attempts_total{outcome=%q} %d\n", code, c.outcomes[i].Load())
	}
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_execution_duration_seconds histogram")
	for i, bound := range durationBounds {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_execution_duration_seconds_bucket{le=%q} %d\n", fmt.Sprintf("%g", bound.Seconds()), c.durations[i].Load())
	}
	_, _ = fmt.Fprintf(w, "tool_orchestrator_execution_duration_seconds_bucket{le=\"+Inf\"} %d\ntool_orchestrator_execution_duration_seconds_sum %g\ntool_orchestrator_execution_duration_seconds_count %d\n", c.requests.Load(), float64(c.durationNS.Load())/float64(time.Second), c.requests.Load())
	c.toolFlagMetrics(w)
	c.toolMetrics.write(w)
	c.schemaCacheMetrics(w)
	c.largeResultMetrics(w)
	c.secretMetrics(w)
	if c.options.Pulse != nil {
		c.options.Pulse.WriteMetrics(w)
	}
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_active_executions gauge\ntool_orchestrator_active_executions %d\n# TYPE tool_orchestrator_admitted_executions gauge\ntool_orchestrator_admitted_executions %d\n# TYPE tool_orchestrator_execution_capacity gauge\ntool_orchestrator_execution_capacity %d\n", len(c.slots), len(c.pending), cap(c.slots))
}

func processMetrics(w io.Writer) {
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/goal:bytes"}, {Name: "/gc/gomemlimit:bytes"}, {Name: "/sched/goroutines:goroutines"}, {Name: "/sched/gomaxprocs:threads"}}
	metrics.Read(samples)
	names := []string{"heap_objects_bytes", "heap_goal_bytes", "memory_target_bytes", "goroutines", "gomaxprocs"}
	for i, sample := range samples {
		_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_process_%s gauge\ntool_orchestrator_process_%s %d\n", names[i], names[i], sample.Value.Uint64())
	}
}

func (c *Core) largeResultMetrics(w io.Writer) {
	if c.large == nil {
		return
	}
	c.large.mu.Lock()
	stored, count := c.large.bytes, len(c.large.order)
	c.large.mu.Unlock()
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_large_results_total counter\ntool_orchestrator_large_results_total{event=\"stored\"} %d\ntool_orchestrator_large_results_total{event=\"evicted\"} %d\ntool_orchestrator_large_results_total{event=\"read\"} %d\ntool_orchestrator_large_results_total{event=\"not_found\"} %d\n# TYPE tool_orchestrator_large_results_stored gauge\ntool_orchestrator_large_results_stored %d\n# TYPE tool_orchestrator_large_results_stored_bytes gauge\ntool_orchestrator_large_results_stored_bytes %d\n# TYPE tool_orchestrator_large_results_capacity_bytes gauge\ntool_orchestrator_large_results_capacity_bytes %d\n# TYPE tool_orchestrator_large_results_capacity gauge\ntool_orchestrator_large_results_capacity %d\n",
		c.large.stored.Load(), c.large.evicted.Load(), c.large.reads.Load(), c.large.missing.Load(), count, stored, c.large.options.TotalBytes, c.large.options.Entries)
}

func (c *Core) schemaCacheMetrics(w io.Writer) {
	if c.schemas == nil {
		return
	}
	s := &c.schemas.stats
	for _, metric := range []struct {
		name  string
		value uint64
	}{
		{"hits_total", s.hits.Load()}, {"misses_total", s.misses.Load()},
		{"compilations_total", s.compilations.Load()}, {"compile_errors_total", s.errors.Load()},
		{"evictions_total", s.evicted.Load()}, {"expirations_total", s.expired.Load()},
		{"oversized_bypasses_total", s.bypassed.Load()},
	} {
		_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_schema_cache_%s counter\ntool_orchestrator_schema_cache_%s %d\n", metric.name, metric.name, metric.value)
	}
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_schema_cache_compile_seconds_total counter\ntool_orchestrator_schema_cache_compile_seconds_total %g\n", float64(s.compileNS.Load())/float64(time.Second))
	for _, metric := range []struct {
		name  string
		value int64
	}{{"resident_entries", s.entries.Load()}, {"schema_bytes", s.bytes.Load()}} {
		_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_schema_cache_%s gauge\ntool_orchestrator_schema_cache_%s %d\n", metric.name, metric.name, metric.value)
	}
}

func (c *Core) toolFlagMetrics(w io.Writer) {
	if c.options.ToolFlags == nil && len(c.requiredFlags) == 0 {
		return
	}
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_tool_flag_checks_total counter\ntool_orchestrator_tool_flag_checks_total{outcome=\"allowed\"} %d\ntool_orchestrator_tool_flag_checks_total{outcome=\"denied\"} %d\ntool_orchestrator_tool_flag_checks_total{outcome=\"unavailable\"} %d\n", c.flagAllowed.Load(), c.flagDenied.Load(), c.flagUnavailable.Load())
}
