package orchestrator

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

// Per-tool series answer "which tool, MCP server or command is slow or
// failing" without identity labels. Only tools that passed authorization are
// counted, so a model cannot create series by inventing tool IDs; beyond
// maxToolMetricSeries distinct tools, the rest share tool="other".
const (
	maxToolMetricSeries = 256
	otherToolLabel      = "other"
)

type toolSeries struct {
	outcomes [12]uint64
	buckets  [13]uint64
	count    uint64
	sum      time.Duration
}

type toolMetrics struct {
	mu     sync.Mutex
	series map[[2]string]*toolSeries
	tools  map[string]bool
}

func newToolMetrics() *toolMetrics {
	return &toolMetrics{series: map[[2]string]*toolSeries{}, tools: map[string]bool{}}
}

func (m *toolMetrics) record(tool, target, outcome string, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tools[tool] {
		if len(m.tools) >= maxToolMetricSeries {
			tool = otherToolLabel
		} else {
			m.tools[tool] = true
		}
	}
	key := [2]string{tool, target}
	series := m.series[key]
	if series == nil {
		series = &toolSeries{}
		m.series[key] = series
	}
	series.outcomes[outcomeIndex(outcome)]++
	for i, bound := range durationBounds {
		if elapsed <= bound {
			series.buckets[i]++
		}
	}
	series.count++
	series.sum += elapsed
}

func (m *toolMetrics) write(w io.Writer) {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([][2]string, 0, len(m.series))
	for key := range m.series {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i][0]+"\x00"+keys[i][1] < keys[j][0]+"\x00"+keys[j][1] })
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_tool_executions_total counter")
	for _, key := range keys {
		for i, count := range m.series[key].outcomes {
			if count > 0 {
				_, _ = fmt.Fprintf(w, "tool_orchestrator_tool_executions_total{tool=%q,target=%q,outcome=%q} %d\n", key[0], key[1], metricOutcomes[i], count)
			}
		}
	}
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_tool_execution_duration_seconds histogram")
	for _, key := range keys {
		series := m.series[key]
		labels := fmt.Sprintf("tool=%q,target=%q", key[0], key[1])
		for i, bound := range durationBounds {
			_, _ = fmt.Fprintf(w, "tool_orchestrator_tool_execution_duration_seconds_bucket{%s,le=%q} %d\n", labels, fmt.Sprintf("%g", bound.Seconds()), series.buckets[i])
		}
		_, _ = fmt.Fprintf(w, "tool_orchestrator_tool_execution_duration_seconds_bucket{%s,le=\"+Inf\"} %d\ntool_orchestrator_tool_execution_duration_seconds_sum{%s} %g\ntool_orchestrator_tool_execution_duration_seconds_count{%s} %d\n", labels, series.count, labels, series.sum.Seconds(), labels, series.count)
	}
}
