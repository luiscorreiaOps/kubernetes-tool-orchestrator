package orchestrator

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestToolMetricsCountOnlyAuthorizedTools(t *testing.T) {
	c := fixture(t, nil, nil)
	if _, e := c.Execute(t.Context(), subject, call); e != nil {
		t.Fatal(e)
	}
	invented := call
	invented.ToolID = "made-up-by-the-model"
	if _, e := c.Execute(t.Context(), subject, invented); e == nil {
		t.Fatal("unbound tool executed")
	}
	invalid := call
	invalid.Arguments = json.RawMessage(`{"message":7}`)
	_, _ = c.Execute(t.Context(), subject, invalid)
	var out bytes.Buffer
	c.Metrics(&out)
	text := out.String()
	for _, want := range []string{
		`tool_orchestrator_tool_executions_total{tool="id-a",target="worker",version="1",outcome="ok"} 1`,
		`tool_orchestrator_tool_executions_total{tool="id-a",target="worker",version="1",outcome="invalid_arguments"} 1`,
		`tool_orchestrator_tool_execution_duration_seconds_count{tool="id-a",target="worker",version="1"} 2`,
		`tool_orchestrator_tool_execution_duration_seconds_bucket{tool="id-a",target="worker",version="1",le="+Inf"} 2`,
	} {
		if !strings.Contains(text, want) {
			t.Fatal("missing", want, text)
		}
	}
	if strings.Contains(text, "made-up-by-the-model") {
		t.Fatal("unauthorized tool id became a metric label")
	}
}

func TestToolMetricsBoundSeries(t *testing.T) {
	m := newToolMetrics()
	for i := range maxToolMetricSeries + 10 {
		m.record("tool-"+strconv.Itoa(i), "target", "1", "ok", time.Millisecond)
	}
	m.record("tool-0", "target", "1", "timeout", time.Minute)
	if len(m.tools) != maxToolMetricSeries || m.series[[3]string{otherToolLabel, "target", "1"}].count != 10 {
		t.Fatal(len(m.tools), m.series[[3]string{otherToolLabel, "target", "1"}])
	}
	var out bytes.Buffer
	m.write(&out)
	if !strings.Contains(out.String(), `tool="other",target="target",version="1",outcome="ok"} 10`) || !strings.Contains(out.String(), `tool="tool-0",target="target",version="1",outcome="timeout"} 1`) {
		t.Fatal(out.String()[:500])
	}
}

func TestToolMetricsKeepCanaryVersionsComparable(t *testing.T) {
	m := newToolMetrics()
	for _, version := range []string{"1", "2", "3", "4", "5", "6"} {
		m.record("tool", "target", version, "ok", time.Millisecond)
	}
	m.record("tool", "target", "2", "execution_failed", time.Millisecond)
	if len(m.versions["tool"]) != maxToolVersions || m.series[[3]string{"tool", "target", otherToolLabel}].count != 2 || m.series[[3]string{"tool", "target", "2"}].count != 2 {
		t.Fatal(m.versions["tool"])
	}
}
