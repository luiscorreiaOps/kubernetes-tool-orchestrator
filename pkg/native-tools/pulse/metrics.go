package pulse

import (
	"fmt"
	"io"
)

// WriteMetrics emits this replica's pulse series. Resource labels are
// operator-configured identifiers bounded by MaxResources; they never come from
// requests or user data.
func (r *Registry) WriteMetrics(w io.Writer) {
	view, _ := r.Local("")
	// The kind of each resource (llm, provider, mcp, http, tool…), to join or
	// share as a label: dashboards use it to show models apart from tools.
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_pulse_resource_info gauge")
	for _, status := range view.Resources {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_pulse_resource_info{resource=%q,kind=%q} 1\n", status.ID, status.Kind)
	}
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_pulse_state gauge")
	for _, status := range view.Resources {
		for _, state := range States {
			_, _ = fmt.Fprintf(w, "tool_orchestrator_pulse_state{resource=%q,state=%q} %d\n", status.ID, state, boolCount(status.State == state))
		}
	}
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_pulse_latency_p95_seconds gauge")
	for _, status := range view.Resources {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_pulse_latency_p95_seconds{resource=%q} %g\n", status.ID, float64(status.P95MS)/1000)
	}
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_pulse_functional_error_rate gauge")
	for _, status := range view.Resources {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_pulse_functional_error_rate{resource=%q} %g\n", status.ID, status.FunctionalErrorRate)
	}
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_pulse_reported_tokens_total counter")
	for _, status := range view.Resources {
		if status.Usage != nil {
			_, _ = fmt.Fprintf(w, "tool_orchestrator_pulse_reported_tokens_total{resource=%q,direction=\"input\"} %d\ntool_orchestrator_pulse_reported_tokens_total{resource=%q,direction=\"output\"} %d\n", status.ID, status.Usage.InputTokens, status.ID, status.Usage.OutputTokens)
		}
	}
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_pulse_reported_cost_micros_total counter")
	for _, status := range view.Resources {
		if status.Usage != nil {
			_, _ = fmt.Fprintf(w, "tool_orchestrator_pulse_reported_cost_micros_total{resource=%q} %d\n", status.ID, status.Usage.CostMicros)
		}
	}
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_pulse_transitions_total counter")
	for _, status := range view.Resources {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_pulse_transitions_total{resource=%q} %d\n", status.ID, status.Transitions)
	}
}
