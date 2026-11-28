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
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_pulse_transitions_total counter")
	for _, status := range view.Resources {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_pulse_transitions_total{resource=%q} %d\n", status.ID, status.Transitions)
	}
}
