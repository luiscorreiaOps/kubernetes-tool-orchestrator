package inbox

import (
	"fmt"
	"io"
	"sync/atomic"
)

var metricStates = [...]string{statePending, stateLeased, stateRunning, stateCompleted, stateRejected, stateIndeterminate, stateExpired}

// Counters and gauges have a fixed size. Scraping never acquires the journal's
// execution lock, reads payloads, or performs filesystem operations.
type serviceMetrics struct {
	states          [len(metricStates)]atomic.Int64
	retainedRecords atomic.Int64
	reservedBytes   atomic.Int64
	capacityDenials atomic.Uint64
	storageFailures atomic.Uint64
	indeterminate   atomic.Uint64
}

func (s *Service) adjustState(state string, delta int64) {
	for i, value := range metricStates {
		if state == value {
			s.metrics.states[i].Add(delta)
			return
		}
	}
}

// trackRecord is called only under the service lock, or during private startup.
// A failed completion commit updates live uncertainty without changing the
// conservative byte reservation for its durable running checkpoint.
func (s *Service) trackRecord(record Record) {
	previous, exists := s.records[record.ID]
	if exists {
		s.adjustState(previous.State, -1)
	} else {
		s.metrics.retainedRecords.Add(1)
	}
	s.adjustState(record.State, 1)
	// Only transitions observed by this process count. A record recovered at
	// startup has no previous in-process state, even when recovery reclassifies
	// a running receipt; the state gauge reports it instead.
	if exists && record.State == stateIndeterminate && previous.State != stateIndeterminate {
		s.metrics.indeterminate.Add(1)
	}
	s.records[record.ID] = record
}

func (s *Service) resetGauges() {
	for i := range s.metrics.states {
		s.metrics.states[i].Store(0)
	}
	s.metrics.retainedRecords.Store(0)
	s.metrics.reservedBytes.Store(0)
}

// Metrics appends Prometheus text exposition to the private authenticated
// endpoint. Counts can change between atomic loads; no payload is inspected.
func (s *Service) Metrics(w io.Writer) {
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_inbox_records gauge")
	for i, state := range metricStates {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_inbox_records{state=%q} %d\n", state, s.metrics.states[i].Load())
	}
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_inbox_retained_records gauge\ntool_orchestrator_inbox_retained_records %d\n", s.metrics.retainedRecords.Load())
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_inbox_record_capacity gauge\ntool_orchestrator_inbox_record_capacity %d\n", s.config.Capacity)
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_inbox_reserved_bytes gauge\ntool_orchestrator_inbox_reserved_bytes %d\n", s.metrics.reservedBytes.Load())
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_inbox_byte_capacity gauge\ntool_orchestrator_inbox_byte_capacity %d\n", MaxJournalBytes)
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_inbox_capacity_denials_total counter\ntool_orchestrator_inbox_capacity_denials_total %d\n", s.metrics.capacityDenials.Load())
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_inbox_storage_failures_total counter\ntool_orchestrator_inbox_storage_failures_total %d\n", s.metrics.storageFailures.Load())
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_inbox_indeterminate_total counter\ntool_orchestrator_inbox_indeterminate_total %d\n", s.metrics.indeterminate.Load())
}
