package inbox

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func exposition(s *Service) string {
	var output strings.Builder
	s.Metrics(&output)
	return output.String()
}

func assertMetric(t *testing.T, output, sample string, value int64) {
	t.Helper()
	if !strings.Contains(output, fmt.Sprintf("\n%s %d\n", sample, value)) {
		t.Fatal("metric mismatch", sample, value, output)
	}
}

func TestInboxMetricsTrackCompletionCapacityAndExpiry(t *testing.T) {
	s, _, _ := serviceFixture(t, nil)
	s.config.Capacity = 1
	record, status := s.reserve(t.Context(), owner, runtimeKey("a"), invocation)
	if status != 200 {
		t.Fatal(status)
	}
	output := exposition(s)
	assertMetric(t, output, `tool_orchestrator_inbox_records{state="pending"}`, 1)
	assertMetric(t, output, "tool_orchestrator_inbox_reserved_bytes", int64(s.reservedBytes))
	assertMetric(t, output, "tool_orchestrator_inbox_record_capacity", 1)
	if _, status = s.reserve(t.Context(), owner, runtimeKey("b"), invocation); status != 429 {
		t.Fatal("capacity was not rejected", status)
	}
	if record, status = s.execute(t.Context(), record); status != 200 {
		t.Fatal(status)
	}
	output = exposition(s)
	assertMetric(t, output, `tool_orchestrator_inbox_records{state="pending"}`, 0)
	assertMetric(t, output, `tool_orchestrator_inbox_records{state="completed"}`, 1)
	assertMetric(t, output, "tool_orchestrator_inbox_capacity_denials_total", 1)
	assertMetric(t, output, "tool_orchestrator_inbox_retained_records", 1)
	if s.metrics.reservedBytes.Load() >= orchestrator.MaxResultBytes {
		t.Fatal("completion did not release reserved result headroom")
	}
	s.clock = func() time.Time { return record.Expires.Add(time.Second) }
	if err := s.expire(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertMetric(t, exposition(s), `tool_orchestrator_inbox_records{state="expired"}`, 1)
	s.clock = func() time.Time { return record.Expires.Add(61 * time.Second) }
	if err := s.expire(t.Context()); err != nil {
		t.Fatal(err)
	}
	output = exposition(s)
	assertMetric(t, output, "tool_orchestrator_inbox_retained_records", 0)
	assertMetric(t, output, "tool_orchestrator_inbox_reserved_bytes", 0)
	assertMetric(t, output, `tool_orchestrator_inbox_records{state="expired"}`, 0)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	assertMetric(t, exposition(s), "tool_orchestrator_inbox_reserved_bytes", 0)
}

func TestInboxMetricsTrackUncertainCompletionAndStorageFailure(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	record, status := s.reserve(t.Context(), owner, runtimeKey("a"), invocation)
	if status != 200 {
		t.Fatal(status)
	}
	journal.failAt = 4 // pending, leased, running, then failed completion commit.
	record, status = s.execute(t.Context(), record)
	if status != 503 || record.State != "indeterminate" {
		t.Fatal(record.State, status)
	}
	output := exposition(s)
	assertMetric(t, output, `tool_orchestrator_inbox_records{state="indeterminate"}`, 1)
	assertMetric(t, output, `tool_orchestrator_inbox_records{state="running"}`, 0)
	assertMetric(t, output, "tool_orchestrator_inbox_indeterminate_total", 1)
	assertMetric(t, output, "tool_orchestrator_inbox_storage_failures_total", 1)
	if s.metrics.reservedBytes.Load() < orchestrator.MaxResultBytes {
		t.Fatal("uncertain completion released the durable checkpoint's byte reserve")
	}
	s.trackRecord(record)
	assertMetric(t, exposition(s), "tool_orchestrator_inbox_indeterminate_total", 1)
	journal.deleteErr = true
	s.clock = func() time.Time { return record.Expires.Add(61 * time.Second) }
	if err := s.expire(t.Context()); err == nil {
		t.Fatal("storage deletion failure hidden")
	}
	assertMetric(t, exposition(s), "tool_orchestrator_inbox_storage_failures_total", 2)
}

func TestInboxMetricsRecoverCurrentStatesAndResetCounters(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	record, status := s.reserve(t.Context(), owner, runtimeKey("a"), invocation)
	if status != 200 {
		t.Fatal(status)
	}
	record.State = "running"
	if err := s.save(t.Context(), record); err != nil {
		t.Fatal(err)
	}
	recovered, err := New(s.core, journal, s.config)
	if err != nil {
		t.Fatal(err)
	}
	output := exposition(recovered)
	assertMetric(t, output, `tool_orchestrator_inbox_records{state="indeterminate"}`, 1)
	assertMetric(t, output, "tool_orchestrator_inbox_indeterminate_total", 0)
	assertMetric(t, output, "tool_orchestrator_inbox_storage_failures_total", 0)
	assertMetric(t, output, "tool_orchestrator_inbox_retained_records", 1)
	for i, state := range metricStates {
		entry := record
		entry.ID = fmt.Sprintf("%064x", i+1)
		entry.State = state
		entry.Result = json.RawMessage(`{"private":"not exported"}`)
		recovered.trackRecord(entry)
	}
	output = exposition(recovered)
	for _, value := range []string{"tenant_id", "actor_id", "agent_id", "session_id", "echo", "hello", "not exported", record.ID} {
		if strings.Contains(output, value) {
			t.Fatal("payload or identifier leaked into metrics", value)
		}
	}
}

// Counters are process-local transitions: a receipt that was already
// indeterminate in the journal is not counted again on every restart.
func TestInboxIndeterminateCounterIgnoresRecoveredRecords(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	record, status := s.reserve(t.Context(), owner, runtimeKey("a"), invocation)
	if status != 200 {
		t.Fatal(status)
	}
	record.State = "indeterminate"
	if err := s.save(t.Context(), record); err != nil {
		t.Fatal(err)
	}
	assertMetric(t, exposition(s), "tool_orchestrator_inbox_indeterminate_total", 1)
	for range 2 {
		recovered, err := New(s.core, journal, s.config)
		if err != nil {
			t.Fatal(err)
		}
		output := exposition(recovered)
		assertMetric(t, output, `tool_orchestrator_inbox_records{state="indeterminate"}`, 1)
		assertMetric(t, output, "tool_orchestrator_inbox_indeterminate_total", 0)
	}
}

func TestInboxScrapesDoNotWaitForJournalLock(t *testing.T) {
	s, _, _ := serviceFixture(t, nil)
	s.mu.Lock()
	defer s.mu.Unlock()
	done := make(chan struct{})
	go func() {
		var group sync.WaitGroup
		for range 16 {
			group.Go(func() { _ = exposition(s) })
		}
		group.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("metrics waited for a service/journal lock")
	}
}

func TestInboxMetricsStateAccountingDuringConcurrentCalls(t *testing.T) {
	s, _, _ := serviceFixture(t, func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	})
	var group sync.WaitGroup
	for i := range 8 {
		group.Go(func() {
			record, status := s.reserve(t.Context(), owner, runtimeKey(string(rune('a'+i))), invocation)
			if status == 200 {
				_, _ = s.execute(t.Context(), record)
			}
		})
		group.Go(func() { _ = exposition(s) })
	}
	group.Wait()
	assertMetric(t, exposition(s), "tool_orchestrator_inbox_retained_records", int64(len(s.records)))
}
