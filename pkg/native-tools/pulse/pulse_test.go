package pulse

import (
	"sync"
	"testing"
	"time"
)

type recorder struct {
	mu   sync.Mutex
	seen []Transition
}

func (r *recorder) observe(t Transition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, t)
}

func (r *recorder) last() Transition {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seen[len(r.seen)-1]
}

func stateRegistry(t *testing.T) (*Registry, *clock, *recorder) {
	t.Helper()
	c := newClock()
	cfg := &Config{Enabled: true, AutoTargets: true, Resources: []ResourceConfig{{ID: "model", Kind: KindLLM, AcceptReports: true, Thresholds: Thresholds{DegradedLatencyMS: 1000, OfflineAfterFailures: 3, ErrorRateDegraded: 0.5}}}}
	r := build(t, cfg, Options{Now: c.now, Targets: map[string]TargetInfo{"api": {Kind: KindHTTP}}})
	seen := &recorder{}
	r.SetObserver(seen.observe)
	return r, c, seen
}

func stateOf(t *testing.T, r *Registry, id string) Status {
	t.Helper()
	view, e := r.Local("")
	if e != nil {
		t.Fatal(e)
	}
	for _, status := range view.Resources {
		if status.ID == id {
			return status
		}
	}
	t.Fatal("missing", id)
	return Status{}
}

func expectState(t *testing.T, r *Registry, id string, state State, reason string) Status {
	t.Helper()
	status := stateOf(t, r, id)
	if status.State != state || status.Reason != reason {
		t.Fatalf("%s: got %s/%s, want %s/%s", id, status.State, status.Reason, state, reason)
	}
	return status
}

func TestOutcomeNames(t *testing.T) {
	for i, name := range outcomeNames {
		if o, ok := ParseOutcome(name); !ok || int(o) != i || o.String() != name {
			t.Fatal(name)
		}
	}
	if _, ok := ParseOutcome("maybe"); ok {
		t.Fatal("parsed unknown outcome")
	}
}

func TestStateTransitions(t *testing.T) {
	r, c, seen := stateRegistry(t)
	expectState(t, r, "model", StateUnknown, ReasonNoRecentSamples)
	r.RecordTarget("unbound", OutcomeError, 0)
	r.RecordTarget("api", OutcomeOK, 10*time.Millisecond)
	expectState(t, r, "target:api", StateOperational, ReasonHealthy)
	if last := seen.last(); last.Resource != "target:api" || last.From != StateUnknown || last.To != StateOperational {
		t.Fatal(last)
	}
	r.RecordTarget("api", OutcomeOK, 6*time.Second)
	expectState(t, r, "target:api", StateDegraded, ReasonLatency)
	c.add(DefaultWindow + time.Second)
	expectState(t, r, "target:api", StateUnknown, ReasonNoRecentSamples)
	for range 2 {
		r.RecordTarget("api", OutcomeError, time.Millisecond)
	}
	expectState(t, r, "target:api", StateDegraded, ReasonErrorRate)
	r.RecordTarget("api", OutcomeTimeout, 5*time.Second)
	status := expectState(t, r, "target:api", StateOffline, ReasonConsecutiveFailures)
	if status.ConsecutiveFailures != 3 || status.LastFailure == nil || status.LastOK == nil || status.LastChange == nil || status.LastChange.To != StateOffline {
		t.Fatal(status)
	}
	c.add(DefaultWindow + time.Second)
	expectState(t, r, "target:api", StateOffline, ReasonConsecutiveFailures)
	r.RecordTarget("api", OutcomeOK, time.Millisecond)
	status = expectState(t, r, "target:api", StateOperational, ReasonHealthy)
	if status.History[0].From != StateOffline || status.History[0].Resource != "" || status.Transitions != uint64(len(status.History)) {
		t.Fatal(status.History)
	}
}

func TestRateLimitedDegrades(t *testing.T) {
	r, _, _ := stateRegistry(t)
	r.RecordTarget("api", OutcomeOK, time.Millisecond)
	r.RecordTarget("api", OutcomeRateLimited, time.Millisecond)
	status := expectState(t, r, "target:api", StateDegraded, ReasonRateLimited)
	if status.RateLimitRate != 0.5 || status.ConsecutiveFailures != 0 || status.LastFailure == nil {
		t.Fatal(status)
	}
}

func TestRingAndHistoryAreBounded(t *testing.T) {
	r, c, _ := stateRegistry(t)
	for i := range MaxSamples + 10 {
		r.RecordTarget("api", OutcomeOK, time.Duration(i)*time.Microsecond)
	}
	if status := stateOf(t, r, "target:api"); status.Samples != MaxSamples {
		t.Fatal(status.Samples)
	}
	for range MaxHistory {
		c.add(DefaultWindow + time.Second)
		_, _ = r.Local("")
		r.RecordTarget("api", OutcomeOK, time.Millisecond)
	}
	status := stateOf(t, r, "target:api")
	if len(status.History) != MaxHistory || status.Transitions <= MaxHistory {
		t.Fatal(len(status.History), status.Transitions)
	}
}

func TestLaterSampleOrder(t *testing.T) {
	now := time.Now()
	if !later(now, now.Add(-time.Second)).Equal(now) || !later(now, now.Add(time.Second)).After(now) {
		t.Fatal("later")
	}
	if percentile(nil, 95) != 0 || rate(1, 0) != 0 {
		t.Fatal("empty statistics")
	}
}

func TestOrchestratorResource(t *testing.T) {
	r, _, _ := stateRegistry(t)
	expectState(t, r, OrchestratorID, StateUnknown, ReasonNotAttached)
	cases := []struct {
		saturation Saturation
		state      State
		reason     string
	}{
		{Saturation{Active: 1, Capacity: 8, Admitted: 1, QueueCapacity: 64}, StateOperational, ReasonCapacityAvailable},
		{Saturation{Active: 8, Capacity: 8, Admitted: 8, QueueCapacity: 64}, StateDegraded, ReasonSaturated},
		{Saturation{Active: 8, Capacity: 8, Admitted: 60, QueueCapacity: 64}, StateDegraded, ReasonQueuePressure},
		{Saturation{Closed: true}, StateOffline, ReasonClosed},
	}
	for _, tc := range cases {
		r.SetSaturation(func() Saturation { return tc.saturation })
		expectState(t, r, OrchestratorID, tc.state, tc.reason)
	}
}

func TestSetTools(t *testing.T) {
	r, _, _ := stateRegistry(t)
	res := r.byID["model"]
	res.expectedTools = []string{"search", "fetch"}
	r.setTools(res, MCPToolList{Names: []string{"search"}})
	r.record(res, sample{at: r.now(), outcome: OutcomeOK})
	status := expectState(t, r, "model", StateDegraded, ReasonMissingTools)
	if *status.ToolsAvailable != 1 || len(status.MissingTools) != 1 || status.MissingTools[0] != "fetch" {
		t.Fatal(status)
	}
	r.setTools(res, MCPToolList{Names: []string{"search", "fetch"}})
	expectState(t, r, "model", StateOperational, ReasonHealthy)
}
