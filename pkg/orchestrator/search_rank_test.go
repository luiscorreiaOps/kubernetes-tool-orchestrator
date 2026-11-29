package orchestrator

import (
	"context"
	"testing"
	"time"
)

func TestSearchRanksReliableToolsFirstWhenEnabled(t *testing.T) {
	flaky := Entry{ID: "a-flaky", Name: "report", Description: "Monthly report", Version: "1"}
	steady := Entry{ID: "b-steady", Name: "report", Description: "Monthly report", Version: "1"}
	registry := &fakeRegistry{
		bindings: func() (AgentBindings, error) {
			return AgentBindings{"1", []Binding{{flaky.ID, "report"}, {steady.ID, "report"}}}, nil
		},
		metadata: func() ([]Entry, error) { return []Entry{flaky, steady}, nil },
		definition: func(id string) (Definition, error) {
			d := definition
			d.Entry = map[string]Entry{flaky.ID: flaky, steady.ID: steady}[id]
			d.RemoteName = "report"
			return d, nil
		},
	}
	search := func(rank bool) string {
		c := fixture(t, registry, func(o *Options) { o.RankByOutcomes = rank })
		for range 3 {
			c.toolMetrics.record(AuditID(flaky.ID), "worker", "1", "execution_failed", time.Millisecond)
		}
		c.toolMetrics.record(AuditID(flaky.ID), "worker", "1", codeInvalidArguments, time.Millisecond)
		c.toolMetrics.record(AuditID(steady.ID), "worker", "1", "ok", time.Millisecond)
		found, e := c.Search(context.Background(), subject, "monthly report", 2)
		if e != nil || len(found) != 2 {
			t.Fatal(found, e)
		}
		return found[0].ID
	}
	if first := search(false); first != flaky.ID {
		t.Fatal("text-only ranking changed", first)
	}
	if first := search(true); first != steady.ID {
		t.Fatal("unreliable tool ranked first", first)
	}
}

func TestReliabilityIgnoresCallerMistakes(t *testing.T) {
	m := newToolMetrics()
	if m.reliability("never-run") != 1 {
		t.Fatal("unknown tool penalized")
	}
	for range 10 {
		m.record("t", "w", "1", codeInvalidArguments, time.Millisecond)
		m.record("t", "w", "1", codeForbidden, time.Millisecond)
	}
	if m.reliability("t") != 1 {
		t.Fatal("caller mistakes lowered reliability", m.reliability("t"))
	}
	m.record("t", "w", "1", codeTimeout, time.Millisecond)
	m.record("t", "w", "1", codeUnavailable, time.Millisecond)
	if r := m.reliability("t"); r >= 1 || r < 0.5 {
		t.Fatal(r)
	}
}
