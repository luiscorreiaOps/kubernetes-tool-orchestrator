package pulse

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func viewRegistry(t *testing.T) (*Registry, *clock) {
	t.Helper()
	c := newClock()
	cfg := &Config{Enabled: true, Resources: []ResourceConfig{llm("primary"), llm("secondary"), llm("tertiary"), {ID: "docs", Kind: KindMCP, AcceptReports: true}, {ID: "wiki", Kind: KindMCP, AcceptReports: true}, {ID: "search", Kind: KindProvider, AcceptReports: true}},
		Groups: []GroupConfig{{ID: "chat", Members: []string{"primary", "secondary", "tertiary"}}, {ID: "mcp", Members: []string{"docs", "wiki"}}, {ID: "mixed", Members: []string{"docs", "primary"}}, {ID: "providers", Members: []string{"search"}}}}
	return build(t, cfg, Options{Now: c.now}), c
}

func report(t *testing.T, r *Registry, id string, outcome string, latencyMS int64, times int) {
	t.Helper()
	for range times {
		if _, e := r.Report(testReporter, []ReportSample{{ResourceID: id, Outcome: outcome, LatencyMS: latencyMS}}); e != nil {
			t.Fatal(e)
		}
	}
}

func recommend(t *testing.T, r *Registry, group string) Recommendation {
	t.Helper()
	view, e := r.Local(group)
	if e != nil {
		t.Fatal(e)
	}
	out, e := r.Recommend(view, group)
	if e != nil {
		t.Fatal(e)
	}
	return out
}

func picked(out Recommendation) string {
	if out.Recommended == nil {
		return ""
	}
	return *out.Recommended + "/" + out.Reason
}

func TestRecommend(t *testing.T) {
	r, _ := viewRegistry(t)
	if got := picked(recommend(t, r, "chat")); got != "primary/"+RecommendUnverified {
		t.Fatal(got)
	}
	report(t, r, "secondary", "ok", 10, 1)
	if got := picked(recommend(t, r, "chat")); got != "secondary/"+RecommendOperational {
		t.Fatal(got)
	}
	report(t, r, "primary", "ok", 10, 1)
	if got := picked(recommend(t, r, "chat")); got != "primary/"+RecommendOperational {
		t.Fatal(got)
	}
	report(t, r, "primary", "ok", 7000, 1)
	report(t, r, "secondary", "error", 10, 1)
	report(t, r, "tertiary", "ok", 9000, 1)
	if got := picked(recommend(t, r, "chat")); got != "primary/"+RecommendDegraded {
		t.Fatal("lowest error rate", got)
	}
	report(t, r, "primary", "ok", 9500, 1)
	if got := picked(recommend(t, r, "chat")); got != "tertiary/"+RecommendDegraded {
		t.Fatal("same error rate, lower latency", got)
	}
	for _, id := range []string{"primary", "secondary", "tertiary"} {
		report(t, r, id, "unavailable", 1, 3)
	}
	out := recommend(t, r, "chat")
	if out.Recommended != nil || out.Reason != RecommendNone || len(out.Members) != 3 {
		t.Fatal(out)
	}
	if _, e := r.Recommend(View{}, "missing"); e == nil {
		t.Fatal("unknown group")
	}
}

func TestLocalSummarizeAndBrief(t *testing.T) {
	r, _ := viewRegistry(t)
	if _, e := r.Local("missing"); e == nil || e.(*Error).Code != codeNotFound {
		t.Fatal(e)
	}
	report(t, r, "docs", "ok", 5, 1)
	report(t, r, "search", "ok", 5, 1)
	view, _ := r.Local("")
	r.Summarize(&view)
	if view.MCP == nil || view.MCP.Summary != "1/2 MCP servers available" || len(view.Groups) != 4 {
		t.Fatal(view.MCP, view.Groups)
	}
	summaries := map[string]string{}
	for _, g := range view.Groups {
		summaries[g.ID] = g.Summary
	}
	if summaries["chat"] != "0/3 models available" || summaries["mixed"] != "1/2 resources available" || summaries["providers"] != "1/1 providers available" {
		t.Fatal(summaries)
	}
	only, _ := r.Local("chat")
	r.Summarize(&only)
	if only.MCP != nil || len(only.Groups) != 1 {
		t.Fatal("group view aggregates", only.Groups)
	}
	all, e := r.Brief(view, "", "")
	if e != nil || len(all.Resources) != len(view.Resources) || all.Recommendation != nil {
		t.Fatal(all, e)
	}
	one, e := r.Brief(view, "chat", "docs")
	if e != nil || len(one.Resources) != 1 || one.Recommendation == nil || one.Recommendation.Members != nil {
		t.Fatal(one, e)
	}
	if _, e = r.Brief(view, "", "missing"); e == nil {
		t.Fatal("unknown resource")
	}
	if _, e = r.Brief(view, "missing", ""); e == nil {
		t.Fatal("unknown group")
	}
}

func TestMerge(t *testing.T) {
	early, late := time.Unix(100, 0), time.Unix(200, 0)
	local := View{Replicas: 1, Resources: []Status{
		{ID: "a", State: StateOperational, Samples: 3, ErrorRate: 0, P95MS: 10, LastOK: &late, History: []Transition{{To: StateOperational, At: early}}, Transitions: 1, Replicas: 1},
		{ID: "b", State: StateUnknown, Replicas: 1},
	}}
	peer := View{Replicas: 1, Resources: []Status{
		{ID: "a", State: StateDegraded, Reason: ReasonErrorRate, Samples: 1, ErrorRate: 1, P95MS: 40, LastOK: &early, LastFailure: &late, History: []Transition{{From: StateOperational, To: StateDegraded, At: late, Reason: ReasonErrorRate}}, Transitions: 1, Replicas: 1},
		{ID: "b", State: StateUnknown, Replicas: 1}, {ID: "unknown-locally", State: StateOffline},
	}}
	merged := (&Registry{}).Merge(local, []View{peer})
	a, b := merged.Resources[0], merged.Resources[1]
	if merged.Replicas != 2 || a.State != StateDegraded || a.Samples != 4 || a.ErrorRate != 0.25 || a.P95MS != 40 || !a.LastOK.Equal(late) || a.LastFailure == nil {
		t.Fatal(a)
	}
	if a.LastChange.To != StateDegraded || a.Transitions != 2 || a.Replicas != 2 || b.ErrorRate != 0 || len(merged.Resources) != 2 {
		t.Fatal(a.LastChange, b)
	}
}

func TestMetrics(t *testing.T) {
	r, _ := viewRegistry(t)
	report(t, r, "primary", "ok", 1500, 1)
	var out bytes.Buffer
	r.WriteMetrics(&out)
	text := out.String()
	for _, line := range []string{`tool_orchestrator_pulse_state{resource="primary",state="operational"} 1`, `tool_orchestrator_pulse_state{resource="primary",state="unknown"} 0`, `tool_orchestrator_pulse_latency_p95_seconds{resource="primary"} 1.5`, `tool_orchestrator_pulse_transitions_total{resource="primary"} 1`, `tool_orchestrator_pulse_state{resource="orchestrator",state="unknown"} 1`, `tool_orchestrator_pulse_resource_info{resource="orchestrator",kind="orchestrator"} 1`, `tool_orchestrator_pulse_resource_info{resource="primary",kind="llm"} 1`} {
		if !strings.Contains(text, line+"\n") {
			t.Fatal(line, text)
		}
	}
}
