package pulse

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestFunctionalErrorsAreReportedWithoutChangingHealthByDefault(t *testing.T) {
	r, _, _ := stateRegistry(t)
	for range 10 {
		r.RecordTarget("api", OutcomeToolError, time.Millisecond)
	}
	status := expectState(t, r, "target:api", StateOperational, ReasonHealthy)
	if status.FunctionalErrorRate != 1 || status.ErrorRate != 0 || status.ConsecutiveFailures != 0 || status.LastOK == nil {
		t.Fatal(status)
	}
	brief := brief(status)
	if brief.FunctionalRate != 1 {
		t.Fatal(brief)
	}
}

func TestFunctionalErrorThresholdDegrades(t *testing.T) {
	c := newClock()
	cfg := &Config{Enabled: true, Resources: []ResourceConfig{{ID: "search-tool", Kind: KindTool, AcceptReports: true, Thresholds: Thresholds{FunctionalErrorRateDegraded: 0.5}}}}
	r := build(t, cfg, Options{Now: c.now})
	from := Reporter{Tenant: "t", Actor: "a"}
	if _, e := r.Report(from, []ReportSample{{ResourceID: "search-tool", Outcome: "ok", LatencyMS: 1}, {ResourceID: "search-tool", Outcome: "tool_error", LatencyMS: 1}}); e != nil {
		t.Fatal(e)
	}
	expectState(t, r, "search-tool", StateDegraded, ReasonFunctionalErrors)
	if validateThresholds("x", Thresholds{FunctionalErrorRateDegraded: 1.5}) == nil || validateThresholds("x", Thresholds{FunctionalErrorRateDegraded: -0.1}) == nil {
		t.Fatal("functional threshold above 1 accepted")
	}
}

func TestReportedUsageAccumulatesAndIsBounded(t *testing.T) {
	r, _, _ := stateRegistry(t)
	from := Reporter{Tenant: "t", Actor: "a"}
	if _, e := r.Report(from, []ReportSample{{ResourceID: "model", Outcome: "ok", LatencyMS: 900, InputTokens: 1200, OutputTokens: 300, CostMicros: 4500}, {ResourceID: "model", Outcome: "ok", LatencyMS: 800, InputTokens: 10}}); e != nil {
		t.Fatal(e)
	}
	status := stateOf(t, r, "model")
	if status.Usage == nil || *status.Usage != (Usage{InputTokens: 1210, OutputTokens: 300, CostMicros: 4500}) {
		t.Fatal(status.Usage)
	}
	for _, sample := range []ReportSample{{InputTokens: -1}, {OutputTokens: MaxReportTokens + 1}, {CostMicros: MaxReportCostMicros + 1}} {
		sample.ResourceID, sample.Outcome, sample.LatencyMS = "model", "ok", 1
		if _, e := r.Report(from, []ReportSample{sample}); e == nil {
			t.Fatal("invalid usage accepted", sample)
		}
	}
	var out bytes.Buffer
	r.WriteMetrics(&out)
	for _, want := range []string{`tool_orchestrator_pulse_reported_tokens_total{resource="model",direction="input"} 1210`, `tool_orchestrator_pulse_reported_cost_micros_total{resource="model"} 4500`, `tool_orchestrator_pulse_functional_error_rate{resource="model"} 0`} {
		if !strings.Contains(out.String(), want) {
			t.Fatal("missing", want)
		}
	}
}

func TestProbeCauseIsKeptAndValidated(t *testing.T) {
	r, _, _ := stateRegistry(t)
	res := r.byID["model"]
	r.record(res, sample{at: r.now(), outcome: OutcomeUnavailable, cause: CauseTLS})
	r.record(res, sample{at: r.now(), outcome: OutcomeOK})
	if status := stateOf(t, r, "model"); status.LastFailureCause != CauseTLS {
		t.Fatal("cause lost after recovery", status.LastFailureCause)
	}
	for cause, valid := range map[string]bool{CauseProxy: true, "http_503": true, "http_99": false, "http_abc": false, "free text": false, "": false} {
		if validCause(cause) != valid {
			t.Fatal(cause)
		}
	}
}

func TestPeerMergeOfUsageFunctionalRateAndCause(t *testing.T) {
	r, _, _ := stateRegistry(t)
	own := stateOf(t, r, "model")
	earlier, later := time.Unix(100, 0), time.Unix(200, 0)
	peer := r.peerStatus(own, Status{Samples: 10, FunctionalErrorRate: 3, LastFailureCause: "free text", Usage: &Usage{InputTokens: 5}})
	if peer.FunctionalErrorRate != 1 || peer.LastFailureCause != "" || peer.Usage.InputTokens != 5 {
		t.Fatal(peer)
	}
	a := Status{Samples: 10, FunctionalErrorRate: 0.2, LastFailure: &earlier, LastFailureCause: CauseTimeout, Usage: &Usage{InputTokens: 1, OutputTokens: 2, CostMicros: 3}}
	b := Status{Samples: 30, FunctionalErrorRate: 0.6, LastFailure: &later, LastFailureCause: "http_502", Usage: &Usage{InputTokens: 10, OutputTokens: 20, CostMicros: 30}}
	merged := mergeStatus(a, b)
	if merged.FunctionalErrorRate != 0.5 || merged.LastFailureCause != "http_502" || *merged.Usage != (Usage{11, 22, 33}) {
		t.Fatal(merged)
	}
	if merged = mergeStatus(b, a); merged.LastFailureCause != "http_502" {
		t.Fatal("older cause replaced the newer one", merged.LastFailureCause)
	}
	if addUsage(nil, b.Usage) != b.Usage || addUsage(a.Usage, nil) != a.Usage || addUsage(nil, nil) != nil {
		t.Fatal("nil usage merge")
	}
}

func TestProbeRequestBuildFailureCause(t *testing.T) {
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeHTTP, URL: "https://example.com"}, nil)
	job.cfg.URL = "https://example.com/\x7f"
	if got := r.prober.http(t.Context(), job.cfg); got != (probeResult{OutcomeError, CauseRequest}) {
		t.Fatal(got)
	}
	own := stateOf(t, r, job.res.id)
	if peer := r.peerStatus(own, Status{LastFailureCause: "http_504"}); peer.LastFailureCause != "http_504" {
		t.Fatal("valid peer cause dropped", peer.LastFailureCause)
	}
}
