package pulse

import (
	"testing"
	"time"
)

func TestReportValidation(t *testing.T) {
	r, c := viewRegistry(t)
	r.byID["tertiary"].acceptReports = false
	old, future := c.now().Add(-DefaultWindow-time.Second), c.now().Add(MaxFutureSkew+time.Second)
	cases := []struct {
		samples []ReportSample
		code    string
	}{
		{nil, codeInvalid}, {make([]ReportSample, MaxReportSamples+1), codeInvalid},
		{[]ReportSample{{ResourceID: "missing", Outcome: "ok"}}, codeInvalid}, {[]ReportSample{{ResourceID: OrchestratorID, Outcome: "ok"}}, codeInvalid},
		{[]ReportSample{{ResourceID: "tertiary", Outcome: "ok"}}, codeForbidden}, {[]ReportSample{{ResourceID: "primary", Outcome: "maybe"}}, codeInvalid},
		{[]ReportSample{{ResourceID: "primary", Outcome: "ok", LatencyMS: -1}}, codeInvalid}, {[]ReportSample{{ResourceID: "primary", Outcome: "ok", LatencyMS: 600001}}, codeInvalid},
		{[]ReportSample{{ResourceID: "primary", Outcome: "ok", ObservedAt: &old}}, codeInvalid}, {[]ReportSample{{ResourceID: "primary", Outcome: "ok", ObservedAt: &future}}, codeInvalid},
		{[]ReportSample{{ResourceID: "primary", Outcome: "ok"}, {ResourceID: "missing", Outcome: "ok"}}, codeInvalid},
	}
	for i, tc := range cases {
		if n, e := r.Report(testReporter, tc.samples); n != 0 || e == nil || e.(*Error).Code != tc.code || e.Error() == "" {
			t.Fatal(i, n, e)
		}
	}
	if r.byID["primary"].count != 0 {
		t.Fatal("a rejected report recorded samples")
	}
	past := c.now().Add(-time.Minute)
	if n, e := r.Report(testReporter, []ReportSample{{ResourceID: "primary", Outcome: "timeout", LatencyMS: 30000, ObservedAt: &past}, {ResourceID: "secondary", Outcome: "ok"}}); n != 2 || e != nil {
		t.Fatal(n, e)
	}
}

var testReporter = Reporter{Tenant: "tenant-a", Actor: "actor-a"}

func fullBatch(id string) []ReportSample {
	batch := make([]ReportSample, MaxReportSamples)
	for i := range batch {
		batch[i] = ReportSample{ResourceID: id, Outcome: "ok"}
	}
	return batch
}

func TestReportRateBoundPerActor(t *testing.T) {
	r, c := viewRegistry(t)
	batch := fullBatch("primary")
	for range DefaultActorReportBurst / MaxReportSamples {
		if _, e := r.Report(testReporter, batch); e != nil {
			t.Fatal(e)
		}
	}
	_, e := r.Report(testReporter, batch)
	if limited, ok := e.(*Error); !ok || limited.Code != codeOverload || limited.RetryAfter != time.Second {
		t.Fatal("per-actor bound", e)
	}
	other := Reporter{Tenant: "tenant-a", Actor: "actor-b"}
	if _, e := r.Report(other, batch); e != nil {
		t.Fatal("one actor exhausting its bucket blocked another", e)
	}
	c.add(time.Second)
	if _, e := r.Report(testReporter, batch); e != nil {
		t.Fatal("refill", e)
	}
}

func TestReportRateBoundPerReplica(t *testing.T) {
	r, _ := viewRegistry(t)
	batch := fullBatch("primary")
	for i := range GlobalReportBurst / MaxReportSamples {
		if _, e := r.Report(Reporter{Tenant: "t", Actor: string(rune('a' + i))}, batch); e != nil {
			t.Fatal(i, e)
		}
	}
	_, e := r.Report(Reporter{Tenant: "t", Actor: "fresh"}, batch)
	if limited, ok := e.(*Error); !ok || limited.Code != codeOverload || limited.RetryAfter != 250*time.Millisecond {
		t.Fatal("replica bound", e)
	}
}

func TestReportTenantAllowList(t *testing.T) {
	resource := llm("scoped")
	resource.AcceptReportsFrom = []string{"tenant-a"}
	r := build(t, &Config{Enabled: true, Resources: []ResourceConfig{resource}, ReportLimits: ReportLimits{PerActorSamplesPerSecond: 1, PerActorBurst: MaxReportSamples}}, Options{})
	sample := []ReportSample{{ResourceID: "scoped", Outcome: "ok"}}
	if _, e := r.Report(Reporter{Tenant: "tenant-b", Actor: "actor-a"}, sample); e == nil || e.(*Error).Code != codeForbidden {
		t.Fatal("an unlisted tenant reported", e)
	}
	if n, e := r.Report(testReporter, sample); n != 1 || e != nil {
		t.Fatal(n, e)
	}
}

func TestReportLimitsAndAllowListValidation(t *testing.T) {
	long := string(make([]byte, MaxNameBytes+1))
	tooMany := make([]string, MaxReportTenants+1)
	for i := range tooMany {
		tooMany[i] = string(rune('a'+i%26)) + string(rune('a'+i/26))
	}
	cases := []*Config{
		{Enabled: true, ReportLimits: ReportLimits{PerActorSamplesPerSecond: GlobalReportRate + 1}},
		{Enabled: true, ReportLimits: ReportLimits{PerActorSamplesPerSecond: -1}},
		{Enabled: true, ReportLimits: ReportLimits{PerActorBurst: MaxReportSamples - 1}},
		{Enabled: true, ReportLimits: ReportLimits{PerActorBurst: GlobalReportBurst + 1}},
		{Enabled: true, Resources: []ResourceConfig{{ID: "a", Kind: KindLLM, AcceptReportsFrom: []string{"t"}}}},
		{Enabled: true, Resources: []ResourceConfig{{ID: "a", Kind: KindLLM, AcceptReports: true, AcceptReportsFrom: tooMany}}},
		{Enabled: true, Resources: []ResourceConfig{{ID: "a", Kind: KindLLM, AcceptReports: true, AcceptReportsFrom: []string{""}}}},
		{Enabled: true, Resources: []ResourceConfig{{ID: "a", Kind: KindLLM, AcceptReports: true, AcceptReportsFrom: []string{long}}}},
		{Enabled: true, Resources: []ResourceConfig{{ID: "a", Kind: KindLLM, AcceptReports: true, AcceptReportsFrom: []string{"t\n"}}}},
		{Enabled: true, Resources: []ResourceConfig{{ID: "a", Kind: KindLLM, AcceptReports: true, AcceptReportsFrom: []string{"t", "t"}}}},
	}
	for i, c := range cases {
		if _, e := New(c, Options{}); e == nil {
			t.Fatal(i, "accepted an invalid report configuration")
		}
	}
}
