package pulse

import (
	"slices"
	"time"
)

// Reporter is the verified identity that sends a report.
type Reporter struct {
	Tenant string
	Actor  string
}

func (r Reporter) key() string { return r.Tenant + "\x00" + r.Actor }

func overloaded(message string, wait time.Duration) error {
	return &Error{Code: codeOverload, Message: message, RetryAfter: wait}
}

// ReportSample is one outcome observed by the runtime, for example after a
// model call.
type ReportSample struct {
	ResourceID string     `json:"resource_id"`
	Outcome    string     `json:"outcome"`
	LatencyMS  int64      `json:"latency_ms"`
	ObservedAt *time.Time `json:"observed_at,omitempty"`
}

// Report validates every sample first and records them only when all are
// valid. Only configured resources with accept_reports take reports, and only
// from listed tenants when accept_reports_from is set. Samples count against
// the reporter's own bucket first, then the bucket every caller of this
// replica shares, so one actor cannot use up the shared rate alone.
func (r *Registry) Report(from Reporter, samples []ReportSample) (int, error) {
	if len(samples) == 0 || len(samples) > MaxReportSamples {
		return 0, &Error{Code: codeInvalid, Message: "a report holds 1..32 samples"}
	}
	now := r.now()
	accepted := make([]*resource, len(samples))
	values := make([]sample, len(samples))
	for i, in := range samples {
		res, value, e := r.reportSample(from, in, now)
		if e != nil {
			return 0, e
		}
		accepted[i], values[i] = res, value
	}
	if wait := r.actors.Take(from.key(), float64(len(samples))); wait > 0 {
		return 0, overloaded("pulse report rate exceeded for this actor", wait)
	}
	if wait := r.reports.Take("", float64(len(samples))); wait > 0 {
		return 0, overloaded("pulse report rate exceeded on this replica", wait)
	}
	for i, res := range accepted {
		r.record(res, values[i])
	}
	return len(samples), nil
}

func (r *Registry) reportSample(from Reporter, in ReportSample, now time.Time) (*resource, sample, error) {
	res := r.byID[in.ResourceID]
	if res == nil || res.evaluate != nil {
		return nil, sample{}, &Error{Code: codeInvalid, Message: "unknown pulse resource in report"}
	}
	if !res.acceptReports || (len(res.reporters) > 0 && !slices.Contains(res.reporters, from.Tenant)) {
		return nil, sample{}, &Error{Code: codeForbidden, Message: "pulse resource does not accept reports from this caller"}
	}
	outcome, ok := ParseOutcome(in.Outcome)
	// Compare in milliseconds before converting so a huge value cannot overflow
	// time.Duration into a small or negative latency.
	if !ok || in.LatencyMS < 0 || in.LatencyMS > MaxReportLatency.Milliseconds() {
		return nil, sample{}, &Error{Code: codeInvalid, Message: "report outcome or latency_ms is invalid"}
	}
	latency := time.Duration(in.LatencyMS) * time.Millisecond
	at := now
	if in.ObservedAt != nil {
		at = *in.ObservedAt
	}
	if at.Before(now.Add(-res.window)) || at.After(now.Add(MaxFutureSkew)) {
		return nil, sample{}, &Error{Code: codeInvalid, Message: "report observed_at is outside the window"}
	}
	return res, sample{at: at, latency: latency, outcome: outcome}, nil
}
