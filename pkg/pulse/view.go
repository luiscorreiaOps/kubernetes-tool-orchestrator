package pulse

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Status is the public view of one resource. It never contains URLs, headers,
// file paths, or report contents.
type Status struct {
	ID                  string    `json:"id"`
	Kind                string    `json:"kind"`
	Name                string    `json:"name"`
	Groups              []string  `json:"groups,omitempty"`
	Probe               string    `json:"probe,omitempty"`
	State               State     `json:"state"`
	Reason              string    `json:"reason"`
	StateSince          time.Time `json:"state_since"`
	Samples             int       `json:"samples"`
	ErrorRate           float64   `json:"error_rate"`
	RateLimitRate       float64   `json:"rate_limit_rate"`
	FunctionalErrorRate float64   `json:"functional_error_rate"`
	LastFailureCause    string    `json:"last_failure_cause,omitempty"`
	Usage               *Usage    `json:"usage,omitempty"`
	P50MS               int64     `json:"p50_ms"`
	P95MS               int64     `json:"p95_ms"`
	// LatencyBuckets counts window samples per LatencyBuckets bound (the last
	// entry is above every bound); merged views compute percentiles from it.
	LatencyBuckets      []int        `json:"latency_buckets,omitempty"`
	ConsecutiveFailures int          `json:"consecutive_failures"`
	LastOK              *time.Time   `json:"last_ok,omitempty"`
	LastFailure         *time.Time   `json:"last_failure,omitempty"`
	ToolsAvailable      *int         `json:"tools_available,omitempty"`
	MissingTools        []string     `json:"missing_tools,omitempty"`
	ListTruncated       bool         `json:"list_truncated,omitempty"`
	LastChange          *Transition  `json:"last_change,omitempty"`
	History             []Transition `json:"history,omitempty"`
	Transitions         uint64       `json:"transitions"`
	Replicas            int          `json:"replicas"`
}

// GroupStatus summarizes the members of a group.
type GroupStatus struct {
	ID        string   `json:"id"`
	Members   []string `json:"members"`
	Available int      `json:"available"`
	Total     int      `json:"total"`
	Summary   string   `json:"summary"`
}

// Aggregate counts available resources of one kind.
type Aggregate struct {
	Available int    `json:"available"`
	Total     int    `json:"total"`
	Summary   string `json:"summary"`
}

// View is the state of every selected resource, possibly merged from replicas.
type View struct {
	GeneratedAt time.Time     `json:"generated_at"`
	Partial     bool          `json:"partial"`
	Replicas    int           `json:"replicas"`
	Resources   []Status      `json:"resources"`
	Groups      []GroupStatus `json:"groups,omitempty"`
	MCP         *Aggregate    `json:"mcp,omitempty"`
}

// Error is a controlled failure with a code shared with the service API.
type Error struct {
	Code    string
	Message string
	// RetryAfter is set on a rate-limited report: the wait before it can pass.
	RetryAfter time.Duration
}

func (e *Error) Error() string { return e.Message }

const (
	codeInvalid   = "invalid_arguments"
	codeNotFound  = "not_found"
	codeForbidden = "forbidden"
	codeOverload  = "overloaded"
)

func unknownGroup() error { return &Error{Code: codeNotFound, Message: "unknown pulse group"} }

// Local returns this replica's view, optionally limited to one group.
func (r *Registry) Local(groupID string) (View, error) {
	selected := r.order
	if groupID != "" {
		g := r.groupByID[groupID]
		if g == nil {
			return View{}, unknownGroup()
		}
		selected = g.members
	}
	now := r.now()
	view := View{GeneratedAt: now.UTC(), Replicas: 1, Resources: make([]Status, 0, len(selected))}
	for _, res := range selected {
		view.Resources = append(view.Resources, r.status(res, now))
	}
	return view, nil
}

func (r *Registry) status(res *resource, now time.Time) Status {
	res.mu.Lock()
	transition, changed := res.evaluateLocked(now)
	st := res.stats(now)
	out := Status{ID: res.id, Kind: res.kind, Name: res.name, Groups: slices.Clone(res.groups), Probe: res.probeType, State: res.state, Reason: res.reason, StateSince: res.since.UTC(),
		Samples: st.samples, ErrorRate: rate(st.failures, st.samples), RateLimitRate: rate(st.limited, st.samples), FunctionalErrorRate: rate(st.functional, st.samples), P50MS: st.p50.Milliseconds(), P95MS: st.p95.Milliseconds(), LatencyBuckets: st.buckets[:],
		ConsecutiveFailures: res.consecutive, LastOK: timePointer(res.lastOK), LastFailure: timePointer(res.lastFailure), LastFailureCause: res.failureCause, History: res.historyLocked(), Transitions: res.transitions, Replicas: 1}
	if res.usage != (Usage{}) {
		usage := res.usage
		out.Usage = &usage
	}
	if res.toolsKnown {
		count := res.toolsCount
		out.ToolsAvailable, out.MissingTools, out.ListTruncated = &count, slices.Clone(res.missingTools), res.truncated
	}
	res.mu.Unlock()
	r.emit(transition, changed)
	out.LastChange = lastChange(out.History)
	return out
}

func timePointer(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	utc := t.UTC()
	return &utc
}

func lastChange(history []Transition) *Transition {
	if len(history) == 0 {
		return nil
	}
	last := history[0]
	return &last
}

var stateRank = map[State]int{StateUnknown: 0, StateOperational: 1, StateDegraded: 2, StateOffline: 3}

// Merge combines this replica's view with peer views. The merged state is the
// most severe known state reported by any replica (unknown counts only when
// every replica is unknown). Rates are weighted by samples; latency is the
// maximum; history is the newest transitions across replicas.
//
// Peer answers are untrusted input: each answering peer counts as one replica,
// only resources this replica knows are merged, each at most once per peer,
// identity fields always come from the local configuration, unknown states and
// reason codes are dropped, numbers are clamped, and missing tools are kept
// only when they are configured expected tools.
func (r *Registry) Merge(local View, peers []View) View {
	index := map[string]int{}
	for i, status := range local.Resources {
		index[status.ID] = i
	}
	for _, peer := range peers {
		local.Replicas++
		merged := map[string]bool{}
		for _, status := range peer.Resources {
			i, ok := index[status.ID]
			if !ok || merged[status.ID] {
				continue
			}
			merged[status.ID] = true
			local.Resources[i] = mergeStatus(local.Resources[i], r.peerStatus(local.Resources[i], status))
		}
	}
	return local
}

var reasons = []string{ReasonHealthy, ReasonNoRecentSamples, ReasonConsecutiveFailures, ReasonErrorRate, ReasonFunctionalErrors, ReasonRateLimited, ReasonLatency, ReasonMissingTools, ReasonToolsListTooLarge,
	ReasonCapacityAvailable, ReasonSaturated, ReasonQueuePressure, ReasonClosed, ReasonNotAttached}

func validState(s State) bool { return slices.Contains(States, s) }

// validCause accepts only the controlled probe cause vocabulary.
func validCause(cause string) bool {
	if slices.Contains(probeCauses, cause) {
		return true
	}
	code, e := strconv.Atoi(strings.TrimPrefix(cause, "http_"))
	return strings.HasPrefix(cause, "http_") && e == nil && code >= 100 && code <= 599
}

// addUsage sums usage across replicas; nil means nothing was reported.
func addUsage(a, b *Usage) *Usage {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &Usage{InputTokens: a.InputTokens + b.InputTokens, OutputTokens: a.OutputTokens + b.OutputTokens, CostMicros: a.CostMicros + b.CostMicros}
}

func validTransition(t Transition) bool {
	return validState(t.From) && validState(t.To) && slices.Contains(reasons, t.Reason)
}

func clampRate(value float64) float64 {
	if !(value > 0) {
		return 0
	}
	return min(value, 1)
}

// peerStatus rebuilds a peer's status from the fields a replica may report.
func (r *Registry) peerStatus(own, peer Status) Status {
	out := Status{ID: own.ID, Kind: own.Kind, Name: own.Name, Groups: own.Groups, Probe: own.Probe, State: StateUnknown, Reason: ReasonNoRecentSamples, StateSince: peer.StateSince,
		Samples: min(max(peer.Samples, 0), MaxSamples), ErrorRate: clampRate(peer.ErrorRate), RateLimitRate: clampRate(peer.RateLimitRate), P50MS: max(peer.P50MS, 0), P95MS: max(peer.P95MS, 0),
		ConsecutiveFailures: max(peer.ConsecutiveFailures, 0), LastOK: peer.LastOK, LastFailure: peer.LastFailure, Transitions: peer.Transitions, Replicas: 1,
		FunctionalErrorRate: clampRate(peer.FunctionalErrorRate)}
	if len(peer.LatencyBuckets) == len(LatencyBuckets)+1 && !slices.ContainsFunc(peer.LatencyBuckets, func(n int) bool { return n < 0 || n > MaxSamples }) {
		out.LatencyBuckets = slices.Clone(peer.LatencyBuckets)
	}
	if validCause(peer.LastFailureCause) {
		out.LastFailureCause = peer.LastFailureCause
	}
	if peer.Usage != nil {
		usage := *peer.Usage
		out.Usage = &usage
	}
	if validState(peer.State) && slices.Contains(reasons, peer.Reason) {
		out.State, out.Reason = peer.State, peer.Reason
	}
	if peer.ToolsAvailable != nil && *peer.ToolsAvailable >= 0 {
		count := *peer.ToolsAvailable
		out.ToolsAvailable = &count
	}
	out.MissingTools, out.ListTruncated = r.expectedOnly(own.ID, peer.MissingTools), peer.ListTruncated
	for _, t := range peer.History[:min(len(peer.History), MaxHistory)] {
		if validTransition(t) {
			out.History = append(out.History, t)
		}
	}
	return out
}

// expectedOnly keeps the reported missing tools that are configured expected
// tools of the resource, so a peer cannot place arbitrary text in a view that
// reaches a model.
func (r *Registry) expectedOnly(id string, missing []string) []string {
	res := r.byID[id]
	if res == nil {
		return nil
	}
	var out []string
	for _, name := range missing[:min(len(missing), MaxExpectedTools)] {
		if slices.Contains(res.expectedTools, name) && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	return out
}

func mergeStatus(a, b Status) Status {
	base := a
	if stateRank[b.State] > stateRank[a.State] {
		base = b
	}
	samples := a.Samples + b.Samples
	base.ErrorRate = weighted(a.ErrorRate, a.Samples, b.ErrorRate, b.Samples)
	base.RateLimitRate = weighted(a.RateLimitRate, a.Samples, b.RateLimitRate, b.Samples)
	base.FunctionalErrorRate = weighted(a.FunctionalErrorRate, a.Samples, b.FunctionalErrorRate, b.Samples)
	base.Usage = addUsage(a.Usage, b.Usage)
	if latest(a.LastFailure, b.LastFailure) == b.LastFailure && b.LastFailureCause != "" {
		base.LastFailureCause = b.LastFailureCause
	} else {
		base.LastFailureCause = a.LastFailureCause
	}
	base.Samples = samples
	base.P50MS, base.P95MS, base.LatencyBuckets = max(a.P50MS, b.P50MS), max(a.P95MS, b.P95MS), nil
	if len(a.LatencyBuckets) == len(LatencyBuckets)+1 && len(b.LatencyBuckets) == len(a.LatencyBuckets) {
		merged := make([]int, len(a.LatencyBuckets))
		for i := range merged {
			merged[i] = a.LatencyBuckets[i] + b.LatencyBuckets[i]
		}
		base.LatencyBuckets = merged
		base.P50MS, base.P95MS = bucketPercentile(merged, 50), bucketPercentile(merged, 95)
	}
	base.ConsecutiveFailures = max(a.ConsecutiveFailures, b.ConsecutiveFailures)
	base.LastOK, base.LastFailure = latest(a.LastOK, b.LastOK), latest(a.LastFailure, b.LastFailure)
	base.History = mergeHistory(a.History, b.History)
	base.LastChange = lastChange(base.History)
	base.Transitions = a.Transitions + b.Transitions
	base.Replicas = a.Replicas + b.Replicas
	return base
}

func weighted(a float64, an int, b float64, bn int) float64 {
	if an+bn == 0 {
		return 0
	}
	return (a*float64(an) + b*float64(bn)) / float64(an+bn)
}

func latest(a, b *time.Time) *time.Time {
	if a == nil || (b != nil && b.After(*a)) {
		return b
	}
	return a
}

func mergeHistory(a, b []Transition) []Transition {
	out := append(slices.Clone(a), b...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].At.After(out[j].At) })
	return out[:min(len(out), MaxHistory)]
}

func available(s State) bool { return s == StateOperational || s == StateDegraded }

// Summarize fills group and MCP aggregates, such as "4/4 MCP servers available".
// Available means operational or degraded.
func (r *Registry) Summarize(view *View) {
	byID := map[string]Status{}
	for _, status := range view.Resources {
		byID[status.ID] = status
	}
	view.Groups = nil
	for _, g := range r.groups {
		if summary, ok := groupSummary(g, byID); ok {
			view.Groups = append(view.Groups, summary)
		}
	}
	view.MCP = nil
	mcp := Aggregate{}
	for _, status := range view.Resources {
		if status.Kind == KindMCP {
			mcp.Total++
			mcp.Available += boolCount(available(status.State))
		}
	}
	if mcp.Total > 0 {
		mcp.Summary = fmt.Sprintf("%d/%d MCP servers available", mcp.Available, mcp.Total)
		view.MCP = &mcp
	}
}

func boolCount(b bool) int {
	if b {
		return 1
	}
	return 0
}

func groupSummary(g *group, byID map[string]Status) (GroupStatus, bool) {
	out := GroupStatus{ID: g.id}
	kind := ""
	for _, member := range g.members {
		status, ok := byID[member.id]
		if !ok {
			return GroupStatus{}, false
		}
		out.Members = append(out.Members, member.id)
		out.Total++
		out.Available += boolCount(available(status.State))
		kind = commonKind(kind, member.kind, out.Total)
	}
	out.Summary = fmt.Sprintf("%d/%d %s available", out.Available, out.Total, kindNoun(kind))
	return out, true
}

func commonKind(current, next string, seen int) string {
	if seen == 1 || current == next {
		return next
	}
	return ""
}

func kindNoun(kind string) string {
	switch kind {
	case KindMCP:
		return "MCP servers"
	case KindLLM:
		return "models"
	case KindProvider:
		return "providers"
	}
	return "resources"
}

// Recommendation is the preferred member of a group to use now.
type Recommendation struct {
	Group       string   `json:"group"`
	Recommended *string  `json:"recommended"`
	Reason      string   `json:"reason"`
	Members     []Status `json:"members,omitempty"`
	Partial     bool     `json:"partial"`
}

// Recommendation reasons.
const (
	RecommendOperational = "operational"
	RecommendDegraded    = "best_degraded"
	RecommendUnverified  = "unverified"
	RecommendNone        = "no_available_member"
)

// Recommend picks, deterministically: the first operational member in
// preference order; else the degraded member with the lowest error rate, then
// the lowest p95 latency, then preference order; else the first member with no
// recent data (unknown); else none.
func (r *Registry) Recommend(view View, groupID string) (Recommendation, error) {
	g := r.groupByID[groupID]
	if g == nil {
		return Recommendation{}, unknownGroup()
	}
	byID := map[string]Status{}
	for _, status := range view.Resources {
		byID[status.ID] = status
	}
	out := Recommendation{Group: groupID, Reason: RecommendNone, Partial: view.Partial}
	for _, member := range g.members {
		out.Members = append(out.Members, byID[member.id])
	}
	if pick, reason := choose(out.Members); pick != "" {
		out.Recommended, out.Reason = &pick, reason
	}
	return out, nil
}

func choose(members []Status) (string, string) {
	if i := slices.IndexFunc(members, func(s Status) bool { return s.State == StateOperational }); i >= 0 {
		return members[i].ID, RecommendOperational
	}
	best := -1
	for i, s := range members {
		if s.State == StateDegraded && (best < 0 || betterDegraded(s, members[best])) {
			best = i
		}
	}
	if best >= 0 {
		return members[best].ID, RecommendDegraded
	}
	if i := slices.IndexFunc(members, func(s Status) bool { return s.State == StateUnknown }); i >= 0 {
		return members[i].ID, RecommendUnverified
	}
	return "", RecommendNone
}

func betterDegraded(a, b Status) bool {
	if a.ErrorRate != b.ErrorRate {
		return a.ErrorRate < b.ErrorRate
	}
	return a.P95MS < b.P95MS
}

// Brief is the compact view returned to agents by the pulse meta-tool.
type Brief struct {
	Partial        bool            `json:"partial"`
	Resources      []BriefStatus   `json:"resources,omitempty"`
	Groups         []GroupStatus   `json:"groups,omitempty"`
	MCP            *Aggregate      `json:"mcp,omitempty"`
	Recommendation *Recommendation `json:"recommendation,omitempty"`
}

// BriefStatus is one resource in a Brief.
type BriefStatus struct {
	ID             string    `json:"id"`
	Kind           string    `json:"kind"`
	State          State     `json:"state"`
	Since          time.Time `json:"since"`
	ErrorRate      float64   `json:"error_rate"`
	FunctionalRate float64   `json:"functional_error_rate,omitempty"`
	P95MS          int64     `json:"p95_ms"`
	ToolsAvailable *int      `json:"tools_available,omitempty"`
	MissingTools   []string  `json:"missing_tools,omitempty"`
	ListTruncated  bool      `json:"list_truncated,omitempty"`
}

func brief(s Status) BriefStatus {
	return BriefStatus{ID: s.ID, Kind: s.Kind, State: s.State, Since: s.StateSince, ErrorRate: s.ErrorRate, FunctionalRate: s.FunctionalErrorRate, P95MS: s.P95MS, ToolsAvailable: s.ToolsAvailable, MissingTools: s.MissingTools, ListTruncated: s.ListTruncated}
}

// Brief returns a compact summary of a summarized view: one resource, one
// group with its recommendation, or everything.
func (r *Registry) Brief(view View, groupID, resourceID string) (Brief, error) {
	out := Brief{Partial: view.Partial, Groups: view.Groups, MCP: view.MCP}
	if groupID != "" {
		recommendation, e := r.Recommend(view, groupID)
		if e != nil {
			return Brief{}, e
		}
		recommendation.Members = nil
		out.Recommendation = &recommendation
	}
	for _, status := range view.Resources {
		if resourceID == "" || status.ID == resourceID {
			out.Resources = append(out.Resources, brief(status))
		}
	}
	if resourceID != "" && len(out.Resources) == 0 {
		return Brief{}, &Error{Code: codeNotFound, Message: "unknown pulse resource"}
	}
	return out, nil
}
