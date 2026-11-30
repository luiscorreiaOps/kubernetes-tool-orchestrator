package pulse

import (
	"context"
	"net/http"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/ratelimit"
)

// Outcome is the result of one call, report, or probe.
type Outcome uint8

const (
	OutcomeOK Outcome = iota
	OutcomeError
	OutcomeTimeout
	OutcomeRateLimited
	OutcomeUnavailable
	// OutcomeToolError is a functional failure answered by a reachable
	// target (an MCP isError result or JSON-RPC error). It is counted
	// separately and does not mark the target unhealthy by itself.
	OutcomeToolError
)

var outcomeNames = [...]string{"ok", "error", "timeout", "rate_limited", "unavailable", "tool_error"}

func (o Outcome) String() string { return outcomeNames[o] }

// ParseOutcome converts a reported outcome name.
func ParseOutcome(name string) (Outcome, bool) {
	index := slices.Index(outcomeNames[:], name)
	return Outcome(max(index, 0)), index >= 0
}

// State is the health of a resource.
type State string

const (
	StateOperational State = "operational"
	StateDegraded    State = "degraded"
	StateOffline     State = "offline"
	StateUnknown     State = "unknown"
)

// States lists every state in metric order.
var States = []State{StateOperational, StateDegraded, StateOffline, StateUnknown}

// Reason codes are a fixed set; they never carry user data.
const (
	ReasonHealthy             = "healthy"
	ReasonNoRecentSamples     = "no_recent_samples"
	ReasonConsecutiveFailures = "consecutive_failures"
	ReasonErrorRate           = "error_rate"
	ReasonFunctionalErrors    = "functional_errors"
	ReasonRateLimited         = "rate_limited"
	ReasonLatency             = "latency"
	ReasonMissingTools        = "missing_tools"
	ReasonToolsListTooLarge   = "tools_list_too_large"
	ReasonCapacityAvailable   = "capacity_available"
	ReasonSaturated           = "saturated"
	ReasonQueuePressure       = "queue_pressure"
	ReasonClosed              = "closed"
	ReasonNotAttached         = "not_attached"
)

// Transition is one state change.
type Transition struct {
	Resource string    `json:"resource,omitempty"`
	From     State     `json:"from"`
	To       State     `json:"to"`
	At       time.Time `json:"at"`
	Reason   string    `json:"reason"`
}

// Saturation is the core's admission state, read when the built-in
// orchestrator resource is evaluated.
type Saturation struct {
	Active, Capacity, Admitted, QueueCapacity int
	Closed                                    bool
}

// MCPLister lists the tools of an MCP server for a probe. Implementations
// perform initialize, notifications/initialized, and bounded tools/list, close
// the session, and never call tools/call.
//
// When the answer exceeds a limit, implementations return the names read so
// far with Truncated set instead of an error: a large catalog is not an outage.
type MCPLister interface {
	ListTools(ctx context.Context, endpoint string, header http.Header, limits MCPListLimits) (MCPToolList, error)
}

// MCPToolList is the outcome of one tools/list exchange.
type MCPToolList struct {
	Names     []string
	Truncated bool
}

type sample struct {
	at      time.Time
	latency time.Duration
	outcome Outcome
	usage   Usage
	cause   string
}

// Usage totals what reports declared for a resource, for example model tokens
// and cost; KTO never reads a provider account.
type Usage struct {
	InputTokens  uint64 `json:"input_tokens"`
	OutputTokens uint64 `json:"output_tokens"`
	CostMicros   uint64 `json:"cost_micros"`
}

type resource struct {
	id, kind, name  string
	groups          []string
	acceptReports   bool
	reporters       []string
	degradedLatency time.Duration
	offlineAfter    int
	errorRate       float64
	functionalRate  float64
	window          time.Duration
	probeType       string
	expectedTools   []string
	evaluate        func() (State, string)

	mu           sync.Mutex
	samples      [MaxSamples]sample
	head, count  int
	consecutive  int
	lastOK       time.Time
	lastFailure  time.Time
	state        State
	reason       string
	since        time.Time
	history      [MaxHistory]Transition
	historyHead  int
	historyCount int
	transitions  uint64
	toolsKnown   bool
	toolsCount   int
	missingTools []string
	truncated    bool
	usage        Usage
	failureCause string
}

type group struct {
	id      string
	members []*resource
}

// Options are the service-level inputs to New.
type Options struct {
	Outbound egress.Config
	Targets  map[string]TargetInfo
	MCP      MCPLister
	Now      func() time.Time
	// Jitter returns a random duration in [0, limit); nil selects a uniform
	// random source. Tests inject a deterministic one.
	Jitter func(limit time.Duration) time.Duration
}

// Registry is the bounded set of monitored resources of one replica.
type Registry struct {
	now        func() time.Time
	window     time.Duration
	order      []*resource
	byID       map[string]*resource
	targets    map[string]*resource
	groups     []*group
	groupByID  map[string]*group
	observer   atomic.Pointer[func(Transition)]
	saturation atomic.Pointer[func() Saturation]
	reports    *ratelimit.Keyed
	actors     *ratelimit.Keyed
	prober     *prober
}

// New validates c and builds a registry. It returns nil, nil when pulse is
// disabled.
func New(c *Config, o Options) (*Registry, error) {
	if c == nil || !c.Enabled {
		return nil, nil
	}
	window := seconds(c.WindowSeconds, DefaultWindow)
	if !validWindow(window) {
		return nil, configError("window_seconds must be 30..3600")
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	r := &Registry{now: o.Now, window: window, byID: map[string]*resource{}, targets: map[string]*resource{}, groupByID: map[string]*group{}}
	rate, burst, e := reportLimits(c.ReportLimits)
	if e != nil {
		return nil, e
	}
	r.reports = ratelimit.New(GlobalReportRate, GlobalReportBurst, 1, o.Now)
	r.actors = ratelimit.New(rate, burst, MaxReportActors, o.Now)
	if e := r.addConfigured(c.Resources); e != nil {
		return nil, e
	}
	if e := r.addTargets(c, o.Targets); e != nil {
		return nil, e
	}
	if e := r.addGroups(c.Groups); e != nil {
		return nil, e
	}
	r.addOrchestrator()
	prober, e := newProber(r, c, o)
	if e != nil {
		return nil, e
	}
	r.prober = prober
	return r, nil
}

func (r *Registry) newResource(id, kind, name string) *resource {
	if name == "" {
		name = id
	}
	return &resource{id: id, kind: kind, name: name, window: r.window, offlineAfter: 3, errorRate: 0.2, degradedLatency: 5 * time.Second, state: StateUnknown, reason: ReasonNoRecentSamples, since: r.now()}
}

func (r *Registry) addConfigured(resources []ResourceConfig) error {
	for _, rc := range resources {
		if e := validateResource(rc); e != nil {
			return e
		}
		if r.byID[rc.ID] != nil {
			return configError("resource %q is defined twice", rc.ID)
		}
		res := r.newResource(rc.ID, rc.Kind, rc.Name)
		res.groups, res.acceptReports, res.reporters = slices.Clone(rc.Groups), rc.AcceptReports, slices.Clone(rc.AcceptReportsFrom)
		applyThresholds(res, rc.Thresholds)
		if rc.Probe != nil {
			res.probeType, res.expectedTools = rc.Probe.Type, slices.Clone(rc.Probe.ExpectedTools)
		}
		if e := r.add(res); e != nil {
			return e
		}
	}
	return nil
}

func validateResource(rc ResourceConfig) error {
	if e := validateIdentity(rc); e != nil {
		return e
	}
	if e := validateThresholds(rc.ID, rc.Thresholds); e != nil {
		return e
	}
	if e := validateReporters(rc); e != nil {
		return e
	}
	return validateProbe(rc.ID, rc.Probe)
}

func applyThresholds(res *resource, t Thresholds) {
	if t.DegradedLatencyMS > 0 {
		res.degradedLatency = time.Duration(t.DegradedLatencyMS) * time.Millisecond
	}
	if t.OfflineAfterFailures > 0 {
		res.offlineAfter = t.OfflineAfterFailures
	}
	if t.ErrorRateDegraded > 0 {
		res.errorRate = t.ErrorRateDegraded
	}
	res.functionalRate = t.FunctionalErrorRateDegraded
	res.window = seconds(t.WindowSeconds, res.window)
}

func (r *Registry) add(res *resource) error {
	if len(r.order) >= MaxResources {
		return configError("more than %d resources, including auto targets", MaxResources)
	}
	r.order = append(r.order, res)
	r.byID[res.id] = res
	return nil
}

func targetKind(kind string) string {
	switch kind {
	case KindMCP, KindHTTP, KindCLI, KindInternet:
		return kind
	}
	return KindTool
}

func (r *Registry) addTargets(c *Config, targets map[string]TargetInfo) error {
	aliases := make([]string, 0, len(targets))
	for alias := range targets {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	for alias, id := range c.Targets {
		if _, ok := targets[alias]; !ok || r.byID[id] == nil {
			return configError("targets maps %q to %q, but the target or the resource does not exist", alias, id)
		}
		r.targets[alias] = r.byID[id]
	}
	for _, alias := range aliases {
		if e := r.addTarget(c, alias, targets[alias]); e != nil {
			return e
		}
	}
	return nil
}

func (r *Registry) addTarget(c *Config, alias string, target TargetInfo) error {
	if !c.AutoTargets || r.targets[alias] != nil {
		return nil
	}
	id := TargetPrefix + alias
	if !identifier.MatchString(id) {
		return configError("target %q cannot become resource %q; map it in pulse.targets", alias, id)
	}
	res := r.newResource(id, targetKind(target.Kind), "")
	if c.ProbeMCPTargets && target.Kind == KindMCP {
		res.probeType = ProbeMCP
	}
	if e := r.add(res); e != nil {
		return e
	}
	r.targets[alias] = res
	return nil
}

func (r *Registry) addGroups(groups []GroupConfig) error {
	known := map[string]bool{}
	for id := range r.byID {
		known[id] = true
	}
	if e := validateGroups(groups, known); e != nil {
		return e
	}
	for _, g := range groups {
		entry := &group{id: g.ID}
		for _, member := range g.Members {
			entry.members = append(entry.members, r.byID[member])
		}
		r.groups = append(r.groups, entry)
		r.groupByID[g.ID] = entry
	}
	for _, res := range r.order {
		r.joinGroups(res)
	}
	if len(r.groups) > MaxGroups {
		return configError("more than %d groups", MaxGroups)
	}
	return nil
}

func (r *Registry) joinGroups(res *resource) {
	for _, id := range res.groups {
		entry := r.groupByID[id]
		if entry == nil {
			entry = &group{id: id}
			r.groups = append(r.groups, entry)
			r.groupByID[id] = entry
		}
		if !slices.Contains(entry.members, res) && len(entry.members) < MaxGroupMembers {
			entry.members = append(entry.members, res)
		}
	}
}

func (r *Registry) addOrchestrator() {
	res := r.newResource(OrchestratorID, KindOrchestrator, "")
	res.evaluate = r.orchestratorState
	r.order = append(r.order, res)
	r.byID[res.id] = res
}

func (r *Registry) orchestratorState() (State, string) {
	read := r.saturation.Load()
	if read == nil {
		return StateUnknown, ReasonNotAttached
	}
	s := (*read)()
	switch {
	case s.Closed:
		return StateOffline, ReasonClosed
	case s.QueueCapacity > 0 && s.Admitted*10 >= s.QueueCapacity*9:
		return StateDegraded, ReasonQueuePressure
	case s.Capacity > 0 && s.Active >= s.Capacity:
		return StateDegraded, ReasonSaturated
	}
	return StateOperational, ReasonCapacityAvailable
}

// SetObserver receives every state transition. Callers attach it before
// serving; it must not block.
func (r *Registry) SetObserver(observe func(Transition)) { r.observer.Store(&observe) }

// SetSaturation attaches the core admission state.
func (r *Registry) SetSaturation(read func() Saturation) { r.saturation.Store(&read) }

// RecordTarget records one execution outcome for the resource bound to a
// target alias. Unbound aliases are ignored.
//
// A timeout that fired before the resource's degraded latency threshold is
// ignored: the deadline came from the caller (a short task budget, for
// example), not from a slow target, and a runtime must not be able to mark a
// shared target offline by choosing tiny deadlines.
func (r *Registry) RecordTarget(alias string, outcome Outcome, latency time.Duration) {
	if res := r.targets[alias]; res != nil && (outcome != OutcomeTimeout || latency >= res.degradedLatency) {
		r.record(res, sample{at: r.now(), latency: latency, outcome: outcome})
	}
}

func (r *Registry) record(res *resource, s sample) {
	res.mu.Lock()
	res.push(s)
	transition, changed := res.evaluateLocked(r.now())
	res.mu.Unlock()
	r.emit(transition, changed)
}

func (r *Registry) emit(t Transition, changed bool) {
	if !changed {
		return
	}
	if observe := r.observer.Load(); observe != nil {
		(*observe)(t)
	}
}

func (res *resource) push(s sample) {
	res.samples[res.head] = s
	res.head = (res.head + 1) % MaxSamples
	res.count = min(res.count+1, MaxSamples)
	res.usage.InputTokens += s.usage.InputTokens
	res.usage.OutputTokens += s.usage.OutputTokens
	res.usage.CostMicros += s.usage.CostMicros
	switch s.outcome {
	case OutcomeOK, OutcomeToolError:
		res.consecutive = 0
		res.lastOK = later(res.lastOK, s.at)
	case OutcomeRateLimited:
		res.lastFailure = later(res.lastFailure, s.at)
	default:
		res.consecutive++
		res.lastFailure = later(res.lastFailure, s.at)
	}
	if s.cause != "" {
		res.failureCause = s.cause
	}
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

type windowStats struct {
	samples, failures, limited, functional int
	p50, p95                               time.Duration
	buckets                                [len(LatencyBuckets) + 1]int
}

// LatencyBuckets are the upper bounds (milliseconds) of the latency histogram
// replicas exchange, so a merged view computes percentiles of all samples
// instead of taking the worst replica's value.
var LatencyBuckets = [...]int64{10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 600000}

func (res *resource) stats(now time.Time) windowStats {
	var st windowStats
	latencies := make([]time.Duration, 0, res.count)
	cutoff := now.Add(-res.window)
	for i := range res.count {
		s := res.samples[i]
		if s.at.Before(cutoff) {
			continue
		}
		st.samples++
		latencies = append(latencies, s.latency)
		st.buckets[bucketOf(s.latency)]++
		switch s.outcome {
		case OutcomeOK:
		case OutcomeToolError:
			st.functional++
		case OutcomeRateLimited:
			st.limited++
		default:
			st.failures++
		}
	}
	slices.Sort(latencies)
	st.p50, st.p95 = percentile(latencies, 50), percentile(latencies, 95)
	return st
}

func bucketOf(latency time.Duration) int {
	for i, bound := range LatencyBuckets {
		if latency.Milliseconds() <= bound {
			return i
		}
	}
	return len(LatencyBuckets)
}

// bucketPercentile is the upper bound of the bucket holding the p-th
// percentile sample of the histogram.
func bucketPercentile(buckets []int, p int) int64 {
	total := 0
	for _, count := range buckets {
		total += count
	}
	if total == 0 {
		return 0
	}
	rank, seen := (total*p+99)/100, 0
	for i, count := range buckets {
		seen += count
		if seen >= rank && i < len(LatencyBuckets) {
			return LatencyBuckets[i]
		}
	}
	return LatencyBuckets[len(LatencyBuckets)-1]
}

func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[(len(sorted)*p+99)/100-1]
}

func (res *resource) decide(st windowStats) (State, string) {
	if res.evaluate != nil {
		return res.evaluate()
	}
	if res.consecutive >= res.offlineAfter {
		return StateOffline, ReasonConsecutiveFailures
	}
	if st.samples == 0 {
		return StateUnknown, ReasonNoRecentSamples
	}
	switch {
	case len(res.missingTools) > 0:
		return StateDegraded, ReasonMissingTools
	case res.truncated:
		return StateDegraded, ReasonToolsListTooLarge
	case rate(st.failures, st.samples) >= res.errorRate:
		return StateDegraded, ReasonErrorRate
	case rate(st.limited, st.samples) >= res.errorRate:
		return StateDegraded, ReasonRateLimited
	case res.functionalRate > 0 && rate(st.functional, st.samples) >= res.functionalRate:
		return StateDegraded, ReasonFunctionalErrors
	case st.p95 >= res.degradedLatency:
		return StateDegraded, ReasonLatency
	}
	return StateOperational, ReasonHealthy
}

func rate(part, total int) float64 {
	if total == 0 {
		return 0
	}
	return float64(part) / float64(total)
}

// evaluateLocked recomputes the state and records a transition when it changed.
func (res *resource) evaluateLocked(now time.Time) (Transition, bool) {
	state, reason := res.decide(res.stats(now))
	if state == res.state {
		res.reason = reason
		return Transition{}, false
	}
	t := Transition{Resource: res.id, From: res.state, To: state, At: now.UTC(), Reason: reason}
	res.state, res.reason, res.since = state, reason, now
	res.history[res.historyHead] = t
	res.historyHead = (res.historyHead + 1) % MaxHistory
	res.historyCount = min(res.historyCount+1, MaxHistory)
	res.transitions++
	return t, true
}

// historyLocked returns transitions, newest first.
func (res *resource) historyLocked() []Transition {
	out := make([]Transition, 0, res.historyCount)
	for i := 1; i <= res.historyCount; i++ {
		t := res.history[(res.historyHead-i+MaxHistory)%MaxHistory]
		t.Resource = ""
		out = append(out, t)
	}
	return out
}

// setTools stores what a probe listed. Expected tools not seen in a truncated
// list are not reported missing: they may be past the limit.
func (r *Registry) setTools(res *resource, list MCPToolList) {
	res.mu.Lock()
	defer res.mu.Unlock()
	res.toolsKnown, res.toolsCount, res.truncated = true, len(list.Names), list.Truncated
	res.missingTools = nil
	if list.Truncated {
		return
	}
	for _, expected := range res.expectedTools {
		if !slices.Contains(list.Names, expected) {
			res.missingTools = append(res.missingTools, expected)
		}
	}
}
