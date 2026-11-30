// Package pulse keeps a bounded, operator-configured view of the operational
// health of the resources an agent runtime depends on: LLM providers, MCP
// servers, HTTP tools, and the orchestrator itself. It reports status and
// recommends a fallback; it never calls a model on behalf of the runtime and
// never switches models itself.
package pulse

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Hard ceilings. Operators configure values inside them, never beyond.
const (
	MaxResources          = 64
	MaxGroups             = 32
	MaxGroupMembers       = 16
	MaxGroupsPerResource  = 8
	MaxSamples            = 512
	MaxHistory            = 32
	MaxReportSamples      = 32
	MaxProbeConcurrency   = 4
	MaxProbeHeaders       = 8
	MaxProbeBodyBytes     = 4 << 10
	MaxProbeResponseBytes = 64 << 10
	MaxExpectedTools      = 64
	// MCP probe tools/list bounds: defaults and hard ceilings.
	DefaultMCPPageBytes  = 1 << 20
	MaxMCPPageBytes      = 8 << 20
	DefaultMCPTotalBytes = 4 << 20
	MaxMCPTotalBytes     = 16 << 20
	DefaultMCPPages      = 8
	MaxMCPPages          = 16
	DefaultMCPTools      = 4096
	MaxMCPTools          = 8192
	MaxNameBytes         = 128
	MaxReportTenants     = 128
	// Per-actor report limits, in samples. Every caller also shares the
	// replica-wide bucket (GlobalReportRate, GlobalReportBurst).
	DefaultActorReportRate  = 32
	DefaultActorReportBurst = 128
	GlobalReportRate        = 128
	GlobalReportBurst       = 512
	MaxReportActors         = 1024
	MaxReportLatency        = 10 * time.Minute
	MaxReportTokens         = 10_000_000
	MaxReportCostMicros     = 1_000_000_000
	MaxFutureSkew           = 30 * time.Second
	DefaultWindow           = 300 * time.Second
	MaxWindow               = 3600 * time.Second
	MinWindow               = 30 * time.Second
	MinProbeInterval        = 15 * time.Second
	MinInferenceInterval    = 300 * time.Second
	MaxProbeInterval        = 3600 * time.Second
	MaxProbeTimeout         = 10 * time.Second
	DefaultProbeTimeout     = 5 * time.Second
	DefaultMCPInterval      = 60 * time.Second
	// OrchestratorID is the built-in resource that reflects core saturation.
	OrchestratorID = "orchestrator"
	// TargetPrefix names resources created automatically for targets.
	TargetPrefix = "target:"
)

// Resource kinds.
const (
	KindLLM          = "llm"
	KindProvider     = "provider"
	KindMCP          = "mcp"
	KindHTTP         = "http"
	KindTool         = "tool"
	KindCLI          = "cli"
	KindInternet     = "internet"
	KindOrchestrator = "orchestrator"
	KindCustom       = "custom"
)

// Probe types.
const (
	ProbeHTTP      = KindHTTP
	ProbeInference = "inference"
	ProbeTCP       = "tcp"
	ProbeMCP       = "mcp"
)

var identifier = regexp.MustCompile(`^[a-z0-9][a-z0-9._:-]{0,63}$`)
var headerName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9-]{0,63}$`)

// Config is the `pulse` block of the service configuration.
type Config struct {
	Enabled                 bool              `json:"enabled"`
	AutoTargets             bool              `json:"auto_targets,omitempty"`
	ProbeMCPTargets         bool              `json:"probe_mcp_targets,omitempty"`
	MCPProbeIntervalSeconds int               `json:"mcp_probe_interval_seconds,omitempty"`
	WindowSeconds           int               `json:"window_seconds,omitempty"`
	Targets                 map[string]string `json:"targets,omitempty"`
	Resources               []ResourceConfig  `json:"resources,omitempty"`
	Groups                  []GroupConfig     `json:"groups,omitempty"`
	ReportLimits            ReportLimits      `json:"report_limits,omitempty"`
}

// ReportLimits bound passive reports per (tenant, actor) on each replica.
// Zero values select the defaults; values above the replica-wide bucket are
// rejected.
type ReportLimits struct {
	PerActorSamplesPerSecond int `json:"per_actor_samples_per_second,omitempty"`
	PerActorBurst            int `json:"per_actor_burst,omitempty"`
}

// ResourceConfig describes one monitored resource.
type ResourceConfig struct {
	ID            string   `json:"id"`
	Kind          string   `json:"kind"`
	Name          string   `json:"name,omitempty"`
	Groups        []string `json:"groups,omitempty"`
	AcceptReports bool     `json:"accept_reports,omitempty"`
	// AcceptReportsFrom optionally limits reports to these tenants.
	AcceptReportsFrom []string     `json:"accept_reports_from,omitempty"`
	Thresholds        Thresholds   `json:"thresholds"`
	Probe             *ProbeConfig `json:"probe,omitempty"`
}

// Thresholds decide when a resource is degraded or offline. Zero values select
// the defaults documented in docs/features/pulse.md.
type Thresholds struct {
	DegradedLatencyMS    int     `json:"degraded_latency_ms,omitempty"`
	OfflineAfterFailures int     `json:"offline_after_failures,omitempty"`
	ErrorRateDegraded    float64 `json:"error_rate_degraded,omitempty"`
	WindowSeconds        int     `json:"window_seconds,omitempty"`
	// FunctionalErrorRateDegraded marks the resource degraded when this share
	// of answers are functional tool errors; 0 (default) only reports the rate.
	FunctionalErrorRateDegraded float64 `json:"functional_error_rate_degraded,omitempty"`
}

// ProbeConfig is an optional active probe. URLs and header files are fixed by
// the operator; nothing in a runtime request can change them.
type ProbeConfig struct {
	Type            string                 `json:"type"`
	URL             string                 `json:"url,omitempty"`
	Address         string                 `json:"address,omitempty"`
	Method          string                 `json:"method,omitempty"`
	ExpectedStatus  []int                  `json:"expected_status,omitempty"`
	Headers         map[string]HeaderValue `json:"headers,omitempty"`
	Body            json.RawMessage        `json:"body,omitempty"`
	ExpectedTools   []string               `json:"expected_tools,omitempty"`
	IntervalSeconds int                    `json:"interval_seconds,omitempty"`
	TimeoutSeconds  int                    `json:"timeout_seconds,omitempty"`
	AllowHTTP       bool                   `json:"allow_http,omitempty"`
	// MCP probes only: tools/list bounds. Zero selects the default.
	MaxPageBytes  int `json:"max_page_bytes,omitempty"`
	MaxTotalBytes int `json:"max_total_bytes,omitempty"`
	MaxPages      int `json:"max_pages,omitempty"`
	MaxTools      int `json:"max_tools,omitempty"`
}

// MCPListLimits bound one MCP probe's tools/list exchange.
type MCPListLimits struct {
	PageBytes, TotalBytes, Pages, Tools int
}

// mcpLimits applies the defaults to a probe's tools/list bounds.
func mcpLimits(p ProbeConfig) MCPListLimits {
	return MCPListLimits{PageBytes: cmp.Or(p.MaxPageBytes, DefaultMCPPageBytes), TotalBytes: cmp.Or(p.MaxTotalBytes, DefaultMCPTotalBytes),
		Pages: cmp.Or(p.MaxPages, DefaultMCPPages), Tools: cmp.Or(p.MaxTools, DefaultMCPTools)}
}

func validateMCPLimits(id string, p *ProbeConfig) error {
	configured := p.MaxPageBytes != 0 || p.MaxTotalBytes != 0 || p.MaxPages != 0 || p.MaxTools != 0
	l := mcpLimits(*p)
	if configured && p.Type != ProbeMCP {
		return configError("resource %q max_page_bytes, max_total_bytes, max_pages and max_tools apply to mcp probes only", id)
	}
	if !inRange(l.PageBytes, MaxMCPPageBytes) || !inRange(l.TotalBytes, MaxMCPTotalBytes) || !inRange(l.Pages, MaxMCPPages) || !inRange(l.Tools, MaxMCPTools) {
		return configError("resource %q mcp probe limits must be max_page_bytes 1..%d, max_total_bytes 1..%d, max_pages 1..%d, max_tools 1..%d", id, MaxMCPPageBytes, MaxMCPTotalBytes, MaxMCPPages, MaxMCPTools)
	}
	return nil
}

func inRange(value, ceiling int) bool { return value >= 1 && value <= ceiling }

// HeaderValue reads a header from a mounted file (secrets) or a literal value
// (only for names that do not look like credentials). Prefix is prepended to
// the file content, for example "Bearer ".
type HeaderValue struct {
	File   string `json:"file,omitempty"`
	Value  string `json:"value,omitempty"`
	Prefix string `json:"prefix,omitempty"`
	// OAuth2 obtains the value as an application token (client credentials).
	OAuth2 *OAuth2ClientCredentials `json:"oauth2,omitempty"`
}

// GroupConfig lists resources in preference order.
type GroupConfig struct {
	ID      string   `json:"id"`
	Members []string `json:"members"`
}

// TargetInfo is an execution target known to the service, used for
// auto_targets and probe_mcp_targets.
type TargetInfo struct {
	Kind string
	URL  string
}

var kinds = []string{KindLLM, KindProvider, KindMCP, KindHTTP, KindTool, KindCLI, KindInternet, KindOrchestrator, KindCustom}

// reservedHeaders carry transport framing or protocol state and are never
// configurable on a probe.
var reservedHeaders = []string{"Host", "Content-Length", "Content-Type", "Connection", "Transfer-Encoding", "Proxy-Authorization", "Proxy-Connection", "Mcp-Session-Id", "Mcp-Protocol-Version", "Accept"}

// sensitiveFragments mark header names that must come from a file.
var sensitiveFragments = []string{"auth", "key", "token", "secret", "cookie", "pass", "credential", "signature", "session", "jwt", "bearer"}

func configError(format string, args ...any) error {
	return fmt.Errorf("pulse: "+format, args...)
}

func seconds(value int, fallback time.Duration) time.Duration {
	if value == 0 {
		return fallback
	}
	return time.Duration(value) * time.Second
}

func validWindow(window time.Duration) bool {
	return window >= MinWindow && window <= MaxWindow
}

func validateIdentity(r ResourceConfig) error {
	if !identifier.MatchString(r.ID) || r.ID == OrchestratorID || strings.HasPrefix(r.ID, TargetPrefix) {
		return configError("resource id %q must match %s and must not be %q or start with %q", r.ID, identifier, OrchestratorID, TargetPrefix)
	}
	if !slices.Contains(kinds, r.Kind) {
		return configError("resource %q kind must be one of %s", r.ID, strings.Join(kinds, ", "))
	}
	if len(r.Name) > MaxNameBytes || strings.ContainsAny(r.Name, "\r\n\x00") {
		return configError("resource %q name is too long or has control characters", r.ID)
	}
	if len(r.Groups) > MaxGroupsPerResource {
		return configError("resource %q belongs to more than %d groups", r.ID, MaxGroupsPerResource)
	}
	for _, group := range r.Groups {
		if !identifier.MatchString(group) {
			return configError("resource %q group %q is not a valid identifier", r.ID, group)
		}
	}
	return nil
}

// validateReporters checks the optional tenant allow-list of a resource.
func validateReporters(r ResourceConfig) error {
	if len(r.AcceptReportsFrom) > 0 && !r.AcceptReports {
		return configError("resource %q accept_reports_from needs accept_reports", r.ID)
	}
	if len(r.AcceptReportsFrom) > MaxReportTenants {
		return configError("resource %q accept_reports_from lists more than %d tenants", r.ID, MaxReportTenants)
	}
	seen := map[string]bool{}
	for _, tenant := range r.AcceptReportsFrom {
		if tenant == "" || len(tenant) > MaxNameBytes || hasControl(tenant) || seen[tenant] {
			return configError("resource %q accept_reports_from has an empty, long, repeated or invalid tenant", r.ID)
		}
		seen[tenant] = true
	}
	return nil
}

// reportLimits applies the defaults and checks the ceilings.
func reportLimits(l ReportLimits) (float64, float64, error) {
	rate, burst := cmp.Or(l.PerActorSamplesPerSecond, DefaultActorReportRate), cmp.Or(l.PerActorBurst, DefaultActorReportBurst)
	if rate < 1 || rate > GlobalReportRate || burst < MaxReportSamples || burst > GlobalReportBurst {
		return 0, 0, configError("report_limits per_actor_samples_per_second must be 1..%d and per_actor_burst %d..%d", GlobalReportRate, MaxReportSamples, GlobalReportBurst)
	}
	return float64(rate), float64(burst), nil
}

func validateThresholds(id string, t Thresholds) error {
	if t.DegradedLatencyMS < 0 || t.DegradedLatencyMS > int(MaxReportLatency/time.Millisecond) {
		return configError("resource %q degraded_latency_ms must be 0..600000", id)
	}
	if t.OfflineAfterFailures < 0 || t.OfflineAfterFailures > 100 {
		return configError("resource %q offline_after_failures must be 1..100", id)
	}
	if t.ErrorRateDegraded < 0 || t.ErrorRateDegraded > 1 {
		return configError("resource %q error_rate_degraded must be in (0, 1]", id)
	}
	if t.FunctionalErrorRateDegraded < 0 || t.FunctionalErrorRateDegraded > 1 {
		return configError("resource %q functional_error_rate_degraded must be in [0, 1]", id)
	}
	if t.WindowSeconds != 0 && !validWindow(seconds(t.WindowSeconds, 0)) {
		return configError("resource %q window_seconds must be 30..3600", id)
	}
	return nil
}

func validateProbe(id string, p *ProbeConfig) error {
	if p == nil {
		return nil
	}
	if e := validateSchedule(id, p); e != nil {
		return e
	}
	if e := validateMCPLimits(id, p); e != nil {
		return e
	}
	switch p.Type {
	case ProbeTCP:
		return validateTCP(id, p)
	case ProbeHTTP, ProbeInference, ProbeMCP:
		return validateHTTPProbe(id, p)
	}
	return configError("resource %q probe type must be http, inference, tcp or mcp", id)
}

func validateSchedule(id string, p *ProbeConfig) error {
	minimum := MinProbeInterval
	if p.Type == ProbeInference {
		minimum = MinInferenceInterval
	}
	interval := seconds(p.IntervalSeconds, max(minimum, DefaultMCPInterval))
	if interval < minimum || interval > MaxProbeInterval {
		return configError("resource %q probe interval_seconds must be %d..3600", id, int(minimum/time.Second))
	}
	timeout := seconds(p.TimeoutSeconds, DefaultProbeTimeout)
	if timeout < time.Second || timeout > MaxProbeTimeout {
		return configError("resource %q probe timeout_seconds must be 1..10", id)
	}
	return nil
}

func validateTCP(id string, p *ProbeConfig) error {
	host, port, e := net.SplitHostPort(p.Address)
	number, portError := strconv.Atoi(port)
	if e != nil || host == "" || portError != nil || number < 1 || number > 65535 || p.URL != "" || len(p.Headers) > 0 || len(p.Body) > 0 {
		return configError("resource %q tcp probe needs only address host:port", id)
	}
	return nil
}

func validateHTTPProbe(id string, p *ProbeConfig) error {
	if p.Address != "" || !validProbeURL(p.URL, p.AllowHTTP) {
		return configError("resource %q probe url must be an absolute https URL without credentials (http needs allow_http)", id)
	}
	if e := validateMethodAndBody(id, p); e != nil {
		return e
	}
	for _, status := range p.ExpectedStatus {
		if status < 100 || status > 599 {
			return configError("resource %q probe expected_status must be 100..599", id)
		}
	}
	if len(p.ExpectedStatus) > 16 || (p.Type != ProbeMCP && len(p.ExpectedTools) > 0) || len(p.ExpectedTools) > MaxExpectedTools {
		return configError("resource %q probe has too many expected values or expected_tools outside an mcp probe", id)
	}
	for _, tool := range p.ExpectedTools {
		if tool == "" || len(tool) > MaxNameBytes {
			return configError("resource %q probe expected tool name is empty or too long", id)
		}
	}
	return validateHeaders(id, p.Headers)
}

func validProbeURL(raw string, allowHTTP bool) bool {
	u, e := url.Parse(raw)
	if e != nil || len(raw) > 2048 || u.Host == "" || u.User != nil || u.Fragment != "" {
		return false
	}
	return u.Scheme == "https" || (u.Scheme == "http" && allowHTTP)
}

func validateMethodAndBody(id string, p *ProbeConfig) error {
	switch p.Type {
	case ProbeInference:
		if (p.Method != "" && p.Method != http.MethodPost) || len(p.Body) == 0 || len(p.Body) > MaxProbeBodyBytes || !json.Valid(p.Body) {
			return configError("resource %q inference probe needs POST and a JSON body up to 4 KiB", id)
		}
	case ProbeMCP:
		if p.Method != "" || len(p.Body) > 0 || len(p.ExpectedStatus) > 0 {
			return configError("resource %q mcp probe takes no method, body or expected_status", id)
		}
	default:
		if !slices.Contains([]string{"", http.MethodGet, http.MethodHead, http.MethodPost}, p.Method) || len(p.Body) > 0 {
			return configError("resource %q http probe method must be GET, HEAD or POST without a body (use type inference for a body)", id)
		}
	}
	return nil
}

func validateHeaders(id string, headers map[string]HeaderValue) error {
	if len(headers) > MaxProbeHeaders {
		return configError("resource %q probe has more than %d headers", id, MaxProbeHeaders)
	}
	for name, value := range headers {
		if !headerName.MatchString(name) || slices.Contains(reservedHeaders, http.CanonicalHeaderKey(name)) {
			return configError("resource %q probe header %q is invalid or reserved", id, name)
		}
		if e := validateHeaderValue(id, name, value); e != nil {
			return e
		}
	}
	return nil
}

func validateHeaderValue(id, name string, value HeaderValue) error {
	sources := 0
	for _, set := range []bool{value.File != "", value.Value != "", value.OAuth2 != nil} {
		if set {
			sources++
		}
	}
	if sources != 1 || len(value.Prefix) > 32 || len(value.Value) > 256 || hasControl(value.Value+value.Prefix) {
		return configError("resource %q probe header %q needs exactly one of file, value or oauth2", id, name)
	}
	if value.OAuth2 != nil && !validOAuth2(value.OAuth2) {
		return configError("resource %q probe header %q oauth2 needs an https token_url, client_id and client_secret_file", id, name)
	}
	if value.Value != "" && sensitiveName(name) {
		return configError("resource %q probe header %q looks like a credential; read it from a mounted file", id, name)
	}
	return nil
}

func sensitiveName(name string) bool {
	lower := strings.ToLower(name)
	for _, fragment := range sensitiveFragments {
		if strings.Contains(lower, fragment) {
			return true
		}
	}
	return false
}

func validateGroups(groups []GroupConfig, known map[string]bool) error {
	if len(groups) > MaxGroups {
		return configError("more than %d groups", MaxGroups)
	}
	seen := map[string]bool{}
	for _, g := range groups {
		if !identifier.MatchString(g.ID) || seen[g.ID] || len(g.Members) == 0 || len(g.Members) > MaxGroupMembers {
			return configError("group %q must have a unique valid id and 1..%d members", g.ID, MaxGroupMembers)
		}
		seen[g.ID] = true
		if e := validateMembers(g, known); e != nil {
			return e
		}
	}
	return nil
}

func validateMembers(g GroupConfig, known map[string]bool) error {
	members := map[string]bool{}
	for _, member := range g.Members {
		if !known[member] || members[member] {
			return configError("group %q member %q is unknown or repeated", g.ID, member)
		}
		members[member] = true
	}
	return nil
}
