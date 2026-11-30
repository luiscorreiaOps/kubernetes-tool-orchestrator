package pulse

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)} }

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func llm(id string) ResourceConfig {
	return ResourceConfig{ID: id, Kind: KindLLM, AcceptReports: true}
}

func build(t *testing.T, c *Config, o Options) *Registry {
	t.Helper()
	r, e := New(c, o)
	if e != nil {
		t.Fatal(e)
	}
	return r
}

func TestNewDisabled(t *testing.T) {
	for _, c := range []*Config{nil, {}} {
		if r, e := New(c, Options{}); r != nil || e != nil {
			t.Fatal(r, e)
		}
	}
}

func probeResource(p ProbeConfig) ResourceConfig {
	r := llm("probed")
	r.Probe = &p
	return r
}

var secureURL = "https://models.example.test/v1/models"

func invalidResources() []ResourceConfig {
	long := strings.Repeat("x", MaxNameBytes+1)
	return []ResourceConfig{
		{ID: "Bad", Kind: KindLLM}, {ID: OrchestratorID, Kind: KindLLM}, {ID: "target:x", Kind: KindLLM}, {ID: "a", Kind: "gpu"},
		{ID: "a", Kind: KindLLM, Name: long}, {ID: "a", Kind: KindLLM, Name: "a\nb"},
		{ID: "a", Kind: KindLLM, Groups: []string{"1", "2", "3", "4", "5", "6", "7", "8", "9"}}, {ID: "a", Kind: KindLLM, Groups: []string{"Bad"}},
		{ID: "a", Kind: KindLLM, Thresholds: Thresholds{DegradedLatencyMS: -1}}, {ID: "a", Kind: KindLLM, Thresholds: Thresholds{OfflineAfterFailures: 101}},
		{ID: "a", Kind: KindLLM, Thresholds: Thresholds{ErrorRateDegraded: 1.5}}, {ID: "a", Kind: KindLLM, Thresholds: Thresholds{WindowSeconds: 10}},
	}
}

func invalidProbes() []ProbeConfig {
	body := json.RawMessage(`{"max_tokens":1}`)
	return []ProbeConfig{
		{Type: "ping"}, {Type: ProbeHTTP, URL: secureURL, IntervalSeconds: 5}, {Type: ProbeInference, URL: secureURL, Body: body, IntervalSeconds: 60},
		{Type: ProbeHTTP, URL: secureURL, TimeoutSeconds: 11}, {Type: ProbeTCP, Address: "host"}, {Type: ProbeTCP, Address: "host:0"}, {Type: ProbeTCP, Address: ":80"},
		{Type: ProbeTCP, Address: "host:80", URL: secureURL}, {Type: ProbeHTTP, URL: "http://plain.test"}, {Type: ProbeHTTP, URL: "https://user@x.test"},
		{Type: ProbeHTTP, URL: "/relative"}, {Type: ProbeHTTP, URL: "%"}, {Type: ProbeHTTP, URL: "https://x.test/#f"}, {Type: ProbeHTTP, URL: secureURL, Address: "x:1"},
		{Type: ProbeInference, URL: secureURL}, {Type: ProbeInference, URL: secureURL, Body: json.RawMessage(`{`)}, {Type: ProbeInference, URL: secureURL, Method: "GET", Body: body},
		{Type: ProbeMCP, URL: secureURL, Method: "GET"}, {Type: ProbeHTTP, URL: secureURL, Method: "PUT"}, {Type: ProbeHTTP, URL: secureURL, Body: body},
		{Type: ProbeHTTP, URL: secureURL, ExpectedStatus: []int{99}}, {Type: ProbeHTTP, URL: secureURL, ExpectedTools: []string{"x"}},
		{Type: ProbeMCP, URL: secureURL, ExpectedTools: []string{""}}, {Type: ProbeHTTP, URL: secureURL, Headers: map[string]HeaderValue{"Host": {Value: "x"}}},
		{Type: ProbeHTTP, URL: secureURL, Headers: map[string]HeaderValue{"X-Api-Key": {Value: "inline"}}}, {Type: ProbeHTTP, URL: secureURL, Headers: map[string]HeaderValue{"X-A": {}}},
		{Type: ProbeHTTP, URL: secureURL, Headers: map[string]HeaderValue{"X-A": {Value: "a\r\nb"}}}, {Type: ProbeHTTP, URL: secureURL, Headers: manyHeaders()},
	}
}

func manyHeaders() map[string]HeaderValue {
	out := map[string]HeaderValue{}
	for i := range MaxProbeHeaders + 1 {
		out[fmt.Sprintf("X-H%d", i)] = HeaderValue{Value: "v"}
	}
	return out
}

func TestInvalidConfigurations(t *testing.T) {
	configs := []*Config{{Enabled: true, WindowSeconds: 5}, {Enabled: true, Resources: []ResourceConfig{llm("a"), llm("a")}},
		{Enabled: true, Targets: map[string]string{"missing": "a"}}, {Enabled: true, Groups: []GroupConfig{{ID: "g"}}},
		{Enabled: true, Resources: []ResourceConfig{llm("a")}, Groups: []GroupConfig{{ID: "g", Members: []string{"a", "a"}}}},
		{Enabled: true, Resources: []ResourceConfig{llm("a")}, Groups: []GroupConfig{{ID: "g", Members: []string{"a"}}, {ID: "g", Members: []string{"a"}}}},
		{Enabled: true, MCPProbeIntervalSeconds: 5}}
	for _, r := range invalidResources() {
		configs = append(configs, &Config{Enabled: true, Resources: []ResourceConfig{r}})
	}
	for _, p := range invalidProbes() {
		configs = append(configs, &Config{Enabled: true, Resources: []ResourceConfig{probeResource(p)}})
	}
	for i, c := range configs {
		if _, e := New(c, Options{}); e == nil || !strings.HasPrefix(e.Error(), "pulse: ") {
			t.Fatal("accepted invalid configuration", i, e)
		}
	}
}

func TestLimitsAndOptions(t *testing.T) {
	many := &Config{Enabled: true}
	for i := range MaxResources + 1 {
		many.Resources = append(many.Resources, llm(fmt.Sprintf("r%d", i)))
	}
	if _, e := New(many, Options{}); e == nil {
		t.Fatal("accepted too many resources")
	}
	groups := &Config{Enabled: true, Resources: []ResourceConfig{llm("a")}}
	for i := range MaxGroups + 1 {
		groups.Groups = append(groups.Groups, GroupConfig{ID: fmt.Sprintf("g%d", i), Members: []string{"a"}})
	}
	if _, e := New(groups, Options{}); e == nil {
		t.Fatal("accepted too many groups")
	}
	joined := &Config{Enabled: true, Groups: groups.Groups[:MaxGroups]}
	joined.Resources = []ResourceConfig{{ID: "a", Kind: KindLLM, Groups: []string{"extra"}}}
	if _, e := New(joined, Options{}); e == nil {
		t.Fatal("accepted too many groups through memberships")
	}
	if _, e := New(&Config{Enabled: true}, Options{Outbound: egress.Config{ProxyURL: "ftp://proxy"}}); e == nil {
		t.Fatal("accepted invalid outbound policy")
	}
	mcp := &Config{Enabled: true, Resources: []ResourceConfig{{ID: "docs", Kind: KindMCP, Probe: &ProbeConfig{Type: ProbeMCP, URL: secureURL}}}}
	if _, e := New(mcp, Options{}); e == nil {
		t.Fatal("mcp probe without a lister")
	}
	if r := build(t, &Config{Enabled: true}, Options{}); r.now == nil || r.window != DefaultWindow {
		t.Fatal("defaults")
	}
}

func TestValidConfiguration(t *testing.T) {
	c := &Config{Enabled: true, AutoTargets: true, ProbeMCPTargets: true, WindowSeconds: 120, Targets: map[string]string{"chat": "primary"},
		Resources: []ResourceConfig{
			{ID: "primary", Kind: KindLLM, Name: "Primary model", Groups: []string{"chat-models"}, Thresholds: Thresholds{DegradedLatencyMS: 2000, OfflineAfterFailures: 2, ErrorRateDegraded: 0.5, WindowSeconds: 60},
				Probe: &ProbeConfig{Type: ProbeHTTP, URL: secureURL, Method: "HEAD", ExpectedStatus: []int{200, 401}, Headers: map[string]HeaderValue{"X-Api-Key": {File: "/run/key"}, "Api-Version": {Value: "1"}}}},
			{ID: "cheap", Kind: KindLLM, Groups: []string{"chat-models", "chat-models"}, Probe: &ProbeConfig{Type: ProbeInference, URL: secureURL, Body: json.RawMessage(`{}`)}},
			{ID: "cache", Kind: KindCustom, Probe: &ProbeConfig{Type: ProbeTCP, Address: "cache.local:6379"}},
			{ID: "docs", Kind: KindMCP, Probe: &ProbeConfig{Type: ProbeMCP, URL: "http://docs.local/mcp", AllowHTTP: true, ExpectedTools: []string{"search"}}},
		},
		Groups: []GroupConfig{{ID: "fallback", Members: []string{"cheap", "primary"}}}}
	targets := map[string]TargetInfo{"chat": {Kind: KindHTTP}, "wiki": {Kind: KindMCP, URL: "http://wiki/mcp"}, "crm": {Kind: KindHTTP}, "cli": {Kind: "toolorchestrator"}}
	r := build(t, c, Options{Targets: targets, MCP: listerFunc(nil)})
	if len(r.order) != 8 || r.targets["chat"].id != "primary" || r.byID["target:wiki"].probeType != ProbeMCP || r.byID["target:cli"].kind != KindTool {
		t.Fatal(len(r.order), r.targets)
	}
	if p := r.byID["primary"]; p.degradedLatency != 2*time.Second || p.offlineAfter != 2 || p.errorRate != 0.5 || p.window != time.Minute {
		t.Fatal("thresholds", p)
	}
	if r.byID["cheap"].window != 2*time.Minute || len(r.groupByID["chat-models"].members) != 2 || len(r.groups) != 2 {
		t.Fatal("window or groups")
	}
	if len(r.prober.jobs) != 5 {
		t.Fatal("probe jobs", len(r.prober.jobs))
	}
}

func TestAutoTargetIdentifiers(t *testing.T) {
	c := &Config{Enabled: true, AutoTargets: true}
	if _, e := New(c, Options{Targets: map[string]TargetInfo{"Upper": {Kind: KindHTTP}}}); e == nil {
		t.Fatal("accepted an invalid auto target id")
	}
	c.Targets = map[string]string{"Upper": "mapped"}
	c.Resources = []ResourceConfig{llm("mapped")}
	if _, e := New(c, Options{Targets: map[string]TargetInfo{"Upper": {Kind: KindHTTP}}}); e != nil {
		t.Fatal(e)
	}
	many := map[string]TargetInfo{}
	for i := range MaxResources + 1 {
		many[fmt.Sprintf("t%d", i)] = TargetInfo{Kind: KindHTTP}
	}
	if _, e := New(&Config{Enabled: true, AutoTargets: true}, Options{Targets: many}); e == nil {
		t.Fatal("accepted too many auto targets")
	}
	if r := build(t, &Config{Enabled: true}, Options{Targets: many}); len(r.targets) != 0 {
		t.Fatal("targets bound without auto_targets")
	}
}
