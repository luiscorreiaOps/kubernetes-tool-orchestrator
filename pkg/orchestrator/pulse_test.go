package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
)

func pulseRegistry(t *testing.T) *pulse.Registry {
	t.Helper()
	c := &pulse.Config{Enabled: true, AutoTargets: true, Resources: []pulse.ResourceConfig{
		{ID: "primary", Kind: pulse.KindLLM, AcceptReports: true}, {ID: "fallback", Kind: pulse.KindLLM, AcceptReports: true}, {ID: "silent", Kind: pulse.KindLLM},
	}, Groups: []pulse.GroupConfig{{ID: "chat", Members: []string{"primary", "fallback"}}}}
	r, e := pulse.New(c, pulse.Options{Targets: map[string]pulse.TargetInfo{"worker": {Kind: pulse.KindMCP}}})
	if e != nil {
		t.Fatal(e)
	}
	return r
}

type eventLog struct {
	mu     sync.Mutex
	events []Event
}

func (l *eventLog) Observe(e Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func pulseServer(t *testing.T, registry *pulse.Registry, change func(*Options)) *Server {
	t.Helper()
	c := fixture(t, nil, func(o *Options) {
		o.Pulse = registry
		if change != nil {
			change(o)
		}
	})
	return &Server{Core: c, Auth: AuthenticatorFunc(func(_ context.Context, r *http.Request) (Subject, error) {
		if r.Header.Get(authorizationHeader) != runtimeToken {
			return Subject{}, errors.New("token")
		}
		return subject, nil
	})}
}

func pulseRequest(s http.Handler, method, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set(authorizationHeader, runtimeToken)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestPulseRecordsExecutionsAndTransitions(t *testing.T) {
	registry := pulseRegistry(t)
	events := &eventLog{}
	s := pulseServer(t, registry, func(o *Options) { o.Observer = events })
	if _, e := s.Core.Execute(context.Background(), subject, call); e != nil {
		t.Fatal(e)
	}
	view, _ := registry.Local("")
	states := map[string]pulse.State{}
	for _, status := range view.Resources {
		states[status.ID] = status.State
	}
	if states["target:worker"] != pulse.StateOperational || states[pulse.OrchestratorID] != pulse.StateOperational {
		t.Fatal(states)
	}
	found := false
	for _, e := range events.events {
		found = found || (e.Component == "pulse" && e.Outcome == "pulse_state_changed" && e.Resource == "target:worker" && e.ToState == "operational" && e.Reason == "healthy")
	}
	if !found {
		t.Fatal(events.events)
	}
	var metrics bytes.Buffer
	s.Core.Metrics(&metrics)
	if !strings.Contains(metrics.String(), `tool_orchestrator_pulse_state{resource="target:worker",state="operational"} 1`) {
		t.Fatal(metrics.String())
	}
	s.Core.Close()
	if status := mustStatus(t, registry, pulse.OrchestratorID); status.State != pulse.StateOffline {
		t.Fatal(status)
	}
	silent := pulseServer(t, pulseRegistry(t), nil)
	if silent.Core.Pulse() == nil || fixture(t, nil, nil).Pulse() != nil {
		t.Fatal("pulse accessor")
	}
}

func mustStatus(t *testing.T, registry *pulse.Registry, id string) pulse.Status {
	t.Helper()
	view, _ := registry.Local("")
	for _, status := range view.Resources {
		if status.ID == id {
			return status
		}
	}
	t.Fatal("missing", id)
	return pulse.Status{}
}

func TestPulseOutcomes(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	background := context.Background()
	cases := []struct {
		ctx      context.Context
		e        error
		outcome  pulse.Outcome
		recorded bool
	}{
		{cancelled, nil, 0, false}, {background, nil, pulse.OutcomeOK, true},
		{background, fail("timeout", "t"), pulse.OutcomeTimeout, true}, {background, fail("overloaded", "o"), pulse.OutcomeRateLimited, true},
		{background, fail("unavailable", "u"), pulse.OutcomeUnavailable, true}, {background, fail("forbidden", "f"), 0, false},
		{background, errors.New("downstream"), pulse.OutcomeError, true},
	}
	for i, tc := range cases {
		if outcome, recorded := pulseOutcome(tc.ctx, tc.e); outcome != tc.outcome || recorded != tc.recorded {
			t.Fatal(i, outcome, recorded)
		}
	}
	registry := pulseRegistry(t)
	c := pulseServer(t, registry, nil).Core
	c.recordPulse(background, "worker", time.Now(), fail("forbidden", "f"))
	if mustStatus(t, registry, "target:worker").Samples != 0 {
		t.Fatal("recorded a policy denial")
	}
	plain := errors.New("plain")
	if pulseFailure(plain) != plain || Code(pulseFailure(&pulse.Error{Code: "not_found", Message: "x"})) != "not_found" {
		t.Fatal("pulse failure mapping")
	}
}

func TestPulseHTTPRoutes(t *testing.T) {
	s := pulseServer(t, pulseRegistry(t), nil)
	cases := []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/v1/pulse", "", 200}, {"GET", "/v1/pulse?group=chat", "", 200}, {"GET", "/v1/pulse?group=missing", "", 404},
		{"GET", "/v1/pulse/recommend", "", 400}, {"GET", "/v1/pulse/recommend?group=missing", "", 404}, {"GET", "/v1/pulse/recommend?group=chat", "", 200},
		{"POST", "/v1/pulse/report", `{"samples":[{"resource_id":"primary","outcome":"ok","latency_ms":12}]}`, 200},
		{"POST", "/v1/pulse/report", `{"samples":[{"resource_id":"silent","outcome":"ok"}]}`, 403},
		{"POST", "/v1/pulse/report", `{"samples":[{"resource_id":"primary","outcome":"ok","extra":1}]}`, 400},
		{"POST", "/v1/pulse/report", `{"samples":[]}`, 400},
	}
	for _, tc := range cases {
		if w := pulseRequest(s, tc.method, tc.path, tc.body); w.Code != tc.status {
			t.Fatal(tc.method, tc.path, w.Code, w.Body.String())
		}
	}
	var recommendation pulse.Recommendation
	w := pulseRequest(s, "GET", "/v1/pulse/recommend?group=chat", "")
	if json.Unmarshal(w.Body.Bytes(), &recommendation) != nil || recommendation.Recommended == nil || *recommendation.Recommended != "primary" {
		t.Fatal(w.Body.String())
	}
	disabled := pulseServer(t, nil, nil)
	for _, path := range []string{"/v1/pulse", "/v1/pulse/recommend?group=chat"} {
		if w := pulseRequest(disabled, "GET", path, ""); w.Code != 404 {
			t.Fatal(path, w.Code)
		}
	}
	if w := pulseRequest(disabled, "POST", "/v1/pulse/report", `{"samples":[]}`); w.Code != 404 {
		t.Fatal(w.Code)
	}
}

func rpcPulseCall(s http.Handler, arguments string) *httptest.ResponseRecorder {
	params := `{"name":"tool_orchestrator_pulse"}`
	if arguments != "" {
		params = `{"name":"tool_orchestrator_pulse","arguments":` + arguments + `}`
	}
	return pulseRequest(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":`+params+`}`)
}

func TestPulseMetaTool(t *testing.T) {
	s := pulseServer(t, pulseRegistry(t), nil)
	if w := pulseRequest(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); !strings.Contains(w.Body.String(), pulseToolName) {
		t.Fatal(w.Body.String())
	}
	cases := map[string]string{"": `\"resources\"`, `{}`: `\"resources\"`, `{"group":"chat"}`: `\"recommendation\"`, `{"resource_id":"primary"}`: `\"id\":\"primary\"`,
		`{"group":"missing"}`: `"code":"not_found"`, `{"resource_id":"missing"}`: `"code":"not_found"`, `{"other":1}`: `"code":"invalid_arguments"`}
	for arguments, want := range cases {
		if w := rpcPulseCall(s, arguments); !strings.Contains(w.Body.String(), want) {
			t.Fatal(arguments, w.Body.String())
		}
	}
	disabled := pulseServer(t, nil, nil)
	if w := pulseRequest(disabled, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); strings.Contains(w.Body.String(), pulseToolName) {
		t.Fatal("listed pulse while disabled")
	}
	if w := rpcPulseCall(disabled, `{}`); !strings.Contains(w.Body.String(), "invalid_arguments") {
		t.Fatal(w.Body.String())
	}
}

type peerList struct{ addresses []string }

func (p peerList) Contains(_ context.Context, address string) bool {
	for _, a := range p.addresses {
		if a == address {
			return true
		}
	}
	return false
}

func (p peerList) Addresses(context.Context) []string { return p.addresses }

func TestPulseMergesPeerReplicas(t *testing.T) {
	peerRegistry := pulseRegistry(t)
	if _, e := peerRegistry.Report(pulse.Reporter{Tenant: "t", Actor: "a"}, []pulse.ReportSample{{ResourceID: "primary", Outcome: "unavailable"}}); e != nil {
		t.Fatal(e)
	}
	peer := httptest.NewTLSServer(pulseServer(t, peerRegistry, nil))
	defer peer.Close()
	broken := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "/v1/pulse")
		w.WriteHeader(http.StatusFound)
	}))
	defer broken.Close()
	dead := httptest.NewTLSServer(http.NotFoundHandler())
	dead.Close()
	self := "10.0.0.1:8080"
	address := func(s *httptest.Server) string { return s.Listener.Addr().String() }
	peers := peerList{[]string{self, address(peer), address(broken), address(dead), "bad host"}}
	localRegistry := pulseRegistry(t)
	_, _ = localRegistry.Report(pulse.Reporter{Tenant: "t", Actor: "a"}, []pulse.ReportSample{{ResourceID: "primary", Outcome: "ok"}})
	s := pulseServer(t, localRegistry, func(o *Options) {
		options := smallLargeOptions()
		options.Self, options.Peers = self, peers
		o.LargeResults = &options
	})
	s.PeerClient = testTLSPeerClient(peer)
	var view pulse.View
	r := httptest.NewRequest("GET", "/v1/pulse?group=chat", nil)
	r.Header.Set(authorizationHeader, runtimeToken)
	r.Header.Set("X-Tenant-ID", subject.TenantID)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if json.Unmarshal(w.Body.Bytes(), &view) != nil || !view.Partial || view.Replicas != 2 || view.Resources[0].State != pulse.StateDegraded || view.Resources[0].Samples != 2 {
		t.Fatal(w.Body.String())
	}
	if len(view.Groups) != 1 || view.Groups[0].Summary != "1/2 models available" {
		t.Fatal(view.Groups)
	}
}

func TestPulsePeers(t *testing.T) {
	many := []string{}
	for i := range maxPulsePeers + 4 {
		many = append(many, fmt.Sprintf("10.0.0.%d:8080", i))
	}
	cases := []struct {
		change func(*Options)
		want   int
	}{
		{nil, 0},
		{func(o *Options) { options := smallLargeOptions(); o.LargeResults = &options }, 0},
		{func(o *Options) {
			options := smallLargeOptions()
			options.Self, options.Peers = "10.9.9.9:8080", &peerSet{}
			o.LargeResults = &options
		}, 0},
		{func(o *Options) {
			options := smallLargeOptions()
			options.Self, options.Peers = "10.9.9.9:8080", peerList{many}
			o.LargeResults = &options
		}, maxPulsePeers},
	}
	for i, tc := range cases {
		if got := len(fixture(t, nil, tc.change).pulsePeers(context.Background())); got != tc.want {
			t.Fatal(i, got)
		}
	}
}
