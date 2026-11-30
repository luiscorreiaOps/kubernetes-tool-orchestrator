package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
)

// pausedFlags pauses the native tools in paused (for the agents in agents,
// or everyone when agents is empty) and allows every other tool.
type pausedFlags struct {
	mu     sync.Mutex
	paused map[string]bool
	agents map[string]bool
	err    error
}

func (p *pausedFlags) EvaluateTool(_ context.Context, s Subject, e Entry) (ToolFlagDecision, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	decision := enabledFlag()
	if p.paused[e.ID] && (len(p.agents) == 0 || p.agents[s.AgentID]) {
		decision.Allowed = false
	}
	return decision, p.err
}

func (p *pausedFlags) set(paused ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.paused = map[string]bool{}
	for _, name := range paused {
		p.paused[name] = true
	}
}

// Every native tool can be enabled in configuration and paused at runtime for
// maintenance: it leaves the tool list, its calls answer unavailable, and
// catalog tools keep working.
func TestNativeToolsCanBePausedForMaintenance(t *testing.T) {
	flags := &pausedFlags{}
	registry, e := pulse.New(&pulse.Config{Enabled: true}, pulse.Options{})
	if e != nil {
		t.Fatal(e)
	}
	c, _, _ := secretCore(t, newFakeBroker(), nil, func(o *Options) {
		o.ToolFlags = flags
		o.Pulse = registry
		o.Schedules = scheduleBackendFunc(okSchedule)
		o.Standards = fakeStandards{check: passed, enforce: func(string, json.RawMessage) (*StandardResponse, error) { return nil, nil }}
		o.LargeResults = &LargeResultOptions{}
	})
	s := &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	listed := func() string {
		return request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`).Body.String()
	}
	natives := []string{GetVaultToolName, ReadResultToolName, pulseToolName, GetScheduleToolName, GetStandardToolName}
	checkListed(t, listed(), natives, true)
	flags.set(natives...)
	list := listed()
	checkListed(t, list, natives, false)
	checkListed(t, list, []string{"tool_orchestrator_search_tools", "tool_orchestrator_execute_tool"}, true)
	_, e = c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: "id-a"})
	checkPaused(t, e)
	_, e = c.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"})
	checkPaused(t, e)
	_, e = c.GetStandard(t.Context(), subject, StandardRequest{Profile: "frontend"})
	checkPaused(t, e)
	for _, call := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + pulseToolName + `","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + ReadResultToolName + `","arguments":{"result_ref":"x"}}}`,
	} {
		if w := request(s, "POST", "/mcp", call); !strings.Contains(w.Body.String(), "paused by the operator") {
			t.Fatal(w.Body.String())
		}
	}
	if w := request(s, "POST", "/v1/results/read", `{"result_ref":"x"}`); w.Code != 503 {
		t.Fatal(w.Code, w.Body.String())
	}
	// Catalog tools are unaffected by a native pause.
	if _, e = c.Execute(t.Context(), subject, call); e != nil {
		t.Fatal(e)
	}
	flags.set()
	if _, e = c.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"}); e != nil {
		t.Fatal("resumed tool still paused", e)
	}
}

func checkListed(t *testing.T, list string, names []string, want bool) {
	t.Helper()
	for _, name := range names {
		if strings.Contains(list, `"name":"`+name+`"`) != want {
			t.Fatal(name, "listed:", !want)
		}
	}
}

func checkPaused(t *testing.T, e error) {
	t.Helper()
	var refused *Error
	if !errors.As(e, &refused) || refused.Code != codeUnavailable || refused.Reason != ReasonNativeToolPaused || !strings.Contains(refused.Message, "maintenance") {
		t.Fatal(e)
	}
}

// A pause can select agents, like any flag; a flag source that cannot answer
// fails closed for the native tools too.
func TestNativePauseSelectsAgentsAndFailsClosed(t *testing.T) {
	flags := &pausedFlags{agents: map[string]bool{"intern-bot": true}}
	flags.set(GetScheduleToolName)
	c := fixture(t, nil, func(o *Options) {
		o.ToolFlags = flags
		o.Schedules = scheduleBackendFunc(okSchedule)
	})
	intern := subject
	intern.AgentID = "intern-bot"
	if _, e := c.GetSchedule(t.Context(), intern, ScheduleRequest{Action: "list"}); Code(e) != codeUnavailable {
		t.Fatal(e)
	}
	if _, e := c.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"}); e != nil {
		t.Fatal("another agent was paused", e)
	}
	flags.err = errors.New("flag source down")
	if _, e := c.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"}); Code(e) != codeUnavailable {
		t.Fatal(e)
	}
	// Discovery and execution are not native pausable tools.
	if e := c.NativeToolAvailable(t.Context(), subject, "tool_orchestrator_execute_tool"); e != nil {
		t.Fatal(e)
	}
	// Without a flag source nothing is paused, unless required_tools names it.
	plain := fixture(t, nil, func(o *Options) { o.Schedules = scheduleBackendFunc(okSchedule) })
	if e := plain.NativeToolAvailable(t.Context(), subject, GetScheduleToolName); e != nil {
		t.Fatal(e)
	}
	required := fixture(t, nil, func(o *Options) {
		o.Schedules = scheduleBackendFunc(okSchedule)
		o.RequiredFlagTools = []string{GetScheduleToolName}
	})
	if e := required.NativeToolAvailable(t.Context(), subject, GetScheduleToolName); Code(e) != codeUnavailable {
		t.Fatal(e)
	}
}
