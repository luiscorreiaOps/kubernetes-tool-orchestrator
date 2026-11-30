package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
)

// scheduleBackendFunc adapts a function to ScheduleBackend.
type scheduleBackendFunc func(context.Context, Subject, ScheduleRequest) (ScheduleResponse, error)

func (f scheduleBackendFunc) Schedule(ctx context.Context, s Subject, in ScheduleRequest) (ScheduleResponse, error) {
	return f(ctx, s, in)
}

func okSchedule(context.Context, Subject, ScheduleRequest) (ScheduleResponse, error) {
	return ScheduleResponse{OK: true, Schedule: &ScheduleView{ScheduleID: strings.Repeat("a", 64)}}, nil
}

func scheduleServer(t *testing.T, backend ScheduleBackend, change func(*Options)) (*Server, *eventLog) {
	t.Helper()
	log := &eventLog{}
	c := taskCore(t, func(o *Options) {
		o.Schedules = backend
		o.Observer = log
		if change != nil {
			change(o)
		}
	})
	return &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}, log
}

func TestGetScheduleIsListedOnlyWhenEnabled(t *testing.T) {
	plain := &Server{Core: fixture(t, nil, nil), Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	if w := request(plain, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); strings.Contains(w.Body.String(), GetScheduleToolName) {
		t.Fatal("listed while disabled")
	}
	if w := request(plain, "POST", "/v1/get-schedule", `{"action":"list"}`); w.Code != 403 {
		t.Fatal(w.Code)
	}
	if _, e := plain.Core.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"}); Code(e) != codeForbidden {
		t.Fatal(e)
	}
	s, _ := scheduleServer(t, scheduleBackendFunc(okSchedule), nil)
	if w := request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); !strings.Contains(w.Body.String(), `"name":"`+GetScheduleToolName+`"`) {
		t.Fatal(w.Body.String())
	}
	var schema map[string]any
	if json.Unmarshal(GetScheduleTool().Schema, &schema) != nil {
		t.Fatal("invalid schema")
	}
}

func TestGetScheduleRouteAndMCP(t *testing.T) {
	var seen []ScheduleRequest
	s, log := scheduleServer(t, scheduleBackendFunc(func(ctx context.Context, got Subject, in ScheduleRequest) (ScheduleResponse, error) {
		if got != subject {
			return ScheduleResponse{}, errors.New("subject changed")
		}
		seen = append(seen, in)
		return okSchedule(ctx, got, in)
	}), nil)
	w := request(s, "POST", "/v1/get-schedule", `{"action":"create","kind":"remind","text":"Call the supplier","at":"2026-12-08T15:00"}`)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"ok":true`) {
		t.Fatal(w.Code, w.Body.String())
	}
	w = request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+GetScheduleToolName+`","arguments":{"action":"explain","schedule_id":"x"}}}`)
	if !strings.Contains(w.Body.String(), `"isError":false`) || len(seen) != 2 || seen[1].ScheduleID != "x" {
		t.Fatal(w.Body.String())
	}
	for _, body := range []string{`{"action":"list","owner":"bruno"}`, `{`} {
		if w = request(s, "POST", "/v1/get-schedule", body); w.Code != 400 {
			t.Fatal(body, w.Code)
		}
	}
	if w = request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+GetScheduleToolName+`","arguments":{"owner":"bruno"}}}`); !strings.Contains(w.Body.String(), "invalid get_schedule arguments") {
		t.Fatal(w.Body.String())
	}
	checkCreateAndExplainAudit(t, log)
}

func checkCreateAndExplainAudit(t *testing.T, log *eventLog) {
	t.Helper()
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.events) != 2 {
		t.Fatal(log.events)
	}
	create, explain := log.events[0], log.events[1]
	if create.Component != "get_schedule" || create.Operation != "create" || create.Outcome != "ok" || create.ScheduleID != strings.Repeat("a", 64) || create.ToolID != GetScheduleToolName {
		t.Fatalf("%+v", create)
	}
	if explain.Operation != "explain" || explain.ScheduleID == "" {
		t.Fatalf("%+v", explain)
	}
	raw, _ := json.Marshal(log.events)
	if strings.Contains(string(raw), "supplier") {
		t.Fatal("audit carries the text")
	}
}

func TestGetScheduleRefusalsAndErrors(t *testing.T) {
	var backendErr error
	refuse := false
	s, log := scheduleServer(t, scheduleBackendFunc(func(ctx context.Context, got Subject, in ScheduleRequest) (ScheduleResponse, error) {
		if refuse {
			return ScheduleRefusal("limit_reached", "full"), nil
		}
		if backendErr != nil {
			return ScheduleResponse{}, backendErr
		}
		return okSchedule(ctx, got, in)
	}), func(o *Options) { o.ScheduleAgents = []string{subject.AgentID} })
	c := s.Core
	if _, e := c.GetSchedule(t.Context(), Subject{}, ScheduleRequest{Action: "list"}); Code(e) != codeUnauthorized {
		t.Fatal(e)
	}
	other := subject
	other.AgentID = "intruder"
	if out, e := c.GetSchedule(t.Context(), other, ScheduleRequest{Action: "list"}); e != nil || out.Error != "agent_not_allowed" {
		t.Fatal(out, e)
	}
	delegated := withDelegation(t.Context(), []Subject{subject, other})
	if out, _ := c.GetSchedule(delegated, subject, ScheduleRequest{Action: "list"}); out.Error != "delegated_context" {
		t.Fatal(out)
	}
	if out, _ := c.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "create", Kind: "task", TaskPlan: &TaskPlan{}}); out.Error != "invalid_task_plan" {
		t.Fatal(out)
	}
	refuse = true
	if out, _ := c.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "nonsense"}); out.Error != "limit_reached" {
		t.Fatal(out)
	}
	refuse = false
	backendErr = errors.New("socket closed")
	if _, e := c.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"}); Code(e) != codeUnavailable {
		t.Fatal(e)
	}
	backendErr = &Error{Code: codeOverloaded, Message: "busy"}
	if _, e := c.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"}); Code(e) != codeOverloaded {
		t.Fatal(e)
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	outcomes := []string{}
	for _, e := range log.events {
		outcomes = append(outcomes, e.Operation+"/"+e.Outcome+"/"+e.ErrorReason)
	}
	want := "list/refused/agent_not_allowed,list/refused/delegated_context,create/refused/invalid_task_plan,invalid/refused/limit_reached,list/unavailable/unavailable,list/overloaded/overloaded"
	if strings.Join(outcomes, ",") != want {
		t.Fatal(outcomes)
	}
}

func withDelegation(ctx context.Context, chain []Subject) context.Context {
	ancestors := make([]taskAncestor, 0, len(chain))
	for _, s := range chain {
		ancestors = append(ancestors, taskAncestor{subject: s})
	}
	return context.WithValue(ctx, taskContextKey{}, &Task{ancestors: ancestors})
}

func TestScheduleAgentsOptionIsChecked(t *testing.T) {
	for _, change := range []func(*Options){
		func(o *Options) { o.ScheduleAgents = []string{"a"} },
		func(o *Options) {
			o.Schedules = scheduleBackendFunc(okSchedule)
			o.ScheduleAgents = make([]string, MaxScheduleAgents+1)
		},
		func(o *Options) { o.Schedules = scheduleBackendFunc(okSchedule); o.ScheduleAgents = []string{""} },
	} {
		o := Options{Registry: &fakeRegistry{}, Executor: executeFunc(nil)}
		change(&o)
		if _, e := New(o); e == nil {
			t.Fatal("invalid schedule agents accepted")
		}
	}
}

// A task plan is checked against the caller's current permissions before it
// is stored: delegation edges, tool scopes and the policy ceilings.
func TestScheduledTaskPlanIsCheckedAtCreation(t *testing.T) {
	stored := 0
	s, _ := scheduleServer(t, scheduleBackendFunc(func(ctx context.Context, got Subject, in ScheduleRequest) (ScheduleResponse, error) {
		stored++
		return okSchedule(ctx, got, in)
	}), nil)
	body := func(plan TaskPlan) string {
		raw, _ := json.Marshal(ScheduleRequest{Action: "create", Kind: "task", Text: "Summarize", At: "2026-12-08T06:00", TaskPlan: &plan})
		return string(raw)
	}
	if w := request(s, "POST", "/v1/get-schedule", body(validPlan())); !strings.Contains(w.Body.String(), "task_plans_disabled") {
		t.Fatal(w.Body.String())
	}
	s.TaskPolicies = planPolicyFunc(func(context.Context, Subject) (TaskPolicy, error) { return TaskPolicy{}, errors.New("private") })
	if w := request(s, "POST", "/v1/get-schedule", body(validPlan())); !strings.Contains(w.Body.String(), "task_plan_refused") || strings.Contains(w.Body.String(), "private") {
		t.Fatal(w.Body.String())
	}
	s.TaskPolicies = planPolicyFunc(func(context.Context, Subject) (TaskPolicy, error) { return taskPolicy(), nil })
	outside := validPlan()
	outside.Nodes[0].Calls[0].ToolID = "not-in-scope"
	unknownParent := validPlan()
	unknownParent.Nodes[1].ParentID = "missing"
	tooMany := validPlan()
	tooMany.Calls = append(tooMany.Calls, BatchCall{CallID: "r2", Call: call}, BatchCall{CallID: "r3", Call: call}, BatchCall{CallID: "r4", Call: call}, BatchCall{CallID: "r5", Call: call}, BatchCall{CallID: "r6", Call: call}, BatchCall{CallID: "r7", Call: call})
	rootOutside := validPlan()
	rootOutside.Calls[0].ToolID = "not-bound"
	badAgent := validPlan()
	badAgent.Nodes[0].AgentID = "not-allowed"
	for name, plan := range map[string]TaskPlan{"outside": outside, "parent": unknownParent, "budget": tooMany, "root": rootOutside, "agent": badAgent, "empty": {}} {
		if w := request(s, "POST", "/v1/get-schedule", body(plan)); !strings.Contains(w.Body.String(), "task_plan_refused") {
			t.Fatal(name, w.Body.String())
		}
	}
	if stored != 0 {
		t.Fatal("a refused plan reached the backend")
	}
	if w := request(s, "POST", "/v1/get-schedule", body(validPlan())); !strings.Contains(w.Body.String(), `"ok":true`) || stored != 1 {
		t.Fatal(w.Body.String())
	}
	broken := taskPolicy()
	broken.MaxTasks = 0
	if e := s.Core.CheckTaskPlan(t.Context(), subject, validPlan(), broken); e == nil {
		t.Fatal("invalid policy accepted")
	}
	if ValidateTaskPlan(validPlan()) != nil {
		t.Fatal("valid plan refused")
	}
}

func TestGetSchedulePulseSamples(t *testing.T) {
	registry, e := pulse.New(&pulse.Config{Enabled: true, AutoTargets: true}, pulse.Options{Targets: map[string]pulse.TargetInfo{ScheduleTargetAlias: {Kind: pulse.KindTool}}})
	if e != nil {
		t.Fatal(e)
	}
	fail := false
	s, _ := scheduleServer(t, scheduleBackendFunc(func(ctx context.Context, got Subject, in ScheduleRequest) (ScheduleResponse, error) {
		if fail {
			return ScheduleResponse{}, &Error{Code: codeUnavailable, Message: "down"}
		}
		return okSchedule(ctx, got, in)
	}), func(o *Options) { o.Pulse = registry })
	_, _ = s.Core.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"})
	fail = true
	_, _ = s.Core.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"})
	view, _ := registry.Local("")
	for _, r := range view.Resources {
		if r.ID == "target:"+ScheduleTargetAlias {
			if r.Samples != 2 {
				t.Fatal(r)
			}
			return
		}
	}
	t.Fatal("no get-schedule resource", view.Resources)
}

func TestScheduleCoordinatorRole(t *testing.T) {
	directory := t.TempDir()
	token := filepath.Join(directory, "token")
	if e := os.WriteFile(token, []byte(strings.Repeat("t", 40)+"\n"), 0o600); e != nil {
		t.Fatal(e)
	}
	dispatching, delivering := true, true
	s, _ := scheduleServer(t, scheduleBackendFunc(okSchedule), nil)
	s.ScheduleCoordinator = &ScheduleCoordinator{TokenFile: token, Health: func() (bool, bool) { return dispatching, delivering }}
	send := func(method, path, presented, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		if presented != "" {
			r.Header.Set(ScheduleTokenHeader, presented)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	good := strings.Repeat("t", 40)
	if w := send("POST", "/v1/get-schedule", good, `{"action":"list"}`); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	// Task plans are checked by the replica, not again by the coordinator.
	if w := send("POST", "/v1/get-schedule", good, `{"action":"create","kind":"task","task_plan":{"calls":[{"call_id":"a","tool_id":"x","version":"1","arguments":{}}]}}`); w.Code != 200 || !strings.Contains(w.Body.String(), `"ok":true`) {
		t.Fatal(w.Body.String())
	}
	for _, c := range []struct {
		method, path, token string
		status              int
	}{
		{"POST", "/v1/get-schedule", "", 401},
		{"POST", "/v1/get-schedule", "wrong", 401},
		{"POST", "/v1/execute", good, 404},
		{"POST", "/mcp", good, 404},
		{"GET", "/v1/catalog", good, 404},
	} {
		if w := send(c.method, c.path, c.token, `{"action":"list"}`); w.Code != c.status {
			t.Fatal(c, w.Code)
		}
	}
	if w := send("GET", "/metrics", "", ""); w.Code == 404 {
		t.Fatal("metrics must stay reachable")
	}
	checkCoordinatorHealth(t, send, func(d, l bool) { dispatching, delivering = d, l })
	if e := os.Remove(token); e != nil {
		t.Fatal(e)
	}
	if w := send("POST", "/v1/get-schedule", good, `{"action":"list"}`); w.Code != 503 {
		t.Fatal(w.Code)
	}
	// Without the coordinator role the health route does not exist.
	plain, _ := scheduleServer(t, scheduleBackendFunc(okSchedule), nil)
	if w := request(plain, "GET", "/v1/get-schedule/health", ""); w.Code == 200 || strings.Contains(w.Body.String(), "dispatch") {
		t.Fatal(w.Code)
	}
	// Without an observer nothing is audited and the call still works.
	quiet := fixture(t, nil, func(o *Options) { o.Schedules = scheduleBackendFunc(okSchedule) })
	if out, e := quiet.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "list"}); e != nil || !out.OK {
		t.Fatal(out, e)
	}
}

func checkCoordinatorHealth(t *testing.T, send func(method, path, presented, body string) *httptest.ResponseRecorder, set func(bool, bool)) {
	t.Helper()
	if w := send("GET", "/v1/get-schedule/health", "", ""); w.Code != 200 || w.Body.String() != `{"delivery":"ok","dispatch":"ok"}`+"\n" {
		t.Fatal(w.Code, w.Body.String())
	}
	set(false, false)
	if w := send("GET", "/v1/get-schedule/health", "", ""); w.Code != 503 || !strings.Contains(w.Body.String(), `"dispatch":"stalled"`) || !strings.Contains(w.Body.String(), `"delivery":"failing"`) {
		t.Fatal(w.Body.String())
	}
}

func TestReadScheduleToken(t *testing.T) {
	directory := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(directory, name)
		_ = os.WriteFile(path, []byte(content), 0o600)
		return path
	}
	if token, e := ReadScheduleToken(write("ok", strings.Repeat("x", 32)+"\n")); e != nil || len(token) != 32 {
		t.Fatal(token, e)
	}
	for _, path := range []string{write("short", "abc"), write("long", strings.Repeat("x", 5000)), filepath.Join(directory, "missing"), directory} {
		if _, e := ReadScheduleToken(path); e == nil {
			t.Fatal(path)
		}
	}
}

func TestScheduleOperationNames(t *testing.T) {
	for action, want := range map[string]string{"create": "create", "update": "update", "list": "list", "cancel": "cancel", "explain": "explain", "drop": "invalid"} {
		if scheduleOperation(action) != want {
			t.Fatal(action)
		}
	}
	_ = time.Second
}

func TestRefusedScheduleCallKeepsTheRequestedID(t *testing.T) {
	s, log := scheduleServer(t, scheduleBackendFunc(func(context.Context, Subject, ScheduleRequest) (ScheduleResponse, error) {
		return ScheduleRefusal("not_found", "no such schedule"), nil
	}), nil)
	if out, _ := s.Core.GetSchedule(t.Context(), subject, ScheduleRequest{Action: "cancel", ScheduleID: "abc"}); out.Error != "not_found" {
		t.Fatal(out)
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.events) != 1 || log.events[0].ScheduleID != "abc" || log.events[0].Outcome != "refused" {
		t.Fatal(log.events)
	}
}

// The agent allowlist is checked before the task plan, so a refused agent
// learns nothing about the plan's permissions.
func TestScheduleGateRunsBeforePlanCheck(t *testing.T) {
	s, _ := scheduleServer(t, scheduleBackendFunc(okSchedule), func(o *Options) { o.ScheduleAgents = []string{"someone-else"} })
	checked := false
	s.TaskPolicies = planPolicyFunc(func(context.Context, Subject) (TaskPolicy, error) {
		checked = true
		return taskPolicy(), nil
	})
	raw, _ := json.Marshal(ScheduleRequest{Action: "create", Kind: "task", Text: "x", At: "2026-12-08T06:00", TaskPlan: &TaskPlan{}})
	if w := request(s, "POST", "/v1/get-schedule", string(raw)); !strings.Contains(w.Body.String(), "agent_not_allowed") || checked {
		t.Fatal(w.Body.String(), checked)
	}
}

// An update that brings a new task plan is checked like a create.
func TestScheduledPlanUpdateIsChecked(t *testing.T) {
	stored := 0
	s, log := scheduleServer(t, scheduleBackendFunc(func(ctx context.Context, got Subject, in ScheduleRequest) (ScheduleResponse, error) {
		stored++
		return okSchedule(ctx, got, in)
	}), nil)
	s.TaskPolicies = planPolicyFunc(func(context.Context, Subject) (TaskPolicy, error) { return taskPolicy(), nil })
	outside := validPlan()
	outside.Nodes[0].Calls[0].ToolID = "not-in-scope"
	raw, _ := json.Marshal(ScheduleRequest{Action: "update", ScheduleID: strings.Repeat("a", 64), TaskPlan: &outside})
	if w := request(s, "POST", "/v1/get-schedule", string(raw)); !strings.Contains(w.Body.String(), "task_plan_refused") || stored != 0 {
		t.Fatal(w.Body.String())
	}
	if w := request(s, "POST", "/v1/get-schedule", `{"action":"update","schedule_id":"`+strings.Repeat("a", 64)+`","text":"new text"}`); !strings.Contains(w.Body.String(), `"ok":true`) || stored != 1 {
		t.Fatal(w.Body.String())
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	if last := log.events[len(log.events)-1]; last.Operation != "update" || last.Outcome != "ok" {
		t.Fatalf("%+v", last)
	}
}
