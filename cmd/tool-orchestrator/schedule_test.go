package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/schedule"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/inbox"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

var (
	scheduleServiceToken = strings.Repeat("s", 40)
	scheduleHubKey       = strings.Repeat("h", 32)
)

func privateDirectory(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	if e := os.Chmod(directory, 0o700); e != nil {
		t.Fatal(e)
	}
	return directory
}

// coordinatorConfig is a schedule-coordinator that delivers to hubURL.
func coordinatorConfig(t *testing.T, hubURL string) orchestrator.ServiceConfig {
	t.Helper()
	c := configFixture(t)
	c.Mode, c.Environment = scheduleCoordinatorMode, "dev"
	c.Schedules = raw(schedule.Config{
		ServiceTokenFile: privateFile(t, "service-token", scheduleServiceToken),
		Directory:        privateDirectory(t),
		KeyFile:          privateFile(t, "journal.key", strings.Repeat("j", 32)),
		Hub:              &schedule.HubConfig{URL: hubURL, KeyFile: privateFile(t, "hub.key", scheduleHubKey), AllowHTTP: true},
		Timezone:         "America/Sao_Paulo",
		TickSeconds:      1,
	})
	return c
}

type hubRecorder struct {
	mu     sync.Mutex
	events []schedule.Event
	bad    int
	act    func(schedule.Event)
}

func (h *hubRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	if !schedule.VerifyEvent([]byte(scheduleHubKey), r.Header.Get("X-Scheduler-Timestamp"), r.Header.Get("Idempotency-Key"), r.Header.Get("X-Scheduler-Signature"), body, time.Now()) {
		h.mu.Lock()
		h.bad++
		h.mu.Unlock()
		w.WriteHeader(401)
		return
	}
	var event schedule.Event
	_ = json.Unmarshal(body, &event)
	h.mu.Lock()
	h.events = append(h.events, event)
	act := h.act
	h.mu.Unlock()
	if act != nil {
		act(event)
	}
	w.WriteHeader(202)
}

func (h *hubRecorder) received() []schedule.Event {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]schedule.Event(nil), h.events...)
}

func startService(t *testing.T, c orchestrator.ServiceConfig) (*orchestrator.Server, *httptest.Server) {
	t.Helper()
	handler, e := build(c)
	if e != nil {
		t.Fatal(e)
	}
	server := handler.(*orchestrator.Server)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if server.Background != nil {
			server.Background(ctx)
		}
		close(done)
	}()
	listener := httptest.NewServer(server)
	t.Cleanup(func() {
		listener.Close()
		cancel()
		<-done
		if server.Cleanup != nil {
			server.Cleanup()
		}
		server.Core.Close()
	})
	return server, listener
}

func call(t *testing.T, url, path, body string, headers map[string]string) (int, string) {
	t.Helper()
	request, _ := http.NewRequest("POST", url+path, strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer runtime-context-bound-token")
	for k, v := range headers {
		request.Header.Set(k, v)
	}
	response, e := http.DefaultClient.Do(request)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = response.Body.Close() }()
	raw, _ := io.ReadAll(response.Body)
	return response.StatusCode, string(raw)
}

// scheduleStack is a replica, a coordinator, a tool, a policy service and a
// Hub, with a controllable coordinator clock.
type scheduleStack struct {
	hub                     *hubRecorder
	replica                 *orchestrator.Server
	replicaURL, coordinator string
	audit                   *lockedBuffer
	clockMu, policyMu       sync.Mutex
	now                     time.Time
	delegated               int
}

func (s *scheduleStack) setClock(now time.Time) {
	s.clockMu.Lock()
	s.now = now
	s.clockMu.Unlock()
}

func (s *scheduleStack) delegatedCalls() int {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	return s.delegated
}

func startScheduleStack(t *testing.T) *scheduleStack {
	t.Helper()
	s := &scheduleStack{hub: &hubRecorder{}, audit: &lockedBuffer{}, now: time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)}
	tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"report":"ready","agent":"`+r.Header.Get("X-Agent-ID")+`"}`)
	}))
	t.Cleanup(tool.Close)
	hubServer := httptest.NewServer(s.hub)
	t.Cleanup(hubServer.Close)
	// Delegated execution needs an explicit resource policy; this one allows
	// every call and counts the ones asked about a delegation chain.
	policy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if bytes.Contains(body, []byte(`"delegation":[`)) {
			s.policyMu.Lock()
			s.delegated++
			s.policyMu.Unlock()
		}
		_, _ = io.WriteString(w, `{"allowed":true}`)
	}))
	t.Cleanup(policy.Close)
	previous, previousAudit := scheduleNow, auditOutput
	scheduleNow = func() time.Time { s.clockMu.Lock(); defer s.clockMu.Unlock(); return s.now }
	auditOutput = func() io.Writer { return s.audit }
	t.Cleanup(func() { scheduleNow, auditOutput = previous, previousAudit })

	coordinator, coordinatorURL := startService(t, coordinatorConfig(t, hubServer.URL+"/kto-events"))
	if coordinator.ScheduleCoordinator == nil {
		t.Fatal("coordinator role not set")
	}
	s.coordinator = coordinatorURL.URL
	c := configFixture(t)
	c.Environment = "dev"
	c.Targets = raw(map[string]adapters.Target{"http": {Kind: "http", URL: tool.URL}})
	t.Setenv("POLICY_SERVICE_TOKEN", "private-policy-service-token")
	c.Policy = raw(providerConfig{Kind: "http", Endpoint: policy.URL, TokenEnv: "POLICY_SERVICE_TOKEN"})
	c.Schedules = raw(schedule.Config{CoordinatorURL: s.coordinator, ServiceTokenFile: privateFile(t, "replica-token", scheduleServiceToken)})
	replica, replicaURL := startService(t, c)
	replica.TaskPolicies = taskPolicyFunc(func(context.Context, orchestrator.Subject) (orchestrator.TaskPolicy, error) {
		return orchestrator.TaskPolicy{AllowedAgents: []string{"product-a"}, MaxTasks: 4, MaxDepth: 2, MaxCalls: 8, Parallelism: 2, Timeout: 10 * time.Second}, nil
	})
	s.replica, s.replicaURL = replica, replicaURL.URL
	return s
}

func scheduledPlanRequest() string {
	plan := orchestrator.TaskPlan{
		Calls: []orchestrator.BatchCall{{CallID: "root", Call: orchestrator.Call{ToolID: "echo", Version: "1", Arguments: json.RawMessage(`{"step":"collect"}`)}}},
		Nodes: []orchestrator.PlanNode{{ID: "reporter", AgentID: "product-a", ToolIDs: []string{"echo"}, TimeoutMS: 5000, Calls: []orchestrator.BatchCall{{CallID: "sub", Call: orchestrator.Call{ToolID: "echo", Version: "1", Arguments: json.RawMessage(`{"step":"report"}`)}}}}},
	}
	create, _ := json.Marshal(orchestrator.ScheduleRequest{Action: "create", Kind: "task", Text: "Summarize the nightly report for me", At: "2026-12-07T09:05", Repeat: "daily", TaskPlan: &plan})
	return string(create)
}

// runDue moves the clock past the run and returns what the "runtime" got
// back from KTO when it ran the delivered plan as the user.
func (s *scheduleStack) runDue(t *testing.T) string {
	t.Helper()
	results := make(chan string, 2)
	s.hub.mu.Lock()
	s.hub.act = func(event schedule.Event) {
		_, out := call(t, s.replicaURL, "/v1/tasks/execute", string(event.TaskPlan), nil)
		results <- out
	}
	s.hub.mu.Unlock()
	s.setClock(time.Date(2026, 12, 7, 12, 5, 2, 0, time.UTC)) // 09:05:02 in São Paulo
	select {
	case out := <-results:
		return out
	case <-time.After(10 * time.Second):
		t.Fatal("the scheduled run was not delivered")
		return ""
	}
}

// A scheduled task plan with a sub-task: the replica checks the plan, the
// coordinator stores it encrypted and, when it is due, sends one signed event;
// the agent runtime submits the plan to /v1/tasks/execute as the user, and
// KTO authorizes and runs every call (root and sub-task) at that moment.
func TestScheduledTaskPlanRunsEndToEnd(t *testing.T) {
	s := startScheduleStack(t)
	status, body := call(t, s.replicaURL, "/v1/get-schedule", scheduledPlanRequest(), nil)
	var created orchestrator.ScheduleResponse
	if status != 200 || json.Unmarshal([]byte(body), &created) != nil || !created.OK || created.Schedule.TaskCalls != 2 || created.Schedule.TaskNodes != 1 {
		t.Fatal(status, body)
	}
	id := created.Schedule.ScheduleID
	// The MCP facade lists the native tool and answers list for the user.
	if _, listed := call(t, s.replicaURL, "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tool_orchestrator_get_schedule","arguments":{"action":"list"}}}`, nil); !strings.Contains(listed, id) {
		t.Fatal(listed)
	}
	// The coordinator only answers replicas: a direct call without the token is refused.
	if status, _ = call(t, s.coordinator, "/v1/get-schedule", `{"action":"list"}`, nil); status != 401 {
		t.Fatal("coordinator accepted a call without the service token", status)
	}
	if out := s.runDue(t); !strings.Contains(out, `"node_id":"reporter"`) || strings.Count(out, `"report":"ready"`) != 2 {
		t.Fatal(out)
	}
	if s.delegatedCalls() == 0 {
		t.Fatal("the sub-task was not authorized with its delegation chain")
	}
	checkDeliveredEvent(t, s.hub)
	// The run is explainable to the model, and the next one is tomorrow.
	waitFor(t, func() bool {
		_, explained := call(t, s.replicaURL, "/v1/get-schedule", `{"action":"explain","schedule_id":"`+id+`"}`, nil)
		return strings.Contains(explained, `"outcome":"delivered"`) && strings.Contains(explained, `"next_run":"2026-12-08T09:05:00-03:00"`)
	})
	checkAggregateHealth(t, s.coordinator)
	// Audit: replica and coordinator events, never the text or the plan.
	waitFor(t, func() bool { return strings.Contains(s.audit.String(), `"component":"get_schedule_delivery"`) })
	if strings.Contains(s.audit.String(), "nightly report") || strings.Contains(s.audit.String(), `"step"`) {
		t.Fatal("audit carries schedule content")
	}
}

func checkDeliveredEvent(t *testing.T, hub *hubRecorder) {
	t.Helper()
	events := hub.received()
	hub.mu.Lock()
	bad := hub.bad
	hub.mu.Unlock()
	if len(events) != 1 || bad != 0 {
		t.Fatalf("%+v %d", events, bad)
	}
	event := events[0]
	if event.Event != "schedule.due" || event.Kind != "task" || event.ActorID != "user-a" || event.ChatSessionID != "chat-a" || event.Environment != "dev" || event.ScheduledFor != "2026-12-07T09:05:00-03:00" {
		t.Fatalf("%+v", event)
	}
}

// checkAggregateHealth reads the coordinator's Pulse-facing health, which
// carries aggregate state only.
func checkAggregateHealth(t *testing.T, coordinator string) {
	t.Helper()
	response, e := http.Get(coordinator + "/v1/get-schedule/health")
	if e != nil {
		t.Fatal(e)
	}
	body, _ := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if response.StatusCode != 200 || strings.Contains(string(body), "user-a") {
		t.Fatal(response.StatusCode, string(body))
	}
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type taskPolicyFunc func(context.Context, orchestrator.Subject) (orchestrator.TaskPolicy, error)

func (f taskPolicyFunc) ResolveTaskPolicy(ctx context.Context, s orchestrator.Subject) (orchestrator.TaskPolicy, error) {
	return f(ctx, s)
}

func TestConfiguredSchedulesValidation(t *testing.T) {
	c := configFixture(t)
	if setup, e := configuredSchedules(c, nil); e != nil || setup.backend != nil {
		t.Fatal("enabled without configuration", e)
	}
	token := privateFile(t, "token", scheduleServiceToken)
	replica := func(change func(*schedule.Config)) orchestrator.ServiceConfig {
		config := schedule.Config{CoordinatorURL: "http://kto-schedule:8080", ServiceTokenFile: token, AllowedAgents: []string{"product-a"}}
		if change != nil {
			change(&config)
		}
		out := configFixture(t)
		out.Schedules = raw(config)
		return out
	}
	setup, e := configuredSchedules(replica(nil), nil)
	if e != nil || setup.backend == nil || setup.service != nil || len(setup.agents) != 1 {
		t.Fatal(e)
	}
	failures := map[string]orchestrator.ServiceConfig{
		"invalid json": func() orchestrator.ServiceConfig {
			c := configFixture(t)
			c.Schedules = json.RawMessage(`{"unknown":1}`)
			return c
		}(),
		"short token": replica(func(c *schedule.Config) { c.ServiceTokenFile = privateFile(t, "short", "abc") }),
		"bad url":     replica(func(c *schedule.Config) { c.CoordinatorURL = "ftp://x" }),
		"bad outbound": func() orchestrator.ServiceConfig {
			c := replica(nil)
			c.Outbound = egress.Config{CAFile: "/nonexistent"}
			return c
		}(),
		"other mode": func() orchestrator.ServiceConfig { c := replica(nil); c.Mode = "cli-controller"; return c }(),
		"no block":   func() orchestrator.ServiceConfig { c := configFixture(t); c.Mode = scheduleCoordinatorMode; return c }(),
		"coordinator": func() orchestrator.ServiceConfig {
			c := coordinatorConfig(t, "http://hub")
			c.Schedules = raw(schedule.Config{ServiceTokenFile: token})
			return c
		}(),
		"hub outbound": func() orchestrator.ServiceConfig {
			c := coordinatorConfig(t, "http://hub")
			c.Outbound = egress.Config{CAFile: "/nonexistent"}
			return c
		}(),
		"journal key":    coordinatorWith(t, func(c *schedule.Config) { c.KeyFile = privateFile(t, "short-key", "abc") }),
		"journal access": coordinatorWith(t, func(c *schedule.Config) { c.Directory = t.TempDir() + "/missing" }),
	}
	for name, config := range failures {
		if _, e := configuredSchedules(config, nil); e == nil {
			t.Fatal(name)
		}
		if name != "invalid json" && name != "no block" {
			continue
		}
		if _, e := build(config); e == nil {
			t.Fatal("build accepted", name)
		}
	}
	if _, ok := scheduleTarget(failures["invalid json"]); ok {
		t.Fatal("target from invalid configuration")
	}
}

func coordinatorWith(t *testing.T, change func(*schedule.Config)) orchestrator.ServiceConfig {
	c := coordinatorConfig(t, "http://hub")
	var config schedule.Config
	_ = json.Unmarshal(c.Schedules, &config)
	change(&config)
	c.Schedules = raw(config)
	return c
}

// A corrupt journal record stops the coordinator instead of losing schedules.
func TestCoordinatorRefusesCorruptJournal(t *testing.T) {
	c := coordinatorConfig(t, "http://hub")
	var config schedule.Config
	_ = json.Unmarshal(c.Schedules, &config)
	journal, e := inbox.OpenFileJournal(config.Directory, []byte(strings.Repeat("j", 32)))
	if e != nil {
		t.Fatal(e)
	}
	if e = journal.Put(context.Background(), strings.Repeat("a", 64), []byte("not json")); e != nil {
		t.Fatal(e)
	}
	_ = journal.Close()
	if _, e = configuredSchedules(c, nil); e == nil || !strings.Contains(e.Error(), "invalid") {
		t.Fatal(e)
	}
	// The failed start released the journal: another start can open it.
	again, e := inbox.OpenFileJournal(config.Directory, []byte(strings.Repeat("j", 32)))
	if e != nil {
		t.Fatal("journal lock leaked", e)
	}
	_ = again.Close()
}

func TestRefusingExecutorAndPulseTarget(t *testing.T) {
	if _, e := (refusingExecutor{}).Execute(context.Background(), orchestrator.Subject{}, orchestrator.Definition{}, nil, ""); orchestrator.Code(e) != "forbidden" {
		t.Fatal(e)
	}
	c := configFixture(t)
	c.Schedules = raw(schedule.Config{CoordinatorURL: "http://kto-schedule:8080", ServiceTokenFile: privateFile(t, "token", scheduleServiceToken)})
	c.Pulse = &pulse.Config{Enabled: true, AutoTargets: true}
	registry, e := configuredPulse(c)
	if e != nil {
		t.Fatal(e)
	}
	view, _ := registry.Local("")
	found := false
	for _, r := range view.Resources {
		found = found || r.ID == "target:"+orchestrator.ScheduleTargetAlias
	}
	if !found {
		t.Fatal("no Pulse resource for GetSchedule", view.Resources)
	}
	var metrics bytes.Buffer
	coordinator, _ := startService(t, coordinatorConfig(t, "http://127.0.0.1:1/hub"))
	coordinator.ExtraMetrics(&metrics)
	if !strings.Contains(metrics.String(), "tool_orchestrator_schedules_active 0") {
		t.Fatal(metrics.String())
	}
	_ = filepath.Join
}
