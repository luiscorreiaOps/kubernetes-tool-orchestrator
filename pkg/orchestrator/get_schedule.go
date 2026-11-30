package orchestrator

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"slices"
	"time"
)

// GetSchedule (tool_orchestrator_get_schedule) lets an agent schedule work for
// the verified user: a reminder (remind), an instruction the same agent carries
// out later in the same chat (wake), or a task plan with sub-tasks (task) that
// the agent runtime submits to /v1/tasks/execute at that time. KTO never keeps
// the user's credential and never executes anything at the scheduled time: the
// schedule coordinator sends one signed event to the agent runtime, which acts
// as the user, so every call is authorized again when it runs.
//
// Every schedule belongs to the verified tenant and actor. List, explain and
// cancel only ever see the caller's own schedules; an id of another user is
// answered exactly like an unknown id.

const (
	// ScheduleDeliveryComponent names the audit event of each delivery.
	ScheduleDeliveryComponent = "get_schedule_delivery"
	// GetScheduleToolName is the native scheduling meta-tool.
	GetScheduleToolName = "tool_orchestrator_get_schedule"
	// ScheduleTargetAlias is the Pulse target that receives one sample per
	// call to the schedule coordinator.
	ScheduleTargetAlias = "get-schedule"
	// MaxScheduleTextBytes bounds a reminder or instruction.
	MaxScheduleTextBytes = 2048
	// MaxScheduleAgents bounds the operator allowlist of agents.
	MaxScheduleAgents = 128

	scheduleComponent = "get_schedule"
	// scheduleDeliveryComponent is the coordinator's delivery event.
	scheduleDeliveryComponent = ScheduleDeliveryComponent
)

// Schedule actions and kinds.
const (
	ScheduleCreate  = "create"
	ScheduleUpdate  = "update"
	ScheduleList    = "list"
	ScheduleCancel  = "cancel"
	ScheduleExplain = "explain"

	ScheduleRemind = "remind"
	ScheduleWake   = "wake"
	ScheduleTask   = "task"
)

// ScheduleRequest is the tool's argument object. Which fields are allowed
// depends on Action; the backend refuses any other field.
type ScheduleRequest struct {
	Action     string    `json:"action"`
	Kind       string    `json:"kind,omitempty"`
	Text       string    `json:"text,omitempty"`
	At         string    `json:"at,omitempty"`
	Timezone   string    `json:"timezone,omitempty"`
	Repeat     string    `json:"repeat,omitempty"`
	Until      string    `json:"until,omitempty"`
	TaskPlan   *TaskPlan `json:"task_plan,omitempty"`
	ScheduleID string    `json:"schedule_id,omitempty"`
}

// ScheduleResponse is what the model receives. A refusal has OK false, a
// fixed Error code and a Message the model can act on.
type ScheduleResponse struct {
	OK        bool            `json:"ok"`
	Error     string          `json:"error,omitempty"`
	Message   string          `json:"message,omitempty"`
	Schedule  *ScheduleView   `json:"schedule,omitempty"`
	Schedules *[]ScheduleView `json:"schedules,omitempty"`
	Limit     int             `json:"limit,omitempty"`
	Current   string          `json:"current,omitempty"`
	Runs      *[]ScheduleRun  `json:"runs,omitempty"`
}

// ScheduleView describes one of the caller's schedules.
type ScheduleView struct {
	ScheduleID    string  `json:"schedule_id"`
	Kind          string  `json:"kind"`
	Text          string  `json:"text"`
	Status        string  `json:"status"`
	Timezone      string  `json:"timezone"`
	Repeat        string  `json:"repeat"`
	NextRun       *string `json:"next_run"`
	EndsAt        string  `json:"ends_at"`
	AgentID       string  `json:"agent_id"`
	ChatSessionID string  `json:"chat_session_id"`
	CreatedAt     string  `json:"created_at"`
	TaskCalls     int     `json:"task_calls,omitempty"`
	TaskNodes     int     `json:"task_nodes,omitempty"`
}

// ScheduleRun is one past run, with a fixed reason code and its explanation.
type ScheduleRun struct {
	Occurrence         int    `json:"occurrence"`
	ScheduledFor       string `json:"scheduled_for"`
	Outcome            string `json:"outcome"`
	Reason             string `json:"reason"`
	Attempts           int    `json:"attempts"`
	SkippedOccurrences int    `json:"skipped_occurrences"`
	UserNotifiedOfMiss *bool  `json:"user_notified_of_miss,omitempty"`
	Explanation        string `json:"explanation"`
}

// ScheduleBackend keeps the schedules: the coordinator itself, or the client
// that forwards a replica's calls to it. A transport or storage failure is an
// error; a refusal is a response with OK false.
type ScheduleBackend interface {
	Schedule(context.Context, Subject, ScheduleRequest) (ScheduleResponse, error)
}

// ScheduleRefusal is a refusal the model sees as a normal tool answer.
func ScheduleRefusal(code, message string) ScheduleResponse {
	return ScheduleResponse{Error: code, Message: message}
}

// SchedulesEnabled reports whether GetSchedule is configured.
func (c *Core) SchedulesEnabled() bool { return c.options.Schedules != nil }

// GetSchedule checks the caller and forwards one request to the backend. It
// records one audit event (no text, no plan) and one Pulse sample.
func (c *Core) GetSchedule(ctx context.Context, s Subject, in ScheduleRequest) (ScheduleResponse, error) {
	if !s.Valid() {
		return ScheduleResponse{}, fail(codeUnauthorized, "verified tenant, actor, product agent and session required")
	}
	if c.options.Schedules == nil {
		return ScheduleResponse{}, fail(codeForbidden, "GetSchedule is not enabled")
	}
	ctx, _ = withInvocation(ctx)
	started := time.Now()
	out, e := c.getSchedule(ctx, s, in)
	outcome, reason := "ok", ""
	switch {
	case e != nil:
		outcome, reason = Code(e), Code(e)
	case !out.OK:
		outcome, reason = "refused", out.Error
	}
	event := Event{Component: scheduleComponent, Timestamp: time.Now().UTC(), InvocationID: InvocationID(ctx), TenantID: AuditID(s.TenantID), ActorID: AuditID(s.ActorID), AgentID: AuditID(s.AgentID), SessionID: AuditID(s.SessionID), ToolID: GetScheduleToolName, Operation: scheduleOperation(in.Action), Outcome: outcome, ErrorReason: reason, DurationMS: time.Since(started).Milliseconds()}
	if out.Schedule != nil {
		event.ScheduleID = out.Schedule.ScheduleID
	} else if ValidText(in.ScheduleID, MaxIdentifierBytes) {
		event.ScheduleID = AuditID(in.ScheduleID)
	}
	event.TraceID, event.SpanID, event.ParentSpanID = TraceContextIDs(ctx)
	if c.options.Observer != nil {
		c.options.Observer.Observe(event)
	}
	return out, e
}

func scheduleOperation(action string) string {
	switch action {
	case ScheduleCreate, ScheduleUpdate, ScheduleList, ScheduleCancel, ScheduleExplain:
		return action
	}
	return "invalid"
}

// scheduleGate refuses callers that may not schedule at all.
func (c *Core) scheduleGate(ctx context.Context, s Subject) *ScheduleResponse {
	var refusal ScheduleResponse
	switch {
	case len(DelegationSubjects(ctx)) > 1:
		// A delegated sub-agent never schedules: the schedule would outlive
		// the plan that bounded its permissions. Native tools are not task
		// plan targets today; this keeps the rule if that ever changes.
		refusal = ScheduleRefusal("delegated_context", "sub-agents of a task plan cannot schedule")
	case len(c.options.ScheduleAgents) > 0 && !slices.Contains(c.options.ScheduleAgents, s.AgentID):
		refusal = ScheduleRefusal("agent_not_allowed", "this agent is not allowed to schedule")
	default:
		return nil
	}
	return &refusal
}

func (c *Core) getSchedule(ctx context.Context, s Subject, in ScheduleRequest) (ScheduleResponse, error) {
	if e := c.NativeToolAvailable(ctx, s, GetScheduleToolName); e != nil {
		return ScheduleResponse{}, e
	}
	if refusal := c.scheduleGate(ctx, s); refusal != nil {
		return *refusal, nil
	}
	if in.TaskPlan != nil {
		if e := validatePlan(*in.TaskPlan); e != nil {
			return ScheduleRefusal("invalid_task_plan", e.Error()), nil
		}
	}
	work, cancel := context.WithTimeout(ctx, c.options.Timeout)
	defer cancel()
	started := time.Now()
	out, e := c.options.Schedules.Schedule(work, s, in)
	c.recordPulse(work, ScheduleTargetAlias, started, e)
	if e != nil {
		if Code(e) == reasonInternal {
			e = fail(codeUnavailable, "schedule service unavailable")
		}
		return ScheduleResponse{}, e
	}
	return out, nil
}

// ValidateTaskPlan checks the structure and the fixed ceilings of a plan
// without resolving permissions.
func ValidateTaskPlan(plan TaskPlan) error { return validatePlan(plan) }

// CheckTaskPlan runs every delegation check of a plan for the subject without
// executing a call: the bindings, the tool intersection of each edge, the
// policy ceilings and that every call names a tool of its scope. A plan that
// passes can still be refused when it runs, because permissions may change.
func (c *Core) CheckTaskPlan(ctx context.Context, s Subject, plan TaskPlan, policy TaskPolicy) error {
	if e := validatePlan(plan); e != nil {
		return e
	}
	root, e := c.BeginTask(ctx, s, policy)
	if e != nil {
		return e
	}
	defer root.Cancel()
	tasks := map[string]*Task{"": root}
	count := len(plan.Calls)
	if e = callsWithin(root, plan.Calls); e != nil {
		return e
	}
	for _, node := range plan.Nodes {
		parent, ok := tasks[node.ParentID]
		if !ok {
			return fail(codeInvalidArguments, "parent must precede child in task plan")
		}
		child, e := parent.Delegate(node.AgentID, node.ToolIDs, time.Duration(node.TimeoutMS)*time.Millisecond)
		if e != nil {
			return e
		}
		if e = callsWithin(child, node.Calls); e != nil {
			return e
		}
		tasks[node.ID] = child
		count += len(node.Calls)
	}
	if count > policy.MaxCalls {
		return fail(codeLimitExceeded, "task plan exceeds shared call budget")
	}
	return nil
}

func callsWithin(t *Task, calls []BatchCall) error {
	for _, call := range calls {
		if _, ok := t.tools[call.ToolID]; !ok {
			return fail(codeForbidden, "task plan call names a tool outside its scope")
		}
	}
	return nil
}

// GetScheduleTool is the model-facing definition.
func GetScheduleTool() Discovered {
	return Discovered{Entry: Entry{Name: GetScheduleToolName, Description: "Schedule work for the user, only for themselves. action create with kind remind (show text to the user later), wake (you will carry out text as an instruction later in this chat, with the permissions you have then) or task (a task_plan with sub-tasks, in the /v1/tasks/execute format, runs at that time and its results come back to this chat with text as the instruction for them); at is ISO 8601 (for example 2026-12-08T15:00, read in timezone); repeat none, hourly, daily, weekdays or weekly; until bounds repeats. action update takes schedule_id and only the fields to change (the id and the run history stay; nothing changes if the update is refused). action list shows the user's active schedules, cancel and explain take schedule_id; explain says what happened to each run and why. Never put secrets in text or a plan."},
		Schema: json.RawMessage(`{"type":"object","properties":{"action":{"type":"string","enum":["create","update","list","cancel","explain"]},"kind":{"type":"string","enum":["remind","wake","task"]},"text":{"type":"string","minLength":1,"maxLength":2048},"at":{"type":"string","maxLength":40},"timezone":{"type":"string","maxLength":64},"repeat":{"type":"string","enum":["none","hourly","daily","weekdays","weekly"]},"until":{"type":"string","maxLength":40},"task_plan":{"type":"object"},"schedule_id":{"type":"string","maxLength":64}},"required":["action"],"additionalProperties":false}`)}
}

// scheduleCall serves POST /v1/get-schedule and the meta-tool. A task plan is
// checked against the caller's current permissions before it is stored.
func (s *Server) scheduleCall(ctx context.Context, subject Subject, in ScheduleRequest) (ScheduleResponse, error) {
	if !s.Core.SchedulesEnabled() {
		return ScheduleResponse{}, fail(codeForbidden, "GetSchedule is not enabled")
	}
	if s.ScheduleCoordinator == nil && (in.Action == ScheduleCreate || in.Action == ScheduleUpdate) && in.TaskPlan != nil && s.Core.scheduleGate(ctx, subject) == nil {
		if s.TaskPolicies == nil {
			return ScheduleRefusal("task_plans_disabled", "task plans are not enabled in this deployment"), nil
		}
		policy, e := s.TaskPolicies.ResolveTaskPolicy(ctx, subject)
		if e != nil {
			return ScheduleRefusal("task_plan_refused", "the task plan policy refused delegation for this user"), nil
		}
		if e = s.Core.CheckTaskPlan(ctx, subject, *in.TaskPlan, policy); e != nil {
			return ScheduleRefusal("task_plan_refused", e.Error()), nil
		}
	}
	return s.Core.GetSchedule(ctx, subject, in)
}

func (s *Server) getSchedule(w http.ResponseWriter, r *http.Request, subject Subject) error {
	var in ScheduleRequest
	if e := decode(w, r, &in); e != nil {
		return e
	}
	out, e := s.scheduleCall(r.Context(), subject, in)
	if e != nil {
		return e
	}
	send(w, 200, out)
	return nil
}

const (
	scheduleRoute       = "/v1/get-schedule"
	scheduleHealthRoute = "/v1/get-schedule/health"
	// ScheduleTokenHeader carries the service token API replicas present to
	// the schedule coordinator, in addition to the user's verified bearer.
	ScheduleTokenHeader = "X-KTO-Schedule-Token"
	// minScheduleTokenBytes is the shortest accepted service token.
	minScheduleTokenBytes    = 32
	scheduleTokenUnavailable = "schedule service token unavailable"
	maxScheduleTokenBytes    = 4096
)

// ScheduleCoordinator turns a Server into the schedule coordinator: it serves
// only GetSchedule, to callers that present the service token, and an
// aggregate health answer for Pulse probes.
type ScheduleCoordinator struct {
	// TokenFile holds the service token; it is read on every request, so a
	// rotated Secret applies at once.
	TokenFile string
	// Health reports whether the dispatch loop runs and deliveries succeed.
	Health func() (dispatching, delivering bool)
}

// ReadScheduleToken reads a service token file: 32 to 4096 bytes, trimmed.
func ReadScheduleToken(path string) ([]byte, error) {
	data, e := boundedRead(path, maxScheduleTokenBytes)
	if e != nil {
		return nil, e
	}
	data = bytes.TrimSpace(data)
	if len(data) < minScheduleTokenBytes {
		return nil, fail(codeUnavailable, scheduleTokenUnavailable)
	}
	return data, nil
}

func boundedRead(path string, limit int) ([]byte, error) {
	file, e := os.Open(path)
	if e != nil {
		return nil, fail(codeUnavailable, scheduleTokenUnavailable)
	}
	defer func() { _ = file.Close() }()
	data, e := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if e != nil || len(data) > limit {
		return nil, fail(codeUnavailable, scheduleTokenUnavailable)
	}
	return data, nil
}

// coordinatorGate answers what a coordinator never serves and checks the
// service token before any identity work. It reports whether it answered.
func (s *Server) coordinatorGate(w http.ResponseWriter, r *http.Request) bool {
	if s.ScheduleCoordinator == nil || (r.Method == http.MethodGet && r.URL.Path == "/metrics") {
		return false
	}
	if r.Method != http.MethodPost || r.URL.Path != scheduleRoute {
		http.NotFound(w, r)
		return true
	}
	expected, e := ReadScheduleToken(s.ScheduleCoordinator.TokenFile)
	if e != nil {
		respondError(w, e)
		return true
	}
	presented := []byte(r.Header.Get(ScheduleTokenHeader))
	if subtle.ConstantTimeCompare(presented, expected) != 1 {
		respondError(w, fail(codeUnauthorized, "schedule service token required"))
		return true
	}
	return false
}

// scheduleHealth is the unauthenticated aggregate health of a coordinator:
// two states, never schedule data.
func (s *Server) scheduleHealth(w http.ResponseWriter) {
	dispatching, delivering := s.ScheduleCoordinator.Health()
	status := 200
	if !dispatching || !delivering {
		status = 503
	}
	state := func(ok bool, bad string) string {
		if ok {
			return "ok"
		}
		return bad
	}
	send(w, status, map[string]string{"dispatch": state(dispatching, "stalled"), "delivery": state(delivering, "failing")})
}
