package schedule

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/inbox"
)

const (
	statusActive   = "active"
	statusCanceled = "canceled"
	statusDone     = "done"

	repeatNone = "none"

	// maxRunsKept bounds the run history of one schedule.
	maxRunsKept = 20
	// retention is how long an ended schedule stays explainable.
	retention = 30 * 24 * time.Hour
	// minLead is the shortest delay before a first run.
	minLead = 30 * time.Second
	// maxSchedules leaves the journal one spare record.
	maxSchedules = inbox.MaxRecords - 1
	// maxPlanBytes bounds a stored task plan (the journal record stays small).
	maxPlanBytes = 32 << 10
	// recordHeadroom is what an active record may still grow by: a full run
	// history and the fields a cancel sets. Quotas reserve it up front, so
	// recording a run or a cancel never fails for lack of space.
	recordHeadroom = 8 << 10
	// maxStoredBytes is the share of the journal quotas may fill (the rest
	// absorbs encryption overhead and one record being replaced).
	maxStoredBytes = inbox.MaxJournalBytes * 3 / 4
	// maxUserBytes bounds what one user's active schedules may take.
	maxUserBytes = 1 << 20
	// storageHold is how long a schedule whose update could not be stored
	// waits before it is tried again, so it is not resent every tick.
	storageHold = time.Minute
)

var (
	repeats    = []string{repeatNone, "hourly", "daily", "weekdays", "weekly"}
	scheduleID = regexp.MustCompile(`^[a-f0-9]{64}$`)
	// secretInText finds what looks like a credential: a GetVault handle, a
	// bearer token, a private key, or a common cloud or SaaS key format.
	secretInText = regexp.MustCompile(`kvh_|(?i:bearer\s+[A-Za-z0-9._~+/-]{16,})|-----BEGIN [A-Z ]*PRIVATE KEY-----|\b(AKIA|ASIA)[A-Z0-9]{16}\b|\bgh[pousr]_[A-Za-z0-9]{30,}|\bxox[abprs]-[A-Za-z0-9-]{10,}|\bsk-[A-Za-z0-9_-]{20,}|\bAIza[0-9A-Za-z_-]{35}`)
)

// record is one schedule as stored (encrypted) in the journal.
type record struct {
	ID         string          `json:"id"`
	TenantID   string          `json:"tenant_id"`
	ActorID    string          `json:"actor_id"`
	AgentID    string          `json:"agent_id"`
	SessionID  string          `json:"session_id"`
	Kind       string          `json:"kind"`
	Text       string          `json:"text"`
	Plan       json.RawMessage `json:"plan,omitempty"`
	TaskCalls  int             `json:"task_calls,omitempty"`
	TaskNodes  int             `json:"task_nodes,omitempty"`
	Timezone   string          `json:"timezone"`
	Repeat     string          `json:"repeat"`
	Wall       [3]int          `json:"wall"`
	Next       int64           `json:"next"`
	Until      int64           `json:"until"`
	Occurrence int             `json:"occurrence"`
	Attempts   int             `json:"attempts"`
	LastReason string          `json:"last_reason,omitempty"`
	Status     string          `json:"status"`
	Created    int64           `json:"created"`
	Ended      int64           `json:"ended,omitempty"`
	Runs       []run           `json:"runs,omitempty"`
}

type run struct {
	Occurrence int    `json:"occurrence"`
	Scheduled  int64  `json:"scheduled"`
	Outcome    string `json:"outcome"`
	Reason     string `json:"reason"`
	Attempts   int    `json:"attempts"`
	Skipped    int    `json:"skipped"`
	Notified   bool   `json:"notified"`
	Finished   int64  `json:"finished"`
}

func (r *record) owner(s orchestrator.Subject) bool {
	return r.TenantID == s.TenantID && r.ActorID == s.ActorID
}

func (r *record) clone() *record {
	c := *r
	c.Runs = slices.Clone(r.Runs)
	return &c
}

// Service is the coordinator's schedule store and dispatcher. It requires
// exclusive ownership of its journal (one coordinator process).
type Service struct {
	mu      sync.Mutex
	journal inbox.Journal
	records map[string]*record
	sizes   map[string]int
	hold    map[string]time.Time
	limits  Limits
	now     func() time.Time
	hub     *Hub
	observe func(orchestrator.Event)
	health  health
}

// Options are the coordinator's collaborators. Now defaults to time.Now.
type Options struct {
	Journal  inbox.Journal
	Limits   Limits
	Hub      *Hub
	Observer orchestrator.Observer
	Now      func() time.Time
}

// discardEvent is the observer when none is configured.
func discardEvent(orchestrator.Event) {
	// Without an observer the coordinator keeps no audit trail.
}

// New loads every stored schedule.
func New(o Options) (*Service, error) {
	s := &Service{journal: o.Journal, records: map[string]*record{}, sizes: map[string]int{}, hold: map[string]time.Time{}, limits: o.Limits, now: o.Now, hub: o.Hub, observe: discardEvent}
	if s.now == nil {
		s.now = time.Now
	}
	if o.Observer != nil {
		s.observe = o.Observer.Observe
	}
	items, e := o.Journal.Load(context.Background())
	if e != nil {
		return nil, e
	}
	for _, item := range items {
		var r record
		e = json.Unmarshal(item.Body, &r)
		clear(item.Body)
		if e != nil || r.ID != item.ID {
			return nil, fmt.Errorf("schedule journal record is invalid")
		}
		s.records[r.ID], s.sizes[r.ID] = &r, len(item.Body)
	}
	s.health.tick(s.now())
	return s, nil
}

// save persists r; the in-memory copy changes only after it is durable.
func (s *Service) save(ctx context.Context, r *record) error {
	body, _ := json.Marshal(r)
	defer clear(body)
	if e := s.journal.Put(ctx, r.ID, body); e != nil {
		s.health.storageFailures.Add(1)
		return &orchestrator.Error{Code: "unavailable", Message: "schedule storage unavailable"}
	}
	s.records[r.ID], s.sizes[r.ID] = r, len(body)
	delete(s.hold, r.ID)
	return nil
}

// forget removes r from storage and memory.
func (s *Service) forget(ctx context.Context, id string) bool {
	if s.journal.Delete(ctx, id) != nil {
		return false
	}
	delete(s.records, id)
	delete(s.sizes, id)
	delete(s.hold, id)
	return true
}

// footprint is what a record counts against the quotas.
func (s *Service) footprint(r *record) int {
	if r.Status == statusActive {
		return s.sizes[r.ID] + recordHeadroom
	}
	return s.sizes[r.ID]
}

// usage returns the bytes the quotas count, in total and for one owner.
func (s *Service) usage(subject orchestrator.Subject) (total, mine, active int) {
	for _, r := range s.records {
		size := s.footprint(r)
		total += size
		if r.owner(subject) && r.Status == statusActive {
			mine += size
			active++
		}
	}
	return total, mine, active
}

// Schedule serves one GetSchedule request for the verified subject.
func (s *Service) Schedule(ctx context.Context, subject orchestrator.Subject, in orchestrator.ScheduleRequest) (orchestrator.ScheduleResponse, error) {
	if !subject.Valid() {
		return orchestrator.ScheduleResponse{}, &orchestrator.Error{Code: "unauthorized", Message: "verified subject required"}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch in.Action {
	case orchestrator.ScheduleCreate:
		return s.create(ctx, subject, in)
	case orchestrator.ScheduleList:
		if in != (orchestrator.ScheduleRequest{Action: in.Action}) {
			return refuse("invalid_arguments", "list takes no other field"), nil
		}
		return s.list(subject), nil
	case orchestrator.ScheduleCancel:
		r, refusal := s.owned(subject, in)
		if r == nil {
			return refusal, nil
		}
		if r.Status != statusActive {
			return refuse("not_found", "no active schedule with this id"), nil
		}
		ended := r.clone()
		ended.Status, ended.Ended = statusCanceled, s.now().Unix()
		if e := s.save(ctx, ended); e != nil {
			return orchestrator.ScheduleResponse{}, e
		}
		return orchestrator.ScheduleResponse{OK: true, Schedule: s.view(ended)}, nil
	case orchestrator.ScheduleExplain:
		r, refusal := s.owned(subject, in)
		if r == nil {
			return refusal, nil
		}
		return s.explain(r), nil
	case orchestrator.ScheduleUpdate:
		return s.update(ctx, subject, in)
	}
	return refuse("invalid_action", "action must be create, list, update, cancel or explain"), nil
}

func refuse(code, message string) orchestrator.ScheduleResponse {
	return orchestrator.ScheduleRefusal(code, message)
}

// owned returns the caller's schedule. Another user's id and an unknown id
// get the same answer.
func (s *Service) owned(subject orchestrator.Subject, in orchestrator.ScheduleRequest) (*record, orchestrator.ScheduleResponse) {
	if in != (orchestrator.ScheduleRequest{Action: in.Action, ScheduleID: in.ScheduleID}) {
		return nil, refuse("invalid_arguments", in.Action+" takes only schedule_id")
	}
	r, ok := s.records[in.ScheduleID]
	if !scheduleID.MatchString(in.ScheduleID) || !ok || !r.owner(subject) {
		return nil, refuse("not_found", "no such schedule")
	}
	return r, orchestrator.ScheduleResponse{}
}

func (s *Service) list(subject orchestrator.Subject) orchestrator.ScheduleResponse {
	views := []orchestrator.ScheduleView{}
	mine := []*record{}
	for _, r := range s.records {
		if r.owner(subject) && r.Status == statusActive {
			mine = append(mine, r)
		}
	}
	slices.SortFunc(mine, func(a, b *record) int { return int(a.Next - b.Next) })
	for _, r := range mine {
		views = append(views, *s.view(r))
	}
	return orchestrator.ScheduleResponse{OK: true, Schedules: &views, Limit: s.limits.MaxActivePerUser}
}

func validText(text string) bool {
	if strings.TrimSpace(text) == "" || len(text) > orchestrator.MaxScheduleTextBytes {
		return false
	}
	for _, c := range text {
		if (unicode.IsControl(c) && c != '\n' && c != '\t') || c == unicode.ReplacementChar {
			return false
		}
	}
	return true
}

func (s *Service) create(ctx context.Context, subject orchestrator.Subject, in orchestrator.ScheduleRequest) (orchestrator.ScheduleResponse, error) {
	r, refusal := s.prepare(subject, in, false)
	if refusal != nil {
		return *refusal, nil
	}
	if existing := s.identical(r); existing != nil {
		// A retried create (for example after a timeout) returns the schedule
		// it already made instead of a second one.
		return orchestrator.ScheduleResponse{OK: true, Message: "an identical schedule already exists", Schedule: s.view(existing)}, nil
	}
	id := make([]byte, 32)
	_, _ = rand.Read(id)
	r.ID, r.Created = hex.EncodeToString(id), s.now().Unix()
	if refusal = s.admit(ctx, subject, r, nil); refusal != nil {
		return *refusal, nil
	}
	if e := s.save(ctx, r); e != nil {
		return orchestrator.ScheduleResponse{}, e
	}
	return orchestrator.ScheduleResponse{OK: true, Schedule: s.view(r)}, nil
}

// prepare validates a create request and builds the record it would store.
// keepAt marks an update that keeps the current run time: it is not held to
// the minimum lead, so a schedule can still be edited right before it runs.
func (s *Service) prepare(subject orchestrator.Subject, in orchestrator.ScheduleRequest, keepAt bool) (*record, *orchestrator.ScheduleResponse) {
	refused := func(code, message string) (*record, *orchestrator.ScheduleResponse) {
		r := refuse(code, message)
		return nil, &r
	}
	if in.ScheduleID != "" || in.Kind == "" || in.Text == "" || in.At == "" {
		return refused("invalid_arguments", "create needs kind, text and at; timezone, repeat, until and task_plan are optional")
	}
	refusal, plan := s.checkKind(in)
	if refusal != nil {
		return nil, refusal
	}
	if !validText(in.Text) {
		return refused("invalid_text", fmt.Sprintf("text must have 1 to %d bytes without control characters", orchestrator.MaxScheduleTextBytes))
	}
	if secretInText.MatchString(in.Text) || secretInText.Match(plan) {
		return refused("secret_in_schedule", "never schedule secrets or GetVault handles; request them when the work runs")
	}
	zoneName := cmp.Or(in.Timezone, s.limits.Timezone)
	zone, ok := LoadZone(zoneName)
	if !ok {
		return refused("invalid_timezone", "timezone must be an IANA name such as America/Sao_Paulo")
	}
	r := &record{TenantID: subject.TenantID, ActorID: subject.ActorID, AgentID: subject.AgentID, SessionID: subject.SessionID, Kind: in.Kind, Text: in.Text, Plan: plan, Timezone: zoneName, Repeat: cmp.Or(in.Repeat, repeatNone), Status: statusActive}
	if refusal = s.checkTimes(r, in, zone, s.now(), keepAt); refusal != nil {
		return nil, refusal
	}
	if in.TaskPlan != nil {
		r.TaskNodes, r.TaskCalls = len(in.TaskPlan.Nodes), len(in.TaskPlan.Calls)
		for _, node := range in.TaskPlan.Nodes {
			r.TaskCalls += len(node.Calls)
		}
	}
	return r, nil
}

// admit applies the per-user and global quotas to r, evicting the oldest
// ended schedules when that makes room.
// replacing, when set, is the record r replaces: its space and its slot in
// the per-user count are given back first.
func (s *Service) admit(ctx context.Context, subject orchestrator.Subject, r, replacing *record) *orchestrator.ScheduleResponse {
	body, _ := json.Marshal(r)
	need := len(body) + recordHeadroom
	clear(body)
	total, mine, active := s.usage(subject)
	if replacing != nil {
		freed := s.footprint(replacing)
		total, mine, active = total-freed, mine-freed, active-1
	}
	var refusal orchestrator.ScheduleResponse
	switch {
	case active >= s.limits.MaxActivePerUser:
		refusal = refuse("limit_reached", fmt.Sprintf("at most %d active schedules per user; cancel one first", s.limits.MaxActivePerUser))
	case mine+need > maxUserBytes:
		refusal = refuse("limit_reached", "your schedules use all of your storage; cancel one or schedule a smaller plan")
	default:
		for len(s.records) >= maxSchedules || total+need > maxStoredBytes {
			freed, ok := s.evictOldestEnded(ctx, subject)
			if !ok {
				refusal = refuse("capacity_reached", "the schedule service is full; try again later")
				return &refusal
			}
			total -= freed
		}
		return nil
	}
	return &refusal
}

// update replaces one of the caller's active schedules, all or nothing: the
// new content passes every check of a create, keeps the schedule id, the
// original agent and chat, and the run history, and starts a new occurrence,
// so a delivery of the old version in flight is neither recorded nor resent.
// Fields left out keep their current values.
func (s *Service) update(ctx context.Context, subject orchestrator.Subject, in orchestrator.ScheduleRequest) (orchestrator.ScheduleResponse, error) {
	current, ok := s.records[in.ScheduleID]
	if !scheduleID.MatchString(in.ScheduleID) || !ok || !current.owner(subject) || current.Status != statusActive {
		return refuse("not_found", "no active schedule with this id"), nil
	}
	if in == (orchestrator.ScheduleRequest{Action: in.Action, ScheduleID: in.ScheduleID}) {
		return refuse("invalid_arguments", "update needs at least one of kind, text, at, timezone, repeat, until or task_plan"), nil
	}
	unchanged := func(refusal *orchestrator.ScheduleResponse) orchestrator.ScheduleResponse {
		refusal.Message += ". The schedule was not changed and still runs as before."
		return *refusal
	}
	merged, keepAt, refusal := mergeUpdate(current, in)
	if refusal != nil {
		return unchanged(refusal), nil
	}
	owner := subject
	owner.AgentID, owner.SessionID = current.AgentID, current.SessionID
	next, refusal := s.prepare(owner, merged, keepAt)
	if refusal != nil {
		return unchanged(refusal), nil
	}
	next.ID, next.Created, next.Runs, next.Occurrence = current.ID, current.Created, slices.Clone(current.Runs), current.Occurrence+1
	if refusal = s.admit(ctx, subject, next, current); refusal != nil {
		return unchanged(refusal), nil
	}
	if e := s.save(ctx, next); e != nil {
		return orchestrator.ScheduleResponse{}, e
	}
	return orchestrator.ScheduleResponse{OK: true, Message: "schedule updated", Schedule: s.view(next)}, nil
}

// mergeUpdate fills the fields an update leaves out from the current record
// and reports whether the run time is kept. Without a new time or zone the
// exact instant is kept (also in an hour repeated by a daylight saving
// change); a new zone without a new time keeps the wall-clock time. A plan is
// kept only while the kind stays task.
func mergeUpdate(r *record, in orchestrator.ScheduleRequest) (orchestrator.ScheduleRequest, bool, *orchestrator.ScheduleResponse) {
	merged := in
	merged.Action, merged.ScheduleID = orchestrator.ScheduleCreate, ""
	merged.Kind = cmp.Or(in.Kind, r.Kind)
	merged.Text = cmp.Or(in.Text, r.Text)
	merged.Timezone = cmp.Or(in.Timezone, r.Timezone)
	merged.Repeat = cmp.Or(in.Repeat, r.Repeat)
	zone, _ := LoadZone(r.Timezone)
	keepAt := in.At == "" && merged.Timezone == r.Timezone
	switch {
	case keepAt:
		merged.At = time.Unix(r.Next, 0).In(zone).Format(time.RFC3339)
	case in.At == "":
		merged.At = time.Unix(r.Next, 0).In(zone).Format("2006-01-02T15:04:05")
	}
	if in.Until == "" && merged.Repeat != repeatNone && r.Repeat != repeatNone {
		merged.Until = time.Unix(r.Until, 0).In(zone).Format(time.RFC3339)
	}
	if in.TaskPlan == nil && merged.Kind == orchestrator.ScheduleTask && len(r.Plan) > 0 {
		plan, refusal := storedPlan(r)
		if refusal != nil {
			return merged, keepAt, refusal
		}
		merged.TaskPlan = plan
	}
	return merged, keepAt, nil
}

// storedPlan decodes the plan a task schedule keeps.
func storedPlan(r *record) (*orchestrator.TaskPlan, *orchestrator.ScheduleResponse) {
	var plan orchestrator.TaskPlan
	if json.Unmarshal(r.Plan, &plan) != nil {
		refusal := refuse("invalid_task_plan", "the stored task plan cannot be reused; send task_plan")
		return nil, &refusal
	}
	return &plan, nil
}

// checkKind validates kind and its plan, and returns the plan to store.
func (s *Service) checkKind(in orchestrator.ScheduleRequest) (*orchestrator.ScheduleResponse, json.RawMessage) {
	switch in.Kind {
	case orchestrator.ScheduleRemind, orchestrator.ScheduleWake:
		if in.TaskPlan != nil {
			r := refuse("invalid_arguments", "task_plan belongs to kind task")
			return &r, nil
		}
		return nil, nil
	case orchestrator.ScheduleTask:
		if in.TaskPlan == nil {
			r := refuse("invalid_task_plan", "kind task needs a task_plan")
			return &r, nil
		}
		if e := orchestrator.ValidateTaskPlan(*in.TaskPlan); e != nil {
			r := refuse("invalid_task_plan", e.Error())
			return &r, nil
		}
		plan, _ := json.Marshal(in.TaskPlan)
		if len(plan) > maxPlanBytes {
			r := refuse("invalid_task_plan", "task_plan is too large to schedule")
			return &r, nil
		}
		return nil, plan
	}
	r := refuse("invalid_kind", "kind must be remind, wake or task")
	return &r, nil
}

func (s *Service) checkTimes(r *record, in orchestrator.ScheduleRequest, zone *time.Location, now time.Time, keepAt bool) *orchestrator.ScheduleResponse {
	fail := func(code, message string) *orchestrator.ScheduleResponse {
		r := refuse(code, message)
		return &r
	}
	if !slices.Contains(repeats, r.Repeat) {
		return fail("invalid_repeat", "repeat must be none, hourly, daily, weekdays or weekly")
	}
	first, ok := parseTime(in.At, zone)
	horizon := now.Add(s.limits.Horizon)
	if !ok {
		return fail("invalid_at", "at must be an ISO 8601 date and time, for example 2026-12-08T15:00")
	}
	if (!keepAt && first.Before(now.Add(minLead))) || first.After(horizon) {
		return fail("invalid_at", fmt.Sprintf("at must be between %d seconds and %d days from now", int(minLead.Seconds()), int(s.limits.Horizon.Hours()/24)))
	}
	if r.Repeat == "weekdays" && weekend(first) {
		return fail("invalid_at", "a weekdays schedule must start on a weekday")
	}
	until, refusal := lastRun(r.Repeat, in.Until, zone, first, horizon)
	if refusal != nil {
		return refusal
	}
	r.Wall = [3]int{first.Hour(), first.Minute(), first.Second()}
	r.Next, r.Until = first.Unix(), until.Unix()
	return nil
}

// lastRun returns the last possible run: the first one for a one-off
// schedule, otherwise until (default: the horizon).
func lastRun(repeat, value string, zone *time.Location, first, horizon time.Time) (time.Time, *orchestrator.ScheduleResponse) {
	fail := func(message string) (time.Time, *orchestrator.ScheduleResponse) {
		r := refuse("invalid_until", message)
		return time.Time{}, &r
	}
	switch {
	case repeat == repeatNone && value != "":
		return fail("until applies only to repeating schedules")
	case repeat == repeatNone:
		return first, nil
	case value == "":
		return horizon, nil
	}
	until, ok := parseTime(value, zone)
	if !ok || !until.After(first) || until.After(horizon) {
		return fail("until must be after at and within the horizon")
	}
	return until, nil
}

// evictOldestEnded forgets an ended schedule to make room and returns the
// bytes it freed: the caller's own oldest ended schedule first, otherwise the
// oldest ended schedule of any user. Active schedules are never evicted, and
// every eviction is audited, so a missing history is always explained.
func (s *Service) evictOldestEnded(ctx context.Context, subject orchestrator.Subject) (int, bool) {
	var own, oldestOfAll *record
	for _, r := range s.records {
		if r.Status == statusActive {
			continue
		}
		if r.owner(subject) && (own == nil || r.Ended < own.Ended) {
			own = r
		}
		if oldestOfAll == nil || r.Ended < oldestOfAll.Ended {
			oldestOfAll = r
		}
	}
	oldest := cmp.Or(own, oldestOfAll)
	if oldest == nil {
		return 0, false
	}
	freed := s.footprint(oldest)
	if !s.forget(ctx, oldest.ID) {
		return 0, false
	}
	s.retained(oldest, "evicted")
	return freed, true
}

// retained audits that an ended schedule and its run history were removed.
func (s *Service) retained(r *record, outcome string) {
	s.observe(orchestrator.Event{Component: "get_schedule_retention", Timestamp: s.now().UTC(), TenantID: orchestrator.AuditID(r.TenantID), ActorID: orchestrator.AuditID(r.ActorID), AgentID: orchestrator.AuditID(r.AgentID), SessionID: orchestrator.AuditID(r.SessionID), ToolID: orchestrator.GetScheduleToolName, Operation: "forget", Outcome: outcome, ScheduleID: r.ID, ResourceCount: len(r.Runs)})
}

// identical returns the caller's active schedule equal to r, if any.
func (s *Service) identical(r *record) *record {
	for _, other := range s.records {
		if other.Status == statusActive && other.TenantID == r.TenantID && other.ActorID == r.ActorID && other.AgentID == r.AgentID && other.SessionID == r.SessionID &&
			other.Kind == r.Kind && other.Text == r.Text && bytes.Equal(other.Plan, r.Plan) && other.Timezone == r.Timezone && other.Repeat == r.Repeat &&
			other.Next == r.Next && other.Until == r.Until && other.Occurrence == 0 {
			return other
		}
	}
	return nil
}

func stamp(unix int64, zone string) string {
	location, _ := LoadZone(zone)
	return time.Unix(unix, 0).In(location).Format(time.RFC3339)
}

func (s *Service) view(r *record) *orchestrator.ScheduleView {
	v := &orchestrator.ScheduleView{ScheduleID: r.ID, Kind: r.Kind, Text: r.Text, Status: r.Status, Timezone: r.Timezone, Repeat: r.Repeat, EndsAt: stamp(r.Until, r.Timezone), AgentID: r.AgentID, ChatSessionID: r.SessionID, CreatedAt: stamp(r.Created, r.Timezone), TaskCalls: r.TaskCalls, TaskNodes: r.TaskNodes}
	if r.Status == statusActive {
		next := stamp(r.Next, r.Timezone)
		v.NextRun = &next
	}
	return v
}

// Explanations are what the model may tell the user about a run.
var Explanations = map[string]string{
	"ok":                    "Delivered to the agent runtime on time.",
	"hub_rejected":          "The agent runtime refused the event; the platform team should check the GetSchedule integration.",
	"hub_unreachable":       "The agent runtime could not be reached before the delivery window closed, so this run was missed.",
	"hub_unavailable":       "The agent runtime answered as unavailable until the delivery window closed, so this run was missed.",
	"hub_key_unavailable":   "The event could not be signed (configuration problem), so this run was missed.",
	"scheduler_unavailable": "The schedule coordinator was not running at the scheduled time, so this run was missed.",
}

func (s *Service) explain(r *record) orchestrator.ScheduleResponse {
	runs := []orchestrator.ScheduleRun{}
	for i := len(r.Runs) - 1; i >= 0; i-- {
		x := r.Runs[i]
		item := orchestrator.ScheduleRun{Occurrence: x.Occurrence, ScheduledFor: stamp(x.Scheduled, r.Timezone), Outcome: x.Outcome, Reason: x.Reason, Attempts: x.Attempts, SkippedOccurrences: x.Skipped, Explanation: Explanations[x.Reason]}
		if x.Outcome == "missed" {
			notified := x.Notified
			item.UserNotifiedOfMiss = &notified
		}
		runs = append(runs, item)
	}
	current := "The schedule is waiting for its next run."
	switch {
	case r.Status != statusActive:
		current = "The schedule is " + r.Status + "."
	case r.Attempts > 0:
		current = fmt.Sprintf("Delivery of the next run is being retried (%d attempts so far): %s", r.Attempts, Explanations[r.LastReason])
	}
	return orchestrator.ScheduleResponse{OK: true, Schedule: s.view(r), Current: current, Runs: &runs}
}

// Close releases the journal.
func (s *Service) Close() error { return s.journal.Close() }
