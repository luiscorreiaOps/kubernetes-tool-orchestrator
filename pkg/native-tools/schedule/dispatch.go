package schedule

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

const (
	// tickBudget bounds the time one tick spends delivering.
	tickBudget = 20 * time.Second
	// deliveryTimeout bounds one attempt to reach the Hub.
	deliveryTimeout = 5 * time.Second
	// failingAfter consecutive failed deliveries mark delivery as failing.
	failingAfter = 3
	// SignatureWindow is how old an event's timestamp may be.
	SignatureWindow = 5 * time.Minute

	eventDue    = "schedule.due"
	eventMissed = "schedule.missed"

	delivered = "delivered"
	retry     = "retry"
	rejected  = "rejected"
)

// Event is what the agent runtime receives. TaskPlan is set for kind task:
// the runtime submits it to /v1/tasks/execute as the user.
type Event struct {
	Event         string          `json:"event"`
	ScheduleID    string          `json:"schedule_id"`
	Occurrence    int             `json:"occurrence"`
	Kind          string          `json:"kind"`
	Text          string          `json:"text"`
	TaskPlan      json.RawMessage `json:"task_plan,omitempty"`
	TenantID      string          `json:"tenant_id"`
	ActorID       string          `json:"actor_id"`
	AgentID       string          `json:"agent_id"`
	ChatSessionID string          `json:"chat_session_id"`
	ScheduledFor  string          `json:"scheduled_for"`
	Timezone      string          `json:"timezone"`
	Repeat        string          `json:"repeat"`
	Environment   string          `json:"environment,omitempty"`
	Reason        string          `json:"reason,omitempty"`
}

// Hub delivers signed events to the agent runtime.
type Hub struct {
	url, keyFile, environment string
	client                    *http.Client
	now                       func() time.Time
}

// NewHub builds the delivery client. Redirects are never followed.
func NewHub(c HubConfig, outbound egress.Config, environment string) (*Hub, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	if outbound.Configured() {
		policy, e := egress.New(outbound)
		if e != nil {
			return nil, e
		}
		policy.Apply(transport)
	}
	client := &http.Client{Transport: transport, Timeout: deliveryTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Hub{url: c.URL, keyFile: c.KeyFile, environment: environment, client: client, now: time.Now}, nil
}

func readKey(path string) ([]byte, error) {
	file, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer func() { _ = file.Close() }()
	data, e := io.ReadAll(io.LimitReader(file, 4097))
	data = bytes.TrimSpace(data)
	if e != nil || len(data) < 32 || len(data) > 4096 {
		return nil, fmt.Errorf("invalid key file")
	}
	return data, nil
}

// Sign returns the signature header value: HMAC-SHA256 over
// "<timestamp>.<idempotency key>.<body>", so neither the time, the key nor
// the event can be changed or recombined.
func Sign(key []byte, timestamp, idempotencyKey string, body []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(timestamp + "." + idempotencyKey + "."))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// VerifyEvent is what the agent runtime checks before acting: a timestamp
// within SignatureWindow and a valid signature. The runtime must then drop an
// event whose Idempotency-Key (equal to "<schedule_id>:<occurrence>:<event>"
// of the signed body) it has already handled.
func VerifyEvent(key []byte, timestamp, idempotencyKey, signature string, body []byte, now time.Time) bool {
	seconds, e := strconv.ParseInt(timestamp, 10, 64)
	if e != nil || now.Sub(time.Unix(seconds, 0)).Abs() > SignatureWindow {
		return false
	}
	return hmac.Equal([]byte(signature), []byte(Sign(key, timestamp, idempotencyKey, body)))
}

// send makes one delivery attempt: delivered, retry or rejected, and a reason.
func (h *Hub) send(ctx context.Context, event Event, key string) (string, string) {
	secret, e := readKey(h.keyFile)
	if e != nil {
		return retry, "hub_key_unavailable"
	}
	defer clear(secret)
	event.Environment = h.environment
	body, _ := json.Marshal(event)
	timestamp := strconv.FormatInt(h.now().Unix(), 10)
	ctx, cancel := context.WithTimeout(ctx, deliveryTimeout)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, h.url, bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	request.Header.Set("X-Scheduler-Timestamp", timestamp)
	request.Header.Set("X-Scheduler-Signature", Sign(secret, timestamp, key, body))
	if h.environment != "" {
		request.Header.Set("X-KTO-Environment", h.environment)
	}
	response, e := h.client.Do(request)
	if e != nil {
		return retry, "hub_unreachable"
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	_ = response.Body.Close()
	switch status := response.StatusCode; {
	case status >= 200 && status < 300:
		return delivered, "ok"
	case status == 408 || status == 429 || status >= 500:
		return retry, "hub_unavailable"
	default:
		return rejected, "hub_rejected"
	}
}

// health tracks the dispatch loop and the latest deliveries.
type health struct {
	mu     sync.Mutex
	last   time.Time
	recent []bool
	counts [4]atomic.Uint64 // delivered, retry, rejected, missed
	// storageFailures counts journal writes that failed (a full or broken volume).
	storageFailures atomic.Uint64
}

func (h *health) tick(t time.Time) {
	h.mu.Lock()
	h.last = t
	h.mu.Unlock()
}

func (h *health) delivery(outcome string) {
	h.counts[slices.Index([]string{delivered, retry, rejected, "missed"}, outcome)].Add(1)
	if outcome == "missed" {
		return
	}
	// A refusal (4xx) still means the runtime is reachable: one user's
	// refused events must not mark delivery failing for everyone.
	h.mu.Lock()
	h.recent = append(h.recent, outcome != retry)
	if len(h.recent) > failingAfter {
		h.recent = h.recent[1:]
	}
	h.mu.Unlock()
}

// Health reports whether the dispatch loop ran within three ticks and
// whether at least one of the last three deliveries succeeded.
func (s *Service) Health() (dispatching, delivering bool) {
	s.health.mu.Lock()
	defer s.health.mu.Unlock()
	dispatching = s.now().Sub(s.health.last) <= 3*s.limits.Tick+tickBudget
	delivering = len(s.health.recent) < failingAfter || slices.Contains(s.health.recent, true)
	return dispatching, delivering
}

// Run dispatches due runs every tick until ctx ends.
func (s *Service) Run(ctx context.Context) {
	ticker := time.NewTicker(s.limits.Tick)
	defer ticker.Stop()
	for {
		s.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Tick delivers the runs that are due, at most PerTick of them with
// Parallelism concurrent deliveries and within tickBudget, taking users in
// turn so one user's many runs do not delay others. It then forgets
// schedules that ended more than the retention period ago.
func (s *Service) Tick(ctx context.Context) {
	now := s.now()
	s.health.tick(now)
	due := s.due(now)
	started := time.Now()
	slots := make(chan struct{}, s.limits.Parallelism)
	var work sync.WaitGroup
	for _, r := range due {
		if ctx.Err() != nil || time.Since(started) > tickBudget {
			break
		}
		slots <- struct{}{}
		work.Go(func() {
			defer func() { <-slots }()
			s.process(ctx, r)
		})
	}
	work.Wait()
	s.purge(ctx, now)
}

// due returns copies of the runs due at now, oldest first within each user
// and users interleaved, at most PerTick. Schedules whose last update could
// not be stored wait until their hold ends.
func (s *Service) due(now time.Time) []*record {
	s.mu.Lock()
	byOwner := map[[2]string][]*record{}
	for id, r := range s.records {
		if r.Status != statusActive || r.Next > now.Unix() || now.Before(s.hold[id]) {
			continue
		}
		key := [2]string{r.TenantID, r.ActorID}
		byOwner[key] = append(byOwner[key], r.clone())
	}
	s.mu.Unlock()
	owners := make([][]*record, 0, len(byOwner))
	for _, runs := range byOwner {
		slices.SortFunc(runs, func(a, b *record) int { return cmp.Or(cmp.Compare(a.Next, b.Next), strings.Compare(a.ID, b.ID)) })
		owners = append(owners, runs)
	}
	slices.SortFunc(owners, func(a, b []*record) int {
		return cmp.Or(cmp.Compare(a[0].Next, b[0].Next), strings.Compare(a[0].ID, b[0].ID))
	})
	out := []*record{}
	for round := 0; len(out) < s.limits.PerTick; round++ {
		added := false
		for _, runs := range owners {
			if round < len(runs) && len(out) < s.limits.PerTick {
				out, added = append(out, runs[round]), true
			}
		}
		if !added {
			break
		}
	}
	return out
}

// current reports whether r is still the stored, active occurrence: a
// schedule canceled or moved on since the tick began is not delivered.
func (s *Service) current(r *record) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, ok := s.records[r.ID]
	return ok && stored.Status == statusActive && stored.Occurrence == r.Occurrence
}

func (s *Service) event(r *record, name, reason string) Event {
	return Event{Event: name, ScheduleID: r.ID, Occurrence: r.Occurrence, Kind: r.Kind, Text: r.Text, TaskPlan: r.Plan, TenantID: r.TenantID, ActorID: r.ActorID, AgentID: r.AgentID, ChatSessionID: r.SessionID, ScheduledFor: stamp(r.Next, r.Timezone), Timezone: r.Timezone, Repeat: r.Repeat, Reason: reason}
}

func (s *Service) deliver(ctx context.Context, r *record, name, reason string) (string, string) {
	outcome, why := s.hub.send(ctx, s.event(r, name, reason), fmt.Sprintf("%s:%d:%s", r.ID, r.Occurrence, name))
	s.health.delivery(outcome)
	s.audit(r, name, outcome, why)
	return outcome, why
}

func (s *Service) audit(r *record, operation, outcome, reason string) {
	s.observe(orchestrator.Event{Component: orchestrator.ScheduleDeliveryComponent, Timestamp: s.now().UTC(), TenantID: orchestrator.AuditID(r.TenantID), ActorID: orchestrator.AuditID(r.ActorID), AgentID: orchestrator.AuditID(r.AgentID), SessionID: orchestrator.AuditID(r.SessionID), ToolID: orchestrator.GetScheduleToolName, Operation: operation, Outcome: outcome, ErrorReason: reason, ScheduleID: r.ID, ResourceCount: r.Occurrence})
}

// process handles one due run. Late runs are never executed: the user is
// told instead. A failed attempt is retried on the next ticks within grace.
func (s *Service) process(ctx context.Context, r *record) {
	if !s.current(r) {
		return
	}
	now := s.now()
	if now.Sub(time.Unix(r.Next, 0)) > s.limits.Grace {
		reason := "scheduler_unavailable"
		if r.Attempts > 0 {
			reason = r.LastReason
		}
		outcome, _ := s.deliver(ctx, r, eventMissed, reason)
		s.health.delivery("missed")
		s.finish(ctx, r, run{Outcome: "missed", Reason: reason, Attempts: r.Attempts, Notified: outcome == delivered}, now)
		return
	}
	outcome, reason := s.deliver(ctx, r, eventDue, "")
	switch outcome {
	case delivered:
		s.finish(ctx, r, run{Outcome: delivered, Reason: reason, Attempts: r.Attempts + 1}, now)
	case rejected:
		s.finish(ctx, r, run{Outcome: "failed", Reason: reason, Attempts: r.Attempts + 1}, now)
	default:
		s.mu.Lock()
		defer s.mu.Unlock()
		if current, ok := s.records[r.ID]; ok && current.Status == statusActive && current.Occurrence == r.Occurrence {
			next := current.clone()
			next.Attempts, next.LastReason = r.Attempts+1, reason
			s.store(ctx, next, now)
		}
	}
}

// finish records a run and moves the schedule on. A schedule canceled while
// its run was delivered stays canceled. If storage fails the run stays due:
// the same Idempotency-Key is sent again and the runtime drops it.
func (s *Service) finish(ctx context.Context, r *record, outcome run, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.records[r.ID]
	if !ok {
		return
	}
	if current.Occurrence != r.Occurrence {
		// The schedule was updated while this version was being delivered:
		// keep the run in its history, so a delivery is never missing from
		// it, and leave the new version as it is.
		next := current.clone()
		outcome.Occurrence, outcome.Scheduled, outcome.Finished = r.Occurrence, r.Next, now.Unix()
		next.Runs = keepRuns(append(next.Runs, outcome))
		s.store(ctx, next, now)
		return
	}
	next := current.clone()
	at, skipped := following(next, now)
	outcome.Occurrence, outcome.Scheduled, outcome.Skipped, outcome.Finished = r.Occurrence, r.Next, skipped, now.Unix()
	next.Runs = keepRuns(append(next.Runs, outcome))
	next.Attempts, next.LastReason = 0, ""
	if next.Status == statusActive {
		if at == nil {
			next.Status, next.Ended = statusDone, now.Unix()
		} else {
			next.Next, next.Occurrence = at.Unix(), next.Occurrence+1
		}
	}
	s.store(ctx, next, now)
}

// keepRuns keeps the newest maxRunsKept runs, oldest first.
func keepRuns(runs []run) []run {
	slices.SortStableFunc(runs, func(a, b run) int { return cmp.Compare(a.Occurrence, b.Occurrence) })
	return runs[max(0, len(runs)-maxRunsKept):]
}

// store saves a dispatch update. When storage refuses it, the schedule is
// held for storageHold instead of being resent on every tick.
func (s *Service) store(ctx context.Context, r *record, now time.Time) {
	if s.save(ctx, r) != nil {
		s.hold[r.ID] = now.Add(storageHold)
	}
}

func (s *Service) purge(ctx context.Context, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, r := range s.records {
		if r.Status != statusActive && now.Sub(time.Unix(r.Ended, 0)) > retention && s.forget(ctx, id) {
			s.retained(r, "expired")
		}
	}
}

// WriteMetrics exposes delivery counters, active schedules, and how full the
// store is (bytes the quotas count and records, against their capacity).
func (s *Service) WriteMetrics(w io.Writer) {
	s.mu.Lock()
	active, held := 0, 0
	stored, _, _ := s.usage(orchestrator.Subject{})
	for _, r := range s.records {
		if r.Status == statusActive {
			active++
		}
	}
	now := s.now()
	for _, until := range s.hold {
		if now.Before(until) {
			held++
		}
	}
	records := len(s.records)
	s.mu.Unlock()
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_schedules_active gauge\ntool_orchestrator_schedules_active %d\n", active)
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_schedule_storage_bytes gauge\ntool_orchestrator_schedule_storage_bytes %d\n# TYPE tool_orchestrator_schedule_storage_capacity_bytes gauge\ntool_orchestrator_schedule_storage_capacity_bytes %d\n", stored, maxStoredBytes)
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_schedule_records gauge\ntool_orchestrator_schedule_records %d\n# TYPE tool_orchestrator_schedule_record_capacity gauge\ntool_orchestrator_schedule_record_capacity %d\n", records, maxSchedules)
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_schedules_held gauge\ntool_orchestrator_schedules_held %d\n# TYPE tool_orchestrator_schedule_storage_failures_total counter\ntool_orchestrator_schedule_storage_failures_total %d\n", held, s.health.storageFailures.Load())
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_schedule_deliveries_total counter")
	for i, outcome := range []string{delivered, retry, rejected, "missed"} {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_schedule_deliveries_total{outcome=%q} %d\n", outcome, s.health.counts[i].Load())
	}
}
