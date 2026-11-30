package schedule

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/inbox"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

var (
	saoPaulo, _ = time.LoadLocation("America/Sao_Paulo")
	newYork, _  = time.LoadLocation("America/New_York")
	// Monday 2026-12-07 12:00 in São Paulo.
	t0    = time.Date(2026, 12, 7, 12, 0, 0, 0, saoPaulo)
	ana   = orchestrator.Subject{TenantID: "acme", ActorID: "ana", AgentID: "assistant", SessionID: "chat-1"}
	bruno = orchestrator.Subject{TenantID: "acme", ActorID: "bruno", AgentID: "assistant", SessionID: "chat-9"}
	other = orchestrator.Subject{TenantID: "globex", ActorID: "ana", AgentID: "assistant", SessionID: "chat-1"}
	key   = bytes.Repeat([]byte("k"), 32)
)

type fakeJournal struct {
	mu                      sync.Mutex
	items                   map[string][]byte
	putErr, delErr, loadErr error
}

func newJournal() *fakeJournal { return &fakeJournal{items: map[string][]byte{}} }

func (f *fakeJournal) Load(context.Context) ([]inbox.Item, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	items := []inbox.Item{}
	for id, body := range f.items {
		items = append(items, inbox.Item{ID: id, Body: bytes.Clone(body)})
	}
	return items, f.loadErr
}

func (f *fakeJournal) Put(_ context.Context, id string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return f.putErr
	}
	f.items[id] = bytes.Clone(body)
	return nil
}

func (f *fakeJournal) Delete(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.delErr != nil {
		return f.delErr
	}
	delete(f.items, id)
	return nil
}

func (f *fakeJournal) Close() error { return nil }

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}

type hubServer struct {
	mu       sync.Mutex
	statuses []int
	events   []Event
	headers  []http.Header
	server   *httptest.Server
}

func newHubServer(t *testing.T, statuses ...int) *hubServer {
	h := &hubServer{statuses: statuses}
	h.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var event Event
		_ = json.Unmarshal(body, &event)
		h.mu.Lock()
		h.events = append(h.events, event)
		h.headers = append(h.headers, r.Header.Clone())
		status := 204
		if len(h.statuses) > 0 {
			status, h.statuses = h.statuses[0], h.statuses[1:]
		}
		h.mu.Unlock()
		if status == 302 {
			w.Header().Set("Location", "http://127.0.0.1:1/elsewhere")
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(h.server.Close)
	return h
}

func (h *hubServer) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.events)
}

func (h *hubServer) received() []Event {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Event(nil), h.events...)
}

func (h *hubServer) last() (Event, http.Header) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.events[len(h.events)-1], h.headers[len(h.headers)-1]
}

func writeFile(t *testing.T, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if e := os.WriteFile(path, data, 0o600); e != nil {
		t.Fatal(e)
	}
	return path
}

type fixture struct {
	t       *testing.T
	service *Service
	journal *fakeJournal
	clock   *clock
	hub     *hubServer
	events  *[]orchestrator.Event
}

func defaultLimits() Limits {
	return Limits{Timezone: "America/Sao_Paulo", MaxActivePerUser: 20, Horizon: 90 * 24 * time.Hour, Grace: 15 * time.Minute, Tick: 10 * time.Second, PerTick: 256, Parallelism: 8}
}

func newFixture(t *testing.T, limits Limits, statuses ...int) *fixture {
	t.Helper()
	f := &fixture{t: t, journal: newJournal(), clock: &clock{now: t0}, hub: newHubServer(t, statuses...), events: &[]orchestrator.Event{}}
	hub, e := NewHub(HubConfig{URL: f.hub.server.URL + "/events", KeyFile: writeFile(t, "hub-key", key)}, egress.Config{}, "dev")
	if e != nil {
		t.Fatal(e)
	}
	hub.now = f.clock.Now
	var mu sync.Mutex
	observer := orchestrator.ObserverFunc(func(e orchestrator.Event) { mu.Lock(); *f.events = append(*f.events, e); mu.Unlock() })
	f.service, e = New(Options{Journal: f.journal, Limits: limits, Hub: hub, Observer: observer, Now: f.clock.Now})
	if e != nil {
		t.Fatal(e)
	}
	return f
}

func (f *fixture) call(s orchestrator.Subject, in orchestrator.ScheduleRequest) orchestrator.ScheduleResponse {
	f.t.Helper()
	out, e := f.service.Schedule(context.Background(), s, in)
	if e != nil {
		f.t.Fatal(e)
	}
	return out
}

func (f *fixture) create(s orchestrator.Subject, in orchestrator.ScheduleRequest) string {
	f.t.Helper()
	in.Action = orchestrator.ScheduleCreate
	if in.Kind == "" {
		in.Kind = orchestrator.ScheduleWake
	}
	if in.Text == "" {
		in.Text = "Check whether the sales report arrived and summarize it"
	}
	if in.At == "" {
		in.At = "2026-12-07T15:00"
	}
	out := f.call(s, in)
	if !out.OK {
		f.t.Fatal(out.Error, out.Message)
	}
	return out.Schedule.ScheduleID
}

func (f *fixture) explain(s orchestrator.Subject, id string) orchestrator.ScheduleResponse {
	return f.call(s, orchestrator.ScheduleRequest{Action: orchestrator.ScheduleExplain, ScheduleID: id})
}

func plan(calls int) *orchestrator.TaskPlan {
	node := orchestrator.PlanNode{ID: "n1", AgentID: "reporter", ToolIDs: []string{"report.build"}, TimeoutMS: 60000}
	for i := range calls {
		node.Calls = append(node.Calls, orchestrator.BatchCall{CallID: "c" + string(rune('a'+i)), Call: orchestrator.Call{ToolID: "report.build", Version: "1", Arguments: json.RawMessage(`{"period":"daily"}`)}})
	}
	return &orchestrator.TaskPlan{Nodes: []orchestrator.PlanNode{node}}
}

func TestCreateKinds(t *testing.T) {
	f := newFixture(t, defaultLimits())
	out := f.call(ana, orchestrator.ScheduleRequest{Action: "create", Kind: "remind", Text: "Call the supplier", At: "2026-12-07T15:00"})
	v := out.Schedule
	if !out.OK || *v.NextRun != "2026-12-07T15:00:00-03:00" || v.EndsAt != *v.NextRun || v.Repeat != "none" || v.AgentID != "assistant" || v.ChatSessionID != "chat-1" || len(v.ScheduleID) != 64 {
		t.Fatalf("%+v", out)
	}
	task := f.call(ana, orchestrator.ScheduleRequest{Action: "create", Kind: "task", Text: "Summarize the nightly report for me", At: "2026-12-08T06:00", Repeat: "weekdays", TaskPlan: plan(2)})
	if !task.OK || task.Schedule.TaskCalls != 2 || task.Schedule.TaskNodes != 1 || task.Schedule.EndsAt != t0.Add(90*24*time.Hour).Format(time.RFC3339) {
		t.Fatalf("%+v", task)
	}
	ny := f.call(ana, orchestrator.ScheduleRequest{Action: "create", Kind: "wake", Text: "x", At: "2026-12-08T09:00", Timezone: "America/New_York", Repeat: "daily", Until: "2026-12-20T00:00"})
	if !ny.OK || *ny.Schedule.NextRun != "2026-12-08T09:00:00-05:00" {
		t.Fatalf("%+v", ny)
	}
	offset := f.call(ana, orchestrator.ScheduleRequest{Action: "create", Kind: "remind", Text: "x", At: "2026-12-07T18:00:00Z"})
	if *offset.Schedule.NextRun != "2026-12-07T15:00:00-03:00" {
		t.Fatal(offset.Schedule.NextRun)
	}
}

func TestCreateRefusals(t *testing.T) {
	f := newFixture(t, defaultLimits())
	horizon := t0.Add(91 * 24 * time.Hour).Format("2006-01-02T15:04")
	big := plan(20)
	for i := range big.Nodes[0].Calls {
		big.Nodes[0].Calls[i].Arguments = json.RawMessage(`{"blob":"` + strings.Repeat("x", 4<<10) + `"}`)
	}
	for name, c := range map[string]struct {
		in   orchestrator.ScheduleRequest
		code string
	}{
		"missing at":      {orchestrator.ScheduleRequest{Kind: "remind", Text: "x"}, "invalid_arguments"},
		"id on create":    {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-08T09:00", ScheduleID: "x"}, "invalid_arguments"},
		"kind":            {orchestrator.ScheduleRequest{Kind: "run", Text: "x", At: "2026-12-08T09:00"}, "invalid_kind"},
		"plan on remind":  {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-08T09:00", TaskPlan: plan(1)}, "invalid_arguments"},
		"task no plan":    {orchestrator.ScheduleRequest{Kind: "task", Text: "x", At: "2026-12-08T09:00"}, "invalid_task_plan"},
		"empty plan":      {orchestrator.ScheduleRequest{Kind: "task", Text: "x", At: "2026-12-08T09:00", TaskPlan: &orchestrator.TaskPlan{}}, "invalid_task_plan"},
		"large plan":      {orchestrator.ScheduleRequest{Kind: "task", Text: "x", At: "2026-12-08T09:00", TaskPlan: big}, "invalid_task_plan"},
		"blank text":      {orchestrator.ScheduleRequest{Kind: "remind", Text: "  ", At: "2026-12-08T09:00"}, "invalid_text"},
		"long text":       {orchestrator.ScheduleRequest{Kind: "remind", Text: strings.Repeat("x", 2049), At: "2026-12-08T09:00"}, "invalid_text"},
		"control text":    {orchestrator.ScheduleRequest{Kind: "remind", Text: "a\x1bb", At: "2026-12-08T09:00"}, "invalid_text"},
		"invalid utf8":    {orchestrator.ScheduleRequest{Kind: "remind", Text: "a\xffb", At: "2026-12-08T09:00"}, "invalid_text"},
		"handle in text":  {orchestrator.ScheduleRequest{Kind: "wake", Text: "use kvh_abc", At: "2026-12-08T09:00"}, "secret_in_schedule"},
		"handle in plan":  {orchestrator.ScheduleRequest{Kind: "task", Text: "x", At: "2026-12-08T09:00", TaskPlan: &orchestrator.TaskPlan{Calls: []orchestrator.BatchCall{{CallID: "a", Call: orchestrator.Call{ToolID: "t", Version: "1", Arguments: json.RawMessage(`{"k":"kvh_x"}`)}}}}}, "secret_in_schedule"},
		"zone":            {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-08T09:00", Timezone: "Local"}, "invalid_timezone"},
		"repeat":          {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-08T09:00", Repeat: "monthly"}, "invalid_repeat"},
		"bad at":          {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "tomorrow"}, "invalid_at"},
		"too soon":        {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-07T12:00:10"}, "invalid_at"},
		"too far":         {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: horizon}, "invalid_at"},
		"weekend start":   {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-12T09:00", Repeat: "weekdays"}, "invalid_at"},
		"until on once":   {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-08T09:00", Until: "2026-12-09T09:00"}, "invalid_until"},
		"until before":    {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-08T09:00", Repeat: "daily", Until: "2026-12-08T08:00"}, "invalid_until"},
		"until too far":   {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-08T09:00", Repeat: "daily", Until: horizon}, "invalid_until"},
		"until malformed": {orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-12-08T09:00", Repeat: "daily", Until: "soon"}, "invalid_until"},
	} {
		c.in.Action = "create"
		if out := f.call(ana, c.in); out.OK || out.Error != c.code {
			t.Errorf("%s: %+v", name, out)
		}
	}
	if out := f.call(ana, orchestrator.ScheduleRequest{Action: "drop"}); out.Error != "invalid_action" {
		t.Fatal(out)
	}
	if _, e := f.service.Schedule(context.Background(), orchestrator.Subject{}, orchestrator.ScheduleRequest{Action: "list"}); orchestrator.Code(e) != "unauthorized" {
		t.Fatal(e)
	}
	if list := f.call(ana, orchestrator.ScheduleRequest{Action: "list"}); len(*list.Schedules) != 0 || len(f.journal.items) != 0 {
		t.Fatal("refused requests stored something")
	}
}

// One user never sees, explains or cancels another user's schedule, and an
// id of someone else is answered exactly like an unknown id.
func TestUsersNeverSeeEachOther(t *testing.T) {
	f := newFixture(t, defaultLimits())
	mine := f.create(ana, orchestrator.ScheduleRequest{Kind: "remind", Text: "Ana's private note"})
	f.create(bruno, orchestrator.ScheduleRequest{Kind: "remind", Text: "Bruno's private note"})
	unknown := strings.Repeat("0", 64)
	for _, stranger := range []orchestrator.Subject{bruno, other} {
		raw, _ := json.Marshal(f.call(stranger, orchestrator.ScheduleRequest{Action: "list"}))
		if strings.Contains(string(raw), mine) || strings.Contains(string(raw), "Ana's") {
			t.Fatal("list leaked", string(raw))
		}
		for _, action := range []string{"explain", "cancel"} {
			foreign := f.call(stranger, orchestrator.ScheduleRequest{Action: action, ScheduleID: mine})
			missing := f.call(stranger, orchestrator.ScheduleRequest{Action: action, ScheduleID: unknown})
			if foreign.OK || foreign != missing || foreign.Error != "not_found" {
				t.Fatal(action, foreign, missing)
			}
		}
	}
	// The owner still has it, from any chat or agent.
	elsewhere := ana
	elsewhere.SessionID, elsewhere.AgentID = "chat-2", "planner"
	if list := f.call(elsewhere, orchestrator.ScheduleRequest{Action: "list"}); len(*list.Schedules) != 1 || (*list.Schedules)[0].ScheduleID != mine {
		t.Fatal(list)
	}
}

func TestListCancelExplain(t *testing.T) {
	f := newFixture(t, defaultLimits())
	later := f.create(ana, orchestrator.ScheduleRequest{At: "2026-12-09T09:00"})
	sooner := f.create(ana, orchestrator.ScheduleRequest{At: "2026-12-08T09:00"})
	list := f.call(ana, orchestrator.ScheduleRequest{Action: "list"})
	if len(*list.Schedules) != 2 || (*list.Schedules)[0].ScheduleID != sooner || list.Limit != 20 {
		t.Fatal(list)
	}
	for _, bad := range []orchestrator.ScheduleRequest{{Action: "list", ScheduleID: later}, {Action: "cancel", ScheduleID: later, Text: "x"}, {Action: "explain"}, {Action: "cancel", ScheduleID: "nope"}} {
		if out := f.call(ana, bad); out.OK {
			t.Fatal(bad, out)
		}
	}
	canceled := f.call(ana, orchestrator.ScheduleRequest{Action: "cancel", ScheduleID: later})
	if !canceled.OK || canceled.Schedule.Status != "canceled" || canceled.Schedule.NextRun != nil {
		t.Fatal(canceled)
	}
	if again := f.call(ana, orchestrator.ScheduleRequest{Action: "cancel", ScheduleID: later}); again.Error != "not_found" {
		t.Fatal(again)
	}
	explained := f.explain(ana, later)
	if explained.Current != "The schedule is canceled." || len(*explained.Runs) != 0 {
		t.Fatal(explained)
	}
	if waiting := f.explain(ana, sooner); waiting.Current != "The schedule is waiting for its next run." {
		t.Fatal(waiting)
	}
}

func TestStorageFailures(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{})
	f.journal.putErr = errors.New("disk full")
	if _, e := f.service.Schedule(context.Background(), ana, orchestrator.ScheduleRequest{Action: "create", Kind: "remind", Text: "x", At: "2026-12-08T09:00"}); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	if _, e := f.service.Schedule(context.Background(), ana, orchestrator.ScheduleRequest{Action: "cancel", ScheduleID: id}); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	// Memory follows storage: the failed cancel left it active.
	if list := f.call(ana, orchestrator.ScheduleRequest{Action: "list"}); len(*list.Schedules) != 1 {
		t.Fatal(list)
	}
}

func TestLimits(t *testing.T) {
	limits := defaultLimits()
	limits.MaxActivePerUser = 2
	f := newFixture(t, limits)
	f.create(ana, orchestrator.ScheduleRequest{Text: "first"})
	f.create(ana, orchestrator.ScheduleRequest{Text: "second"})
	if out := f.call(ana, orchestrator.ScheduleRequest{Action: "create", Kind: "remind", Text: "x", At: "2026-12-08T09:00"}); out.Error != "limit_reached" {
		t.Fatal(out)
	}
	f.create(bruno, orchestrator.ScheduleRequest{}) // separate quota
}

func TestCapacityEvictsOldestEnded(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := func(i int) string { return strings.Repeat("a", 60) + hex4(i) }
	for i := range maxSchedules {
		f.service.records[id(i)] = &record{ID: id(i), TenantID: "t", ActorID: "a", Status: statusDone, Ended: int64(100 + i)}
	}
	f.service.records[id(0)].Status = statusActive
	f.journal.delErr = errors.New("busy")
	if out := f.call(ana, orchestrator.ScheduleRequest{Action: "create", Kind: "remind", Text: "x", At: "2026-12-08T09:00"}); out.Error != "capacity_reached" {
		t.Fatal(out)
	}
	f.journal.delErr = nil
	f.create(ana, orchestrator.ScheduleRequest{})
	if _, ok := f.service.records[id(1)]; ok {
		t.Fatal("the oldest ended schedule should be evicted")
	}
	if _, ok := f.service.records[id(0)]; !ok {
		t.Fatal("an active schedule must never be evicted")
	}
	if _, ok := f.service.records[id(2)]; !ok {
		t.Fatal("only one schedule should be evicted")
	}
}

// Quotas count bytes, with room reserved for each active schedule's run
// history, so large plans cannot fill the journal and block other users.
func bigPlan(i int) *orchestrator.TaskPlan {
	p := plan(7)
	for j := range p.Nodes[0].Calls {
		p.Nodes[0].Calls[j].Arguments = json.RawMessage(fmt.Sprintf(`{"n":%d,"blob":"%s"}`, i, strings.Repeat("x", 4<<10)))
	}
	return p
}

// fill creates large task schedules for s until one is refused and returns
// how many were created and the refusal.
func (f *fixture) fill(s orchestrator.Subject) (int, orchestrator.ScheduleResponse) {
	for i := range 100 {
		out := f.call(s, orchestrator.ScheduleRequest{Action: "create", Kind: "task", Text: "x", At: "2026-12-08T09:00", TaskPlan: bigPlan(i)})
		if !out.OK {
			return i, out
		}
	}
	return 100, orchestrator.ScheduleResponse{}
}

// Quotas count bytes, with room reserved for each active schedule's run
// history, so large plans cannot fill the journal and block other users.
func TestByteQuotas(t *testing.T) {
	limits := defaultLimits()
	limits.MaxActivePerUser = 100
	f := newFixture(t, limits)
	created, refusal := f.fill(ana)
	_, mine, _ := f.service.usage(ana)
	if created == 0 || refusal.Error != "limit_reached" || !strings.Contains(refusal.Message, "storage") || mine > maxUserBytes {
		t.Fatal(created, refusal, mine)
	}
	// Global budget: other users' schedules fit until it is reached, then
	// creation is refused instead of overfilling storage.
	others := 0
	for u := range 40 {
		n, _ := f.fill(orchestrator.Subject{TenantID: "acme", ActorID: fmt.Sprintf("user-%d", u), AgentID: "assistant", SessionID: "chat"})
		others += n
	}
	total, _, _ := f.service.usage(orchestrator.Subject{})
	if others == 0 || total > maxStoredBytes {
		t.Fatal(others, total)
	}
	if out := f.call(bruno, orchestrator.ScheduleRequest{Action: "create", Kind: "task", Text: "x", At: "2026-12-08T09:00", TaskPlan: bigPlan(1)}); out.Error != "capacity_reached" {
		t.Fatal(out)
	}
	// Every active schedule can still record a full run history and a cancel.
	for id := range f.service.records {
		if f.service.sizes[id]+recordHeadroom > inbox.MaxRecordBytes {
			t.Fatal("record cannot grow within the journal record limit")
		}
	}
}

func TestRetriedCreateIsIdempotent(t *testing.T) {
	f := newFixture(t, defaultLimits())
	request := orchestrator.ScheduleRequest{Action: "create", Kind: "task", Text: "Summarize", At: "2026-12-08T06:00", Repeat: "daily", TaskPlan: plan(1)}
	first := f.call(ana, request)
	second := f.call(ana, request)
	if !second.OK || second.Schedule.ScheduleID != first.Schedule.ScheduleID || second.Message == "" {
		t.Fatal(first, second)
	}
	// Another chat, another user or a different time is a different schedule.
	elsewhere := ana
	elsewhere.SessionID = "chat-2"
	later := request
	later.At = "2026-12-08T07:00"
	for _, c := range []struct {
		s  orchestrator.Subject
		in orchestrator.ScheduleRequest
	}{{elsewhere, request}, {bruno, request}, {ana, later}} {
		if out := f.call(c.s, c.in); out.Schedule.ScheduleID == first.Schedule.ScheduleID {
			t.Fatal("distinct schedule merged")
		}
	}
}

func TestSecretsAreNeverScheduled(t *testing.T) {
	f := newFixture(t, defaultLimits())
	for _, text := range []string{
		"use kvh_abc", "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abcdefgh",
		"-----BEGIN RSA PRIVATE KEY-----", "key AKIAABCDEFGHIJKLMNOP", "token ghp_" + strings.Repeat("a", 36),
		"slack xoxb-1234567890-abc", "sk-" + strings.Repeat("a", 24), "AIza" + strings.Repeat("b", 35),
	} {
		if out := f.call(ana, orchestrator.ScheduleRequest{Action: "create", Kind: "wake", Text: text, At: "2026-12-08T09:00"}); out.Error != "secret_in_schedule" {
			t.Fatal(text, out)
		}
	}
	if out := f.call(ana, orchestrator.ScheduleRequest{Action: "create", Kind: "wake", Text: "Ask the bearer of the report for a summary", At: "2026-12-08T09:00"}); !out.OK {
		t.Fatal("ordinary text refused", out)
	}
}

func hex4(i int) string {
	const digits = "0123456789abcdef"
	return string([]byte{digits[i>>12&15], digits[i>>8&15], digits[i>>4&15], digits[i&15]})
}

func TestNewLoadsAndRejectsInvalidRecords(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{})
	reloaded, e := New(Options{Journal: f.journal, Limits: defaultLimits(), Now: f.clock.Now})
	if e != nil || reloaded.records[id] == nil || reloaded.now == nil {
		t.Fatal(e)
	}
	quiet, e := New(Options{Journal: f.journal, Limits: defaultLimits()})
	if e != nil || quiet.now == nil {
		t.Fatal(e)
	}
	quiet.observe(orchestrator.Event{}) // no observer: events are dropped
	broken := newJournal()
	broken.loadErr = errors.New("integrity")
	if _, e = New(Options{Journal: broken}); e == nil {
		t.Fatal("load error ignored")
	}
	for _, body := range []string{"{", `{"id":"other"}`} {
		bad := newJournal()
		bad.items[strings.Repeat("b", 64)] = []byte(body)
		if _, e = New(Options{Journal: bad}); e == nil {
			t.Fatal("invalid record accepted", body)
		}
	}
}

// The real encrypted journal survives a restart; a second writer is refused.
func TestEncryptedJournalSurvivesRestart(t *testing.T) {
	directory := t.TempDir()
	if e := os.Chmod(directory, 0o700); e != nil {
		t.Fatal(e)
	}
	journal, e := inbox.OpenFileJournal(directory, key)
	if e != nil {
		t.Fatal(e)
	}
	c := &clock{now: t0}
	s, e := New(Options{Journal: journal, Limits: defaultLimits(), Now: c.Now})
	if e != nil {
		t.Fatal(e)
	}
	out, _ := s.Schedule(context.Background(), ana, orchestrator.ScheduleRequest{Action: "create", Kind: "remind", Text: "Secret plan for the board", At: "2026-12-08T09:00"})
	if _, e = inbox.OpenFileJournal(directory, key); e == nil {
		t.Fatal("a second writer opened the journal")
	}
	entries, _ := os.ReadDir(directory)
	for _, entry := range entries {
		data, _ := os.ReadFile(filepath.Join(directory, entry.Name()))
		if bytes.Contains(data, []byte("Secret plan")) {
			t.Fatal("schedule text stored in clear")
		}
	}
	_ = s.Close()
	journal, e = inbox.OpenFileJournal(directory, key)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = journal.Close() }()
	again, e := New(Options{Journal: journal, Limits: defaultLimits(), Now: c.Now})
	if e != nil {
		t.Fatal(e)
	}
	if list, _ := again.Schedule(context.Background(), ana, orchestrator.ScheduleRequest{Action: "list"}); len(*list.Schedules) != 1 || (*list.Schedules)[0].ScheduleID != out.Schedule.ScheduleID {
		t.Fatal(list)
	}
}

// The default zone is São Paulo; a schedule in another zone runs at its own
// wall-clock time, also across that zone's daylight saving change.
func TestOtherTimezones(t *testing.T) {
	f := newFixture(t, defaultLimits())
	f.clock.set(time.Date(2027, 3, 10, 12, 0, 0, 0, time.UTC))
	id := f.create(ana, orchestrator.ScheduleRequest{Kind: "remind", Text: "standup", At: "2027-03-12T09:00", Timezone: "America/New_York", Repeat: "daily"})
	if v := f.explain(ana, id).Schedule; *v.NextRun != "2027-03-12T09:00:00-05:00" || v.Timezone != "America/New_York" {
		t.Fatal(v)
	}
	for _, day := range []int{12, 13, 14, 15} { // New York moves to daylight time on 2027-03-14
		f.clock.set(time.Date(2027, 3, day, 9, 0, 1, 0, newYork))
		f.service.Tick(context.Background())
	}
	runs := *f.explain(ana, id).Runs
	if len(runs) != 4 || runs[0].ScheduledFor != "2027-03-15T09:00:00-04:00" || runs[2].ScheduledFor != "2027-03-13T09:00:00-05:00" {
		t.Fatal(runs)
	}
	sp := f.create(ana, orchestrator.ScheduleRequest{Kind: "remind", Text: "default zone", At: "2027-03-20T09:00"})
	if v := f.explain(ana, sp).Schedule; v.Timezone != "America/Sao_Paulo" || *v.NextRun != "2027-03-20T09:00:00-03:00" {
		t.Fatal(v)
	}
}

func (f *fixture) update(s orchestrator.Subject, in orchestrator.ScheduleRequest) orchestrator.ScheduleResponse {
	in.Action = orchestrator.ScheduleUpdate
	return f.call(s, in)
}

// An update keeps the id, the original agent and chat and the run history,
// changes only what it names, and starts a new occurrence.
func TestUpdateKeepsIdentityAndHistory(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{Kind: "remind", Text: "standup", At: "2026-12-07T15:00", Repeat: "daily"})
	f.clock.set(at(7, 15, 0))
	f.service.Tick(context.Background())
	other := ana
	other.SessionID, other.AgentID = "chat-2", "planner"
	out := f.update(other, orchestrator.ScheduleRequest{ScheduleID: id, Text: "standup, bring the numbers"})
	v := out.Schedule
	if !out.OK || v.ScheduleID != id || v.Text != "standup, bring the numbers" || *v.NextRun != "2026-12-08T15:00:00-03:00" || v.ChatSessionID != "chat-1" || v.AgentID != "assistant" || v.Repeat != "daily" {
		t.Fatalf("%+v", out)
	}
	if runs := *f.explain(ana, id).Runs; len(runs) != 1 || f.service.records[id].Occurrence != 2 {
		t.Fatal(runs, f.service.records[id].Occurrence)
	}
	// A new time zone without a new time keeps the wall-clock time.
	if v = f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Timezone: "America/New_York"}).Schedule; *v.NextRun != "2026-12-08T15:00:00-05:00" {
		t.Fatal(*v.NextRun)
	}
	if v = f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, At: "2026-12-09T08:30", Repeat: "none"}).Schedule; *v.NextRun != "2026-12-09T08:30:00-05:00" || v.Repeat != "none" || v.EndsAt != *v.NextRun {
		t.Fatalf("%+v", v)
	}
	if v = f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Repeat: "weekly"}).Schedule; v.Repeat != "weekly" || v.EndsAt == *v.NextRun {
		t.Fatalf("%+v", v)
	}
}

func TestUpdateKinds(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{Kind: "task", Text: "summarize", TaskPlan: plan(2), Repeat: "daily", Until: "2026-12-20T00:00"})
	// Only the text: the stored plan and until are kept.
	if v := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Text: "summarize briefly"}).Schedule; v.TaskCalls != 2 || v.EndsAt != "2026-12-20T00:00:00-03:00" {
		t.Fatalf("%+v", v)
	}
	if v := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, TaskPlan: plan(3)}).Schedule; v.TaskCalls != 3 {
		t.Fatalf("%+v", v)
	}
	// Another kind drops the plan; back to task needs a new one.
	if v := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Kind: "remind"}).Schedule; v.Kind != "remind" || v.TaskCalls != 0 || len(f.service.records[id].Plan) != 0 {
		t.Fatalf("%+v", v)
	}
	if out := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Kind: "task"}); out.Error != "invalid_task_plan" {
		t.Fatal(out)
	}
	// A stored plan that cannot be read is never silently dropped.
	f.service.records[id].Kind, f.service.records[id].Plan = "task", json.RawMessage(`[`)
	if out := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Text: "y"}); out.Error != "invalid_task_plan" {
		t.Fatal(out)
	}
}

// A refused update changes nothing; only the owner of an active schedule can
// update it, and another user's id is answered like an unknown one.
func TestUpdateIsAllOrNothingAndOwnerOnly(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{Kind: "remind", Text: "original", At: "2026-12-08T09:00"})
	before := *f.service.records[id]
	for _, in := range []orchestrator.ScheduleRequest{
		{ScheduleID: id, At: "yesterday"},
		{ScheduleID: id, At: "2026-12-07T12:00:05"},
		{ScheduleID: id, Text: "use kvh_secret"},
		{ScheduleID: id, Timezone: "Mars/Base"},
		{ScheduleID: id, Until: "2026-12-10T00:00"},
		{ScheduleID: id},
	} {
		if out := f.update(ana, in); out.OK {
			t.Fatal(in, out)
		}
	}
	f.journal.putErr = errors.New("disk full")
	if _, e := f.service.Schedule(context.Background(), ana, orchestrator.ScheduleRequest{Action: "update", ScheduleID: id, Text: "changed"}); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	f.journal.putErr = nil
	if after := *f.service.records[id]; after.Text != before.Text || after.Next != before.Next || after.Occurrence != before.Occurrence {
		t.Fatal("a refused update changed the schedule")
	}
	for _, stranger := range []orchestrator.Subject{bruno, other} {
		foreign := f.update(stranger, orchestrator.ScheduleRequest{ScheduleID: id, Text: "hijack"})
		unknown := f.update(stranger, orchestrator.ScheduleRequest{ScheduleID: strings.Repeat("0", 64), Text: "hijack"})
		if foreign.Error != "not_found" || foreign != unknown {
			t.Fatal(foreign, unknown)
		}
	}
	f.call(ana, orchestrator.ScheduleRequest{Action: "cancel", ScheduleID: id})
	if out := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Text: "revive"}); out.Error != "not_found" {
		t.Fatal("a canceled schedule was updated", out)
	}
}

// Updating at the per-user limit works (the schedule replaces itself), but a
// larger plan that exceeds the user's storage is refused.
func TestUpdateQuotas(t *testing.T) {
	limits := defaultLimits()
	limits.MaxActivePerUser = 1
	f := newFixture(t, limits)
	id := f.create(ana, orchestrator.ScheduleRequest{Kind: "task", Text: "x", TaskPlan: plan(1)})
	if out := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Text: "y"}); !out.OK {
		t.Fatal(out)
	}
	limits.MaxActivePerUser = 100
	f.service.limits = limits
	for i := 0; ; i++ {
		if out := f.call(ana, orchestrator.ScheduleRequest{Action: "create", Kind: "task", Text: "x", At: "2026-12-08T09:00", TaskPlan: bigPlan(i)}); !out.OK {
			break
		}
	}
	if out := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, TaskPlan: bigPlan(999)}); out.Error != "limit_reached" {
		t.Fatal(out)
	}
}

// A delivery of the version that was updated away is not sent.
func TestUpdateStopsInFlightOldVersion(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{})
	f.clock.set(at(7, 15, 0))
	old := f.service.records[id].clone()
	f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, At: "2026-12-07T16:00"})
	f.service.process(context.Background(), old)
	if f.hub.count() != 0 {
		t.Fatal("the old version was delivered")
	}
	f.clock.set(at(7, 16, 0))
	f.service.Tick(context.Background())
	if event, header := f.hub.last(); event.Occurrence != 1 || header.Get("Idempotency-Key") != id+":1:schedule.due" {
		t.Fatalf("%+v", event)
	}
}

// An update that does not change the time keeps the exact instant, also in
// the hour a daylight saving change repeats.
func TestUpdateKeepsTheInstantInARepeatedHour(t *testing.T) {
	f := newFixture(t, defaultLimits())
	f.clock.set(time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC))
	// 01:30 happens twice in New York on 2026-11-01; this is the second one.
	id := f.create(ana, orchestrator.ScheduleRequest{Kind: "remind", Text: "x", At: "2026-11-01T01:30:00-05:00", Timezone: "America/New_York"})
	if v := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Text: "y"}).Schedule; *v.NextRun != "2026-11-01T01:30:00-05:00" {
		t.Fatal("the run moved to the other 01:30", *v.NextRun)
	}
}

// A schedule can still be edited right before it runs, or while its run is
// being retried, and the new text is what gets delivered.
func TestUpdateRightBeforeTheRun(t *testing.T) {
	f := newFixture(t, defaultLimits(), 503)
	id := f.create(ana, orchestrator.ScheduleRequest{Kind: "remind", Text: "old text"})
	f.clock.set(time.Date(2026, 12, 7, 14, 59, 50, 0, saoPaulo))
	if out := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Text: "newer text"}); !out.OK {
		t.Fatal(out)
	}
	f.clock.set(at(7, 15, 0))
	f.service.Tick(context.Background()) // 503: retried
	if out := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Text: "newest text"}); !out.OK {
		t.Fatal(out)
	}
	// A refused update says the schedule did not change.
	if out := f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, At: "never"}); !strings.Contains(out.Message, "not changed") {
		t.Fatal(out)
	}
	f.service.Tick(context.Background())
	if event, _ := f.hub.last(); event.Text != "newest text" {
		t.Fatal(event.Text)
	}
}

// A delivery of a version that was updated meanwhile is kept in the history.
func TestSupersededDeliveryStaysInHistory(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{Repeat: "daily"})
	f.clock.set(at(7, 15, 0))
	old := f.service.records[id].clone()
	f.update(ana, orchestrator.ScheduleRequest{ScheduleID: id, Text: "edited while sending"})
	f.service.finish(context.Background(), old, run{Outcome: delivered, Reason: "ok", Attempts: 1}, f.clock.Now())
	explained := f.explain(ana, id)
	runs := *explained.Runs
	if len(runs) != 1 || runs[0].Occurrence != 0 || runs[0].Outcome != delivered || explained.Schedule.Text != "edited while sending" || *explained.Schedule.NextRun != "2026-12-07T15:00:00-03:00" {
		t.Fatalf("%+v", explained)
	}
}

// Room is made from the caller's own ended schedules first, and every removal
// of a history is audited.
func TestEvictionPrefersOwnHistoryAndIsAudited(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := func(i int) string { return strings.Repeat("b", 60) + hex4(i) }
	for i := range maxSchedules {
		f.service.records[id(i)] = &record{ID: id(i), TenantID: "acme", ActorID: "bruno", Status: statusDone, Ended: int64(10 + i)}
	}
	f.service.records[id(500)].ActorID = "ana" // ana's only ended schedule, newer than many of bruno's
	f.create(ana, orchestrator.ScheduleRequest{})
	if _, ok := f.service.records[id(500)]; ok {
		t.Fatal("the caller's own ended schedule should go first")
	}
	if _, ok := f.service.records[id(0)]; !ok {
		t.Fatal("another user's history was removed while the caller had its own")
	}
	found := false
	for _, e := range *f.events {
		found = found || (e.Component == "get_schedule_retention" && e.Outcome == "evicted" && e.ScheduleID == id(500))
	}
	if !found {
		t.Fatal("eviction not audited")
	}
}

// The store reports how full it is, so a dashboard can warn before it fills.
func TestStorageMetrics(t *testing.T) {
	f := newFixture(t, defaultLimits())
	f.create(ana, orchestrator.ScheduleRequest{})
	f.journal.putErr = errors.New("no space left on device")
	f.clock.set(at(7, 15, 0))
	f.service.Tick(context.Background())
	var out bytes.Buffer
	f.service.WriteMetrics(&out)
	text := out.String()
	for _, line := range []string{
		"tool_orchestrator_schedule_records 1",
		fmt.Sprintf("tool_orchestrator_schedule_record_capacity %d", maxSchedules),
		fmt.Sprintf("tool_orchestrator_schedule_storage_capacity_bytes %d", maxStoredBytes),
		"tool_orchestrator_schedules_held 1",
		"tool_orchestrator_schedule_storage_failures_total 1",
	} {
		if !strings.Contains(text, line) {
			t.Fatal(line, text)
		}
	}
	if strings.Contains(text, "tool_orchestrator_schedule_storage_bytes 0\n") {
		t.Fatal("stored bytes not counted")
	}
	f.clock.set(at(7, 15, 0).Add(storageHold + time.Second))
	out.Reset()
	f.service.WriteMetrics(&out)
	if !strings.Contains(out.String(), "tool_orchestrator_schedules_held 0") {
		t.Fatal("an expired hold is still counted")
	}
}
