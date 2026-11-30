package schedule

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func at(day, hour, minute int) time.Time {
	return time.Date(2026, 12, day, hour, minute, 1, 0, saoPaulo)
}

func TestDueRunIsDeliveredOnceAndSigned(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{Kind: "task", Text: "Summarize the results", TaskPlan: plan(1)})
	f.service.Tick(context.Background())
	if f.hub.count() != 0 {
		t.Fatal("delivered early")
	}
	f.clock.set(at(7, 15, 0))
	f.service.Tick(context.Background())
	f.service.Tick(context.Background())
	if f.hub.count() != 1 {
		t.Fatal(f.hub.count())
	}
	event, header := f.hub.last()
	if event.Event != eventDue || event.Kind != "task" || event.ActorID != "ana" || event.ChatSessionID != "chat-1" || event.Environment != "dev" || event.ScheduledFor != "2026-12-07T15:00:00-03:00" || !strings.Contains(string(event.TaskPlan), "report.build") {
		t.Fatalf("%+v", event)
	}
	if header.Get("Idempotency-Key") != id+":0:schedule.due" || header.Get("X-KTO-Environment") != "dev" {
		t.Fatal(header)
	}
	explained := f.explain(ana, id)
	runs := *explained.Runs
	if explained.Schedule.Status != "done" || len(runs) != 1 || runs[0].Outcome != "delivered" || runs[0].UserNotifiedOfMiss != nil || runs[0].Explanation != Explanations["ok"] {
		t.Fatalf("%+v", explained)
	}
	var audited []string
	for _, e := range *f.events {
		audited = append(audited, e.Operation+"/"+e.Outcome)
		if strings.Contains(e.ScheduleID+e.ActorID+e.ErrorReason, "Summarize") {
			t.Fatal("audit carries text")
		}
	}
	if strings.Join(audited, ",") != "schedule.due/delivered" {
		t.Fatal(audited)
	}
}

func TestSignature(t *testing.T) {
	body := []byte(`{"event":"schedule.due"}`)
	now := time.Unix(1000, 0)
	signature := Sign(key, "1000", "id:0:schedule.due", body)
	if !VerifyEvent(key, "1000", "id:0:schedule.due", signature, body, now.Add(time.Minute)) {
		t.Fatal("valid signature refused")
	}
	for name, ok := range map[string]bool{
		"stale":           VerifyEvent(key, "1000", "id:0:schedule.due", signature, body, now.Add(6*time.Minute)),
		"timestamp":       VerifyEvent(key, "x", "id:0:schedule.due", signature, body, now),
		"body":            VerifyEvent(key, "1000", "id:0:schedule.due", signature, []byte(`{}`), now),
		"signing key":     VerifyEvent(bytes.Repeat([]byte("z"), 32), "1000", "id:0:schedule.due", signature, body, now),
		"idempotency key": VerifyEvent(key, "1000", "id:1:schedule.due", signature, body, now),
	} {
		if ok {
			t.Fatal(name)
		}
	}
}

func TestRepeatingMovesOnWithBoundedHistory(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{At: "2026-12-07T13:00", Repeat: "hourly"})
	for hour := 13; hour < 13+maxRunsKept+3; hour++ {
		f.clock.set(time.Date(2026, 12, 7, 0, 0, 1, 0, saoPaulo).Add(time.Duration(hour) * time.Hour))
		f.service.Tick(context.Background())
	}
	explained := f.explain(ana, id)
	if len(*explained.Runs) != maxRunsKept || *explained.Schedule.NextRun != "2026-12-08T12:00:00-03:00" || (*explained.Runs)[0].Occurrence != maxRunsKept+2 {
		t.Fatalf("%+v", explained)
	}
}

func TestRetryThenMissedWithReason(t *testing.T) {
	f := newFixture(t, defaultLimits(), 503, 503)
	id := f.create(ana, orchestrator.ScheduleRequest{})
	f.clock.set(at(7, 15, 0))
	f.service.Tick(context.Background())
	f.service.Tick(context.Background())
	if current := f.explain(ana, id).Current; !strings.Contains(current, "(2 attempts so far)") || !strings.Contains(current, Explanations["hub_unavailable"]) {
		t.Fatal(current)
	}
	f.clock.set(at(7, 15, 16))
	f.service.Tick(context.Background())
	event, header := f.hub.last()
	if event.Event != eventMissed || event.Reason != "hub_unavailable" || header.Get("Idempotency-Key") != id+":0:schedule.missed" {
		t.Fatalf("%+v", event)
	}
	run := (*f.explain(ana, id).Runs)[0]
	if run.Outcome != "missed" || run.Reason != "hub_unavailable" || run.Attempts != 2 || !*run.UserNotifiedOfMiss {
		t.Fatalf("%+v", run)
	}
}

func TestCoordinatorDownSkipsAndTellsTheUser(t *testing.T) {
	f := newFixture(t, defaultLimits(), 503)
	id := f.create(ana, orchestrator.ScheduleRequest{Repeat: "daily"})
	f.clock.set(at(9, 16, 0))
	f.service.Tick(context.Background())
	explained := f.explain(ana, id)
	run := (*explained.Runs)[0]
	if run.Reason != "scheduler_unavailable" || run.SkippedOccurrences != 2 || *run.UserNotifiedOfMiss || *explained.Schedule.NextRun != "2026-12-10T15:00:00-03:00" {
		t.Fatalf("%+v %+v", run, explained.Schedule)
	}
}

func TestRejectedIsFinal(t *testing.T) {
	for _, status := range []int{400, 302} {
		f := newFixture(t, defaultLimits(), status)
		id := f.create(ana, orchestrator.ScheduleRequest{})
		f.clock.set(at(7, 15, 0))
		f.service.Tick(context.Background())
		f.service.Tick(context.Background())
		run := (*f.explain(ana, id).Runs)[0]
		if f.hub.count() != 1 || run.Outcome != "failed" || run.Reason != "hub_rejected" {
			t.Fatal(status, run)
		}
	}
}

func TestCancelDuringDeliveryWins(t *testing.T) {
	f := newFixture(t, defaultLimits(), 503)
	id := f.create(ana, orchestrator.ScheduleRequest{Repeat: "daily"})
	f.clock.set(at(7, 15, 0))
	snapshot := f.service.records[id].clone()
	f.call(ana, orchestrator.ScheduleRequest{Action: "cancel", ScheduleID: id})
	// A run picked up by the tick before the cancel is not delivered.
	f.service.process(context.Background(), snapshot)
	if f.hub.count() != 0 {
		t.Fatal("a canceled schedule was delivered")
	}
	// A cancel that lands while the run is being delivered still wins.
	f.service.records[id].Status = statusActive
	f.service.process(context.Background(), snapshot) // retry path
	f.service.records[id].Status = statusCanceled
	f.service.mu.Lock()
	f.service.store(context.Background(), f.service.records[id].clone(), f.clock.Now())
	f.service.mu.Unlock()
	snapshot.Status = statusActive
	f.service.finish(context.Background(), snapshot, run{Outcome: delivered, Reason: "ok"}, f.clock.Now())
	explained := f.explain(ana, id)
	if explained.Schedule.Status != "canceled" || len(*explained.Runs) != 1 {
		t.Fatalf("%+v", explained)
	}
	// A run of an occurrence that already moved on, or a forgotten schedule, changes nothing.
	snapshot.Occurrence = 7
	f.service.finish(context.Background(), snapshot, run{}, f.clock.Now())
	delete(f.service.records, id)
	f.service.finish(context.Background(), snapshot, run{}, f.clock.Now())
}

// A run whose result cannot be stored is held, not resent every tick, and is
// redelivered with the same key once storage works again.
func TestStorageFailureHoldsThenRedelivers(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{})
	f.journal.putErr = errors.New("disk full")
	f.clock.set(at(7, 15, 0))
	f.service.Tick(context.Background())
	f.service.Tick(context.Background())
	if f.hub.count() != 1 {
		t.Fatal("a held schedule was resent", f.hub.count())
	}
	f.journal.putErr = nil
	f.clock.set(at(7, 15, 0).Add(storageHold + time.Second))
	f.service.Tick(context.Background())
	_, last := f.hub.last()
	if f.hub.count() != 2 || last.Get("Idempotency-Key") != id+":0:schedule.due" || f.explain(ana, id).Schedule.Status != "done" {
		t.Fatal("the run must be redelivered with the same key")
	}
}

// One tick delivers at most PerTick runs and takes users in turn, so many
// runs of one user do not starve another user's single run.
func TestTickBoundsAndFairness(t *testing.T) {
	limits := defaultLimits()
	limits.PerTick, limits.MaxActivePerUser = 4, 10
	f := newFixture(t, limits)
	for i := range 6 {
		f.create(ana, orchestrator.ScheduleRequest{Text: fmt.Sprintf("ana %d", i), At: "2026-12-07T14:0" + strconv.Itoa(i)})
	}
	f.create(bruno, orchestrator.ScheduleRequest{Text: "bruno", At: "2026-12-07T15:00"})
	f.clock.set(at(7, 15, 0))
	f.service.Tick(context.Background())
	if f.hub.count() != 4 {
		t.Fatal(f.hub.count())
	}
	brunoServed := false
	for _, event := range f.hub.received() {
		brunoServed = brunoServed || event.ActorID == "bruno"
	}
	if !brunoServed {
		t.Fatal("one user's backlog starved another user")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.service.Tick(ctx)
	if f.hub.count() != 4 {
		t.Fatal("a canceled tick delivered")
	}
	f.service.Tick(context.Background())
	if f.hub.count() != 7 {
		t.Fatal("the rest was not delivered on the next tick", f.hub.count())
	}
}

func TestRefusalsDoNotMarkDeliveryFailing(t *testing.T) {
	f := newFixture(t, defaultLimits(), 400, 400, 400)
	for i := range 3 {
		f.create(ana, orchestrator.ScheduleRequest{Text: fmt.Sprintf("x%d", i)})
	}
	f.clock.set(at(7, 15, 0))
	f.service.Tick(context.Background())
	if _, ok := f.service.Health(); !ok {
		t.Fatal("refused events marked delivery failing for everyone")
	}
}

func TestPurgeAfterRetention(t *testing.T) {
	f := newFixture(t, defaultLimits())
	id := f.create(ana, orchestrator.ScheduleRequest{})
	f.clock.set(at(7, 15, 0))
	f.service.Tick(context.Background())
	f.clock.set(at(7, 15, 0).Add(retention + time.Minute))
	f.journal.delErr = errors.New("busy")
	f.service.Tick(context.Background())
	if f.service.records[id] == nil {
		t.Fatal("kept in memory until deleted from storage")
	}
	f.journal.delErr = nil
	f.service.Tick(context.Background())
	if f.explain(ana, id).Error != "not_found" || len(f.journal.items) != 0 {
		t.Fatal("not purged")
	}
	expired := false
	for _, e := range *f.events {
		expired = expired || (e.Component == "get_schedule_retention" && e.Outcome == "expired" && e.ScheduleID == id)
	}
	if !expired {
		t.Fatal("expiry not audited")
	}
}

func TestHealthAndMetrics(t *testing.T) {
	f := newFixture(t, defaultLimits(), 503, 503, 503)
	if d, ok := f.service.Health(); !d || !ok {
		t.Fatal("healthy at start")
	}
	for _, minute := range []int{1, 2, 3} {
		f.create(ana, orchestrator.ScheduleRequest{At: "2026-12-08T09:0" + string(rune('0'+minute))})
	}
	f.clock.set(at(8, 9, 4))
	f.service.Tick(context.Background())
	if _, ok := f.service.Health(); ok {
		t.Fatal("three failed deliveries should mark delivery failing")
	}
	f.clock.set(at(8, 9, 4).Add(time.Hour))
	if d, _ := f.service.Health(); d {
		t.Fatal("a loop that has not run should be stalled")
	}
	var out bytes.Buffer
	f.service.WriteMetrics(&out)
	if !strings.Contains(out.String(), "tool_orchestrator_schedules_active 3") || !strings.Contains(out.String(), `tool_orchestrator_schedule_deliveries_total{outcome="retry"} 3`) {
		t.Fatal(out.String())
	}
}

func TestRunStopsWithContext(t *testing.T) {
	f := newFixture(t, Limits{Timezone: "UTC", MaxActivePerUser: 1, Horizon: time.Hour, Grace: time.Minute, Tick: time.Millisecond, PerTick: 1, Parallelism: 1})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.service.Run(ctx); close(done) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
}

func TestHubFailures(t *testing.T) {
	f := newFixture(t, defaultLimits())
	f.service.hub.keyFile = "/nonexistent"
	r := &record{ID: strings.Repeat("c", 64), Timezone: "UTC"}
	if outcome, reason := f.service.hub.send(context.Background(), f.service.event(r, eventDue, ""), "k"); outcome != retry || reason != "hub_key_unavailable" {
		t.Fatal(outcome, reason)
	}
	f.service.hub.keyFile = writeFile(t, "short", []byte("short"))
	if _, reason := f.service.hub.send(context.Background(), Event{}, "k"); reason != "hub_key_unavailable" {
		t.Fatal(reason)
	}
	hub, _ := NewHub(HubConfig{URL: "http://127.0.0.1:1/x", KeyFile: writeFile(t, "key", key)}, egress.Config{}, "")
	if outcome, reason := hub.send(context.Background(), Event{}, "k"); outcome != retry || reason != "hub_unreachable" {
		t.Fatal(outcome, reason)
	}
	if _, e := NewHub(HubConfig{URL: "https://hub.example"}, egress.Config{CAFile: "/nonexistent"}, ""); e == nil {
		t.Fatal("invalid outbound accepted")
	}
	if _, e := NewHub(HubConfig{URL: "https://hub.example"}, egress.Config{Direct: true}, ""); e != nil {
		t.Fatal(e)
	}
}

func TestTimes(t *testing.T) {
	for _, value := range []string{"", strings.Repeat("1", 41), "tomorrow"} {
		if _, ok := parseTime(value, saoPaulo); ok {
			t.Fatal(value)
		}
	}
	friday := time.Date(2026, 12, 11, 9, 0, 0, 0, saoPaulo)
	wall := [3]int{9, 0, 0}
	if got := advance(friday, "weekdays", wall); !got.Equal(time.Date(2026, 12, 14, 9, 0, 0, 0, saoPaulo)) {
		t.Fatal(got)
	}
	if got := advance(friday, "weekly", wall); got.Day() != 18 {
		t.Fatal(got)
	}
	// New York leaves daylight saving on 2026-11-01: daily keeps 09:00 (25 h), hourly is 1 h.
	before := time.Date(2026, 10, 31, 9, 0, 0, 0, newYork)
	if got := advance(before, "daily", wall); got.Hour() != 9 || got.Sub(before) != 25*time.Hour {
		t.Fatal(got)
	}
	if got := advance(before, "hourly", wall); got.Sub(before) != time.Hour {
		t.Fatal(got)
	}
	r := &record{Repeat: "daily", Timezone: "America/Sao_Paulo", Wall: wall, Next: time.Date(2026, 12, 7, 9, 0, 0, 0, saoPaulo).Unix(), Until: time.Date(2026, 12, 8, 9, 0, 0, 0, saoPaulo).Unix()}
	if next, skipped := following(r, t0); next == nil || next.Day() != 8 || skipped != 0 {
		t.Fatal(next, skipped)
	}
	if next, _ := following(r, at(8, 10, 0)); next != nil {
		t.Fatal("past until")
	}
}

func TestConfig(t *testing.T) {
	token := writeFile(t, "token", bytes.Repeat([]byte("t"), 32))
	replica := Config{CoordinatorURL: "http://kto-schedule.svc:8080", ServiceTokenFile: token, AllowedAgents: []string{"assistant"}}
	if e := replica.ValidateReplica(); e != nil {
		t.Fatal(e)
	}
	for _, bad := range []Config{
		{CoordinatorURL: "ftp://x", ServiceTokenFile: token},
		{CoordinatorURL: "http://u@x", ServiceTokenFile: token},
		{CoordinatorURL: "http://x?q=1", ServiceTokenFile: token},
		{CoordinatorURL: "http://x"},
		{CoordinatorURL: "http://x", ServiceTokenFile: token, Directory: "/d"},
		{CoordinatorURL: "http://x", ServiceTokenFile: token, AllowedAgents: []string{"a", "a"}},
		{CoordinatorURL: "http://x", ServiceTokenFile: token, AllowedAgents: make([]string, orchestrator.MaxScheduleAgents+1)},
	} {
		if bad.ValidateReplica() == nil {
			t.Fatalf("%+v", bad)
		}
	}
	coordinator := Config{ServiceTokenFile: token, Directory: "/d", KeyFile: "/k", Hub: &HubConfig{URL: "https://hub.example/events", KeyFile: "/h"}}
	limits, e := coordinator.CoordinatorLimits()
	if e != nil || limits.Timezone != DefaultTimezone || limits.MaxActivePerUser != 20 || limits.Horizon != 90*24*time.Hour || limits.Grace != 15*time.Minute || limits.Tick != 10*time.Second {
		t.Fatal(limits, e)
	}
	plain := coordinator
	plain.Hub = &HubConfig{URL: "http://hub.local/e", KeyFile: "/h", AllowHTTP: true}
	plain.Timezone, plain.MaxActivePerUser, plain.HorizonDays, plain.GraceMinutes, plain.TickSeconds = "America/Sao_Paulo", 5, 30, 5, 2
	if limits, e = plain.CoordinatorLimits(); e != nil || limits.MaxActivePerUser != 5 || limits.Tick != 2*time.Second {
		t.Fatal(limits, e)
	}
	tokyo := coordinator
	tokyo.Timezone = "Asia/Tokyo"
	if limits, e = tokyo.CoordinatorLimits(); e != nil || limits.Timezone != "Asia/Tokyo" {
		t.Fatal("another default zone must be accepted", limits, e)
	}
	mutate := func(change func(*Config)) Config {
		c := coordinator
		hub := *coordinator.Hub
		c.Hub = &hub
		change(&c)
		return c
	}
	for i, bad := range []Config{
		mutate(func(c *Config) { c.CoordinatorURL = "http://x" }),
		mutate(func(c *Config) { c.Directory = "" }),
		mutate(func(c *Config) { c.Hub = nil }),
		mutate(func(c *Config) { c.Hub.KeyFile = "" }),
		mutate(func(c *Config) { c.Hub.URL = "http://hub.local/e" }),
		mutate(func(c *Config) { c.Hub.URL = "https://u@hub/e" }),
		mutate(func(c *Config) { c.AllowedAgents = []string{""} }),
		mutate(func(c *Config) { c.Timezone = "Mars/Base" }),
		mutate(func(c *Config) { c.MaxActivePerUser = 101 }),
		mutate(func(c *Config) { c.HorizonDays = 400 }),
		mutate(func(c *Config) { c.GraceMinutes = 121 }),
		mutate(func(c *Config) { c.TickSeconds = 61 }),
		mutate(func(c *Config) { c.DeliveriesPerTick = 2000 }),
		mutate(func(c *Config) { c.DeliveryParallelism = 33 }),
	} {
		if _, e := bad.CoordinatorLimits(); e == nil {
			t.Fatal(i)
		}
	}
	for _, name := range []string{"Local", "../etc", strings.Repeat("A", 65), "Nowhere/City"} {
		if _, ok := LoadZone(name); ok {
			t.Fatal(name)
		}
	}
}
