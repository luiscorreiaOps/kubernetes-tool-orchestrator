package orchestrator

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

func TestAuditQueueBoundsAndShutdownAccounting(t *testing.T) {
	var delivered []string
	sink := ObserverFunc(func(e Event) { delivered = append(delivered, e.ToolID) })
	for _, capacity := range []int{0, MaxAuditQueue + 1} {
		if _, e := NewAuditQueue(capacity, sink); e == nil {
			t.Fatal("unbounded queue accepted")
		}
	}
	if _, e := NewAuditQueue(1, nil); e == nil {
		t.Fatal("missing sink")
	}
	q, e := NewAuditQueue(1, sink)
	if e != nil {
		t.Fatal(e)
	}
	q.Observe(Event{ToolID: "first"})
	q.Observe(Event{ToolID: "overflow"})
	q.Observe(Event{ToolID: strings.Repeat("x", MaxAuditEventBytes+1)})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	q.Run(ctx)
	q.Run(ctx)
	q.Observe(Event{ToolID: "stopped"})
	// The queued event is delivered at shutdown; the rest are counted.
	if q.Dropped() != 3 || len(q.events) != 0 || len(delivered) != 1 || delivered[0] != "first" {
		t.Fatal("queue/shutdown loss was not counted", q.Dropped(), delivered)
	}
	c := fixture(t, nil, func(o *Options) { o.Observer = q })
	var metrics bytes.Buffer
	c.Metrics(&metrics)
	if !strings.Contains(metrics.String(), "tool_orchestrator_audit_events_dropped_total 3") {
		t.Fatal("audit loss was hidden")
	}
}

func TestBlockedAuditSinkCannotBlockCallsOrShutdown(t *testing.T) {
	grace := AuditFlushGrace
	AuditFlushGrace = 50 * time.Millisecond
	t.Cleanup(func() { AuditFlushGrace = grace })
	started, release, sinkFinished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	q, e := NewAuditQueue(2, ObserverFunc(func(Event) { close(started); <-release; close(sinkFinished) }))
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	runFinished := make(chan struct{})
	go func() { q.Run(ctx); close(runFinished) }()
	c := fixture(t, nil, func(o *Options) { o.Observer = q })
	if _, e = c.Execute(t.Context(), subject, call); e != nil {
		t.Fatal(e)
	}
	<-started
	for range 4 {
		if _, e = c.Execute(t.Context(), subject, call); e != nil {
			t.Fatal(e)
		}
	}
	if q.Dropped() != 2 {
		t.Fatal("sink pressure escaped queue ceiling", q.Dropped())
	}
	cancel()
	select {
	case <-runFinished:
	case <-time.After(time.Second):
		t.Fatal("blocked sink held shutdown")
	}
	close(release)
	select {
	case <-sinkFinished:
	case <-time.After(time.Second):
		t.Fatal("sink did not drain")
	}
}

func TestAuditQueueOwnsMutableExitStatus(t *testing.T) {
	events := make(chan Event, 1)
	q, e := NewAuditQueue(1, ObserverFunc(func(event Event) { events <- event }))
	if e != nil {
		t.Fatal(e)
	}
	exit := 17
	q.Observe(Event{ExitCode: &exit})
	exit = 0
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { q.Run(ctx); close(done) }()
	select {
	case event := <-events:
		if *event.ExitCode != 17 {
			t.Fatal("exit status changed after enqueue")
		}
	case <-time.After(time.Second):
		t.Fatal("audit was not delivered")
	}
	cancel()
	<-done
}
