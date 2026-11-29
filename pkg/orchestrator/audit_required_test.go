package orchestrator

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestAuditRequiredRefusesExecutionWithoutCapacity(t *testing.T) {
	events := make(chan Event, 4)
	queue, err := NewAuditQueue(1, ObserverFunc(func(e Event) { events <- e }))
	if err != nil {
		t.Fatal(err)
	}
	executed := 0
	c := fixture(t, nil, func(o *Options) {
		o.Observer, o.AuditRequired = queue, true
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			executed++
			return json.RawMessage(`{"ok":true}`), nil
		})
	})
	queue.Observe(Event{Component: "filler"})
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != codeUnavailable || executed != 0 {
		t.Fatal("executed without audit capacity", e, executed)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go queue.Run(ctx)
	if e := <-events; e.Component != "filler" {
		t.Fatal(e)
	}
	if _, e := c.Execute(t.Context(), subject, call); e != nil || executed != 1 {
		t.Fatal(e, executed)
	}
	if e := <-events; e.Component != "tool-execution" || e.Outcome != "ok" {
		t.Fatal("reserved execution event lost", e)
	}
}

func TestAuditReservationKeepsCapacityAndHandlesShutdown(t *testing.T) {
	queue, _ := NewAuditQueue(2, ObserverFunc(func(Event) {}))
	emit, ok := queue.Reserve()
	if !ok {
		t.Fatal("reservation refused with free capacity")
	}
	queue.Observe(Event{Component: "best-effort"})
	queue.Observe(Event{Component: "dropped: capacity held by the reservation"})
	if queue.Dropped() != 1 {
		t.Fatal("best-effort event used reserved capacity", queue.Dropped())
	}
	if _, ok := queue.Reserve(); ok {
		t.Fatal("reservation over capacity")
	}
	emit(Event{Component: "reserved", ToolID: strings.Repeat("x", MaxAuditEventBytes)})
	if queue.Dropped() != 2 {
		t.Fatal("oversized reserved event not counted", queue.Dropped())
	}
	ctx, cancel := context.WithCancel(t.Context())
	late, ok := queue.Reserve()
	if !ok {
		t.Fatal("capacity not returned")
	}
	cancel()
	queue.Run(ctx)
	late(Event{Component: "after shutdown"})
	if _, ok := queue.Reserve(); ok || queue.Dropped() < 3 {
		t.Fatal("stopped queue reserved or kept a late event", queue.Dropped())
	}
	if _, err := New(Options{Registry: &fakeRegistry{}, Executor: executeFunc(nil), AuditRequired: true, Observer: ObserverFunc(func(Event) {})}); err == nil {
		t.Fatal("audit_required accepted without a reserving queue")
	}
}

func TestAuditRequiredForWritesOnly(t *testing.T) {
	events := make(chan Event, 4)
	queue, err := NewAuditQueue(1, ObserverFunc(func(e Event) { events <- e }))
	if err != nil {
		t.Fatal(err)
	}
	effect := "read"
	registry := &fakeRegistry{definition: func(string) (Definition, error) {
		d := definition
		d.Effect = effect
		return d, nil
	}}
	executed := 0
	c := fixture(t, registry, func(o *Options) {
		o.Observer, o.AuditRequired, o.AuditWritesOnly = queue, true, true
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return nil })
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			executed++
			return json.RawMessage(`{"ok":true}`), nil
		})
	})
	queue.Observe(Event{Component: "filler"})
	if _, e := c.Execute(t.Context(), subject, call); e != nil || executed != 1 {
		t.Fatal("a read must run when the audit queue is full", e, executed)
	}
	effect = "write"
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != codeUnavailable || executed != 1 {
		t.Fatal("write executed without audit capacity", e, executed)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go queue.Run(ctx)
	if e := <-events; e.Component != "filler" {
		t.Fatal(e)
	}
	if _, e := c.Execute(t.Context(), subject, call); e != nil || executed != 2 {
		t.Fatal(e, executed)
	}
	if e := <-events; e.Component != "tool-execution" || e.Outcome != "ok" {
		t.Fatal("reserved write event lost", e)
	}
}
