package orchestrator

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const MaxAuditQueue = 1024
const MaxAuditEventBytes = 2048

// AuditQueue provides bounded, best-effort telemetry. It is not a durable audit
// ledger. Mandatory persisted audit/approval belongs in the platform Policy.
// A blocked sink can occupy at most one worker and cannot hold tool completion
// or service shutdown. The worker is never restarted inside this queue instance.
type AuditQueue struct {
	sink    Observer
	events  chan Event
	mu      sync.Mutex
	stopped bool
	// reserved counts capacity held for events that must not be dropped
	// (audit_required executions); guarded by mu, like every send.
	reserved int
	started  atomic.Bool
	dropped  atomic.Uint64
}

func NewAuditQueue(capacity int, sink Observer) (*AuditQueue, error) {
	if capacity < 1 || capacity > MaxAuditQueue || sink == nil {
		return nil, fmt.Errorf("invalid bounded audit queue")
	}
	return &AuditQueue{sink: sink, events: make(chan Event, capacity)}, nil
}

func (q *AuditQueue) Observe(event Event) {
	if auditEventBytes(event) > MaxAuditEventBytes {
		q.dropped.Add(1)
		return
	}
	if event.ExitCode != nil {
		exit := *event.ExitCode
		event.ExitCode = &exit
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.stopped || q.freeLocked() <= 0 {
		q.dropped.Add(1)
		return
	}
	q.events <- event
}

func (q *AuditQueue) freeLocked() int { return cap(q.events) - len(q.events) - q.reserved }

// Reserve holds queue capacity for one event. It returns false when the queue
// is full or stopped, so the caller can refuse the action instead of running
// it without a record. The returned function enqueues the event into the held
// capacity; it must be called exactly once.
func (q *AuditQueue) Reserve() (func(Event), bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.stopped || q.freeLocked() <= 0 {
		return nil, false
	}
	q.reserved++
	return func(event Event) {
		q.mu.Lock()
		defer q.mu.Unlock()
		q.reserved--
		if q.stopped || auditEventBytes(event) > MaxAuditEventBytes {
			q.dropped.Add(1)
			return
		}
		q.events <- event
	}, true
}

func auditEventBytes(e Event) int {
	return len(e.Component) + len(e.InvocationID) + len(e.TenantID) + len(e.ActorID) + len(e.AgentID) + len(e.SessionID) + len(e.ToolID) + len(e.Version) + len(e.TaskID) + len(e.ParentTaskID) + len(e.Outcome) + len(e.SecretAlias) + len(e.SecretHandleID) + len(e.Purpose)
}

// Dropped counts rejected events and queued events a blocked sink could not
// take within AuditFlushGrace at shutdown.
// A sink accepting an event is not proof of durable delivery.
func (q *AuditQueue) Dropped() uint64 { return q.dropped.Load() }

func (q *AuditQueue) Run(ctx context.Context) {
	if !q.started.CompareAndSwap(false, true) {
		return
	}
	done := make(chan struct{})
	go func() { defer close(done); q.drain(ctx) }()
	select {
	case <-ctx.Done():
	case <-done:
	}
	q.mu.Lock()
	q.stopped = true
	q.mu.Unlock()
	// Deliver what is already queued while the sink keeps up, for at most
	// AuditFlushGrace, so a blocked sink still cannot hold shutdown.
	flushed := make(chan struct{})
	go func() { defer close(flushed); <-done; q.flush() }()
	select {
	case <-flushed:
	case <-time.After(AuditFlushGrace):
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		select {
		case <-q.events:
			q.dropped.Add(1)
		default:
			return
		}
	}
}

// AuditFlushGrace bounds how long shutdown delivers already queued events.
var AuditFlushGrace = 2 * time.Second

func (q *AuditQueue) flush() {
	for {
		select {
		case event := <-q.events:
			q.sink.Observe(event)
		default:
			return
		}
	}
}

func (q *AuditQueue) drain(ctx context.Context) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case event := <-q.events:
			q.sink.Observe(event)
		}
	}
}
