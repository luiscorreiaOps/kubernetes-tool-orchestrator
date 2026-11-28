package orchestrator

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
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
	started atomic.Bool
	dropped atomic.Uint64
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
	if q.stopped {
		q.dropped.Add(1)
		return
	}
	select {
	case q.events <- event:
	default:
		q.dropped.Add(1)
	}
}

func auditEventBytes(e Event) int {
	return len(e.Component) + len(e.InvocationID) + len(e.TenantID) + len(e.ActorID) + len(e.AgentID) + len(e.SessionID) + len(e.ToolID) + len(e.Version) + len(e.TaskID) + len(e.ParentTaskID) + len(e.Outcome)
}

// Dropped counts rejected events and queued events discarded during shutdown.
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
	defer q.mu.Unlock()
	q.stopped = true
	for {
		select {
		case <-q.events:
			q.dropped.Add(1)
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
