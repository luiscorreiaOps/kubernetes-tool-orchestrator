package orchestrator

import (
	"context"
	"errors"
	"sync"
	"time"
)

// errRevoked is the cancellation cause of an execution whose access was
// removed while it ran.
var errRevoked = errors.New("tool access revoked during execution")

const maxRevocationCheck = 60 * time.Second

type runningExecution struct {
	subject    Subject
	definition Definition
	cancel     context.CancelCauseFunc
}

type runningSet struct {
	mu   sync.Mutex
	next uint64
	all  map[uint64]runningExecution
}

func (r *runningSet) add(e runningExecution) func() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next++
	id := r.next
	r.all[id] = e
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.all, id)
	}
}

func (r *runningSet) snapshot() []runningExecution {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]runningExecution, 0, len(r.all))
	for _, e := range r.all {
		out = append(out, e)
	}
	return out
}

// watchRevocation registers a dispatched execution so RunRevocation can cancel
// it when its access is removed. It returns the context to dispatch with and
// the function that unregisters it.
func (c *Core) watchRevocation(ctx context.Context, s Subject, d Definition) (context.Context, func()) {
	if c.options.RevocationCheck <= 0 {
		return ctx, func() {}
	}
	ctx, cancel := context.WithCancelCause(ctx)
	remove := c.running.add(runningExecution{subject: s, definition: d, cancel: cancel})
	return ctx, func() { remove(); cancel(nil) }
}

// RunRevocation rechecks the access of running executions every
// RevocationCheck and cancels those whose tool is no longer bound to the agent
// or is denied by a feature flag. An unavailable registry or flag source does
// not cancel anything; a version change lets the running call finish. A
// cancelled call may already have had external effects.
func (c *Core) RunRevocation(ctx context.Context) {
	if c.options.RevocationCheck <= 0 {
		return
	}
	ticker := time.NewTicker(c.options.RevocationCheck)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.revokeOnce(ctx)
		}
	}
}

func (c *Core) revokeOnce(ctx context.Context) {
	bindings := map[Subject]AgentBindings{}
	for _, running := range c.running.snapshot() {
		check, cancel := context.WithTimeout(ctx, min(c.options.RevocationCheck, 5*time.Second))
		err := c.stillAuthorized(check, running.subject, running.definition, bindings)
		cancel()
		if Code(err) == codeForbidden {
			running.cancel(errRevoked)
		}
	}
}

// stillAuthorized reports codeForbidden only for a definite loss of access.
func (c *Core) stillAuthorized(ctx context.Context, s Subject, d Definition, cache map[Subject]AgentBindings) error {
	fresh, cached := cache[s]
	if !cached {
		// The registry is asked directly: c.bindings turns any registry error
		// into forbidden (right for new calls), but an outage is not a revocation.
		var e error
		if fresh, e = c.options.Registry.Bindings(ctx, s); e != nil {
			return fail(codeUnavailable, "bindings unavailable; running execution kept")
		}
		cache[s] = fresh
	}
	if binding, ok := bound(fresh, d.ID); !ok || binding.RemoteName != d.RemoteName {
		return fail(codeForbidden, errRevoked.Error())
	}
	return c.checkToolFlags(ctx, s, d.Entry)
}
