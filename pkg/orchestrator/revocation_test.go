package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type switchableBindings struct {
	mu      sync.Mutex
	bound   bool
	failing bool
	calls   atomic.Int32
}

func (b *switchableBindings) get() (AgentBindings, error) {
	b.calls.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failing {
		return AgentBindings{}, errors.New("registry down")
	}
	if !b.bound {
		return AgentBindings{Revision: "2"}, nil
	}
	return AgentBindings{"1", []Binding{{"id-a", "echo"}}}, nil
}

func (b *switchableBindings) set(bound, failing bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bound, b.failing = bound, failing
}

func revocationCore(t *testing.T, b *switchableBindings, interval time.Duration, release chan struct{}) *Core {
	t.Helper()
	started := make(chan struct{}, 4)
	c := fixture(t, &fakeRegistry{bindings: b.get}, func(o *Options) {
		o.RevocationCheck = interval
		o.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
			started <- struct{}{}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return json.RawMessage(`{"ok":true}`), nil
			}
		})
	})
	return c
}

func TestRevokedGrantCancelsTheRunningExecution(t *testing.T) {
	b := &switchableBindings{bound: true}
	c := revocationCore(t, b, 10*time.Millisecond, make(chan struct{}))
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	go c.RunRevocation(ctx)
	done := make(chan error, 1)
	go func() { _, e := c.Execute(t.Context(), subject, call); done <- e }()
	for len(c.running.snapshot()) == 0 {
		time.Sleep(time.Millisecond)
	}
	b.set(false, false)
	select {
	case e := <-done:
		if Code(e) != codeForbidden || e.Error() != errRevoked.Error() {
			t.Fatal("revoked execution not cancelled as forbidden", e)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("revoked execution kept running")
	}
	if len(c.running.snapshot()) != 0 {
		t.Fatal("cancelled execution still tracked")
	}
}

func TestUnavailableRegistryDoesNotCancelRunningExecutions(t *testing.T) {
	b := &switchableBindings{bound: true}
	release := make(chan struct{})
	c := revocationCore(t, b, 5*time.Millisecond, release)
	done := make(chan error, 2)
	for range 2 {
		go func() { _, e := c.Execute(t.Context(), subject, call); done <- e }()
	}
	for len(c.running.snapshot()) < 2 {
		time.Sleep(time.Millisecond)
	}
	before := b.calls.Load()
	c.revokeOnce(t.Context())
	if b.calls.Load() != before+1 {
		t.Fatal("bindings not shared across executions of one subject", b.calls.Load()-before)
	}
	b.set(true, true)
	c.revokeOnce(t.Context())
	close(release)
	for range 2 {
		if e := <-done; e != nil {
			t.Fatal("execution cancelled without a definite revocation", e)
		}
	}
}

func TestRevocationDisabledAndBounds(t *testing.T) {
	c := fixture(t, nil, nil)
	ctx, unwatch := c.watchRevocation(t.Context(), subject, definition)
	unwatch()
	if ctx != t.Context() || len(c.running.snapshot()) != 0 {
		t.Fatal("tracked while disabled")
	}
	c.RunRevocation(t.Context()) // returns at once when disabled
	stopped, stop := context.WithCancel(t.Context())
	stop()
	enabled := fixture(t, nil, func(o *Options) { o.RevocationCheck = time.Second })
	enabled.RunRevocation(stopped)
	for _, interval := range []time.Duration{-time.Second, 61 * time.Second} {
		if _, e := New(Options{Registry: &fakeRegistry{}, Executor: executeFunc(nil), RevocationCheck: interval}); e == nil {
			t.Fatal(interval)
		}
	}
}
