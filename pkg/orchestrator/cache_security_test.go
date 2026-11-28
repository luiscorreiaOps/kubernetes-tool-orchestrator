package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestCacheHitRechecksAuthorizationAfterClassification(t *testing.T) {
	for _, mode := range []string{"binding", "resource", "ancestry"} {
		t.Run(mode, func(t *testing.T) {
			c, count := revocableCachedCore(t, mode)
			run := cachedRunner(t, c, mode)
			if e := run(); e != nil {
				t.Fatal(e)
			}
			if e := run(); e == nil || count.Load() != 1 {
				t.Fatal("cache returned data after an authorization change", mode, e)
			}
		})
	}
}

// revocableCachedCore returns a cache-enabled core whose second cache
// classification changes authorization: "resource" revokes the execution
// policy, any other mode moves the agent binding revision.
func revocableCachedCore(t *testing.T, mode string) (*Core, *atomic.Int32) {
	t.Helper()
	var revision, classifications atomic.Int64
	var denied atomic.Bool
	registry := &fakeRegistry{bindings: func() (AgentBindings, error) {
		return AgentBindings{fmt.Sprint(revision.Load()), []Binding{{call.ToolID, "echo"}}}, nil
	}}
	revoke := func() { revision.Store(1) }
	if mode == "resource" {
		revoke = func() { denied.Store(true) }
	}
	return cachedCore(t, func(o *Options) {
		o.Registry = registry
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error {
			if denied.Load() {
				return errors.New("access revoked")
			}
			return nil
		})
		o.CacheAuthorizer = cacheAuthorizerFunc(func(context.Context, Subject, Definition, json.RawMessage) (CacheGrant, error) {
			if classifications.Add(1) == 2 {
				revoke()
			}
			return CacheGrant{"public", "1", time.Second}, nil
		})
	})
}

// cachedRunner executes the cached call directly, or through a delegated
// child task in "ancestry" mode.
func cachedRunner(t *testing.T, c *Core, mode string) func() error {
	t.Helper()
	if mode != "ancestry" {
		return func() error { _, e := c.Execute(t.Context(), subject, call); return e }
	}
	child := delegateTask(t, beginTask(t, c, taskPolicy()), "child")
	return func() error {
		future, e := child.Start(call)
		if e != nil {
			return e
		}
		_, e = future.Wait(t.Context())
		return e
	}
}

func TestCacheRejectsMalformedKeyMaterialAndCanceledHits(t *testing.T) {
	c, _ := cachedCore(t, nil)
	d := definition
	d.Schema = json.RawMessage(`{`)
	if permission := c.cachePermission(t.Context(), subject, d, "1", call.Arguments); permission.ttl != 0 {
		t.Fatal("invalid key material admitted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if e := c.recheckCachedAccess(ctx, subject, definition, Binding{call.ToolID, "echo"}, "1", call.Arguments); Code(e) != "timeout" {
		t.Fatal("canceled cache access accepted", e)
	}
}

func TestCacheDoesNotReuseResultsAcrossDelegatedTasks(t *testing.T) {
	c, count := cachedCore(t, nil)
	root := beginTask(t, c, taskPolicy())
	first, second := delegateTask(t, root, "child"), delegateTask(t, root, "child")
	for _, child := range []*Task{first, first, second} {
		if _, e := taskCall(t, child).Wait(t.Context()); e != nil {
			t.Fatal(e)
		}
	}
	if count.Load() != 2 {
		t.Fatal("delegated task cache boundaries were not preserved", count.Load())
	}
}
