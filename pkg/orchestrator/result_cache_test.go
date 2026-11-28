package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type cacheAuthorizerFunc func(context.Context, Subject, Definition, json.RawMessage) (CacheGrant, error)

func (f cacheAuthorizerFunc) AuthorizeCache(ctx context.Context, s Subject, d Definition, args json.RawMessage) (CacheGrant, error) {
	return f(ctx, s, d, args)
}

func cacheOptions() CacheOptions { return CacheOptions{Entries: 8, Bytes: 1024, TTL: time.Second} }
func publicGrant() CacheAuthorizer {
	return cacheAuthorizerFunc(func(context.Context, Subject, Definition, json.RawMessage) (CacheGrant, error) {
		return CacheGrant{"public", "authorization-1", time.Second}, nil
	})
}

func cachedCore(t *testing.T, change func(*Options)) (*Core, *atomic.Int32) {
	t.Helper()
	count := &atomic.Int32{}
	c := fixture(t, nil, func(o *Options) {
		cache := cacheOptions()
		o.ResultCache = &cache
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return nil })
		o.CacheAuthorizer = publicGrant()
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			count.Add(1)
			return json.RawMessage(`{"public":"documentation"}`), nil
		})
		if change != nil {
			change(o)
		}
	})
	t.Cleanup(c.Close)
	return c, count
}

func TestPublicCacheIsScopedAndReturnsOwnedCopies(t *testing.T) {
	c, count := cachedCore(t, nil)
	out, e := c.Execute(t.Context(), subject, call)
	if e != nil {
		t.Fatal(e)
	}
	out[0] = 'x'
	out, e = c.Execute(t.Context(), subject, call)
	if e != nil || count.Load() != 1 || out[0] != '{' {
		t.Fatal("cache did not own output", string(out), e, count.Load())
	}
	for _, field := range []string{"tenant", "actor", "agent", "session"} {
		other := subject
		switch field {
		case "tenant":
			other.TenantID = "other"
		case "actor":
			other.ActorID = "other"
		case "agent":
			other.AgentID = "other"
		case "session":
			other.SessionID = "other"
		}
		if _, e = c.Execute(t.Context(), other, call); e != nil {
			t.Fatal(e)
		}
	}
	if count.Load() != 5 {
		t.Fatal("cache crossed an identity boundary", count.Load())
	}
	changed := call
	changed.Arguments = json.RawMessage(`{"message":"different"}`)
	if _, e = c.Execute(t.Context(), subject, changed); e != nil || count.Load() != 6 {
		t.Fatal("arguments were not isolated", e, count.Load())
	}
}

func TestCacheCannotBypassCurrentResourceAuthorization(t *testing.T) {
	var denied atomic.Bool
	c, count := cachedCore(t, func(o *Options) {
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error {
			if denied.Load() {
				return errors.New("revoked")
			}
			return nil
		})
	})
	if _, e := c.Execute(t.Context(), subject, call); e != nil {
		t.Fatal(e)
	}
	denied.Store(true)
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "forbidden" || count.Load() != 1 {
		t.Fatal("cache bypassed revocation", e, count.Load())
	}
}

func TestCacheRequiresExplicitPublicGrantAndNeverCachesWritesOrErrors(t *testing.T) {
	for _, mode := range []string{"sensitive", "unknown-revision", "zero-ttl", "policy-failure", "write", "execution-failure"} {
		t.Run(mode, func(t *testing.T) {
			var executions atomic.Int32
			c, _ := cachedCore(t, func(o *Options) { applyCacheScenario(o, mode, &executions) })
			for range 2 {
				_, _ = c.Execute(t.Context(), subject, call)
			}
			if executions.Load() != 2 {
				t.Fatal("ineligible data was cached", executions.Load())
			}
		})
	}
}

// applyCacheScenario configures one ineligible-cache scenario and counts every
// real execution so the test can prove no result was served from cache.
func applyCacheScenario(o *Options, mode string, executions *atomic.Int32) {
	o.CacheAuthorizer = cacheAuthorizerFunc(func(context.Context, Subject, Definition, json.RawMessage) (CacheGrant, error) {
		return cacheScenarioGrant(mode)
	})
	if mode == "write" {
		o.Registry = &fakeRegistry{definition: func(string) (Definition, error) { d := definition; d.Effect = "write"; return d, nil }}
	}
	o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
		executions.Add(1)
		if mode == "execution-failure" {
			return nil, errors.New("failed")
		}
		return json.RawMessage(`{}`), nil
	})
}

func cacheScenarioGrant(mode string) (CacheGrant, error) {
	grant := CacheGrant{"public", "1", time.Second}
	switch mode {
	case "sensitive":
		grant.Classification = "sensitive"
	case "unknown-revision":
		grant.AuthorizationRevision = ""
	case "zero-ttl":
		grant.TTL = 0
	case "policy-failure":
		return CacheGrant{}, errors.New("classification unavailable")
	}
	return grant, nil
}

func TestCacheConstructionFailsClosed(t *testing.T) {
	base := fixture(t, nil, nil)
	options := cacheOptions()
	for _, change := range []func(*Options){func(o *Options) { o.Policy = nil }, func(o *Options) { o.CacheAuthorizer = nil }, func(o *Options) { invalid := cacheOptions(); invalid.Entries = 0; o.ResultCache = &invalid }} {
		o := Options{Registry: &fakeRegistry{}, Executor: base.options.Executor, ResultCache: &options, Policy: policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return nil }), CacheAuthorizer: publicGrant()}
		change(&o)
		if _, e := New(o); e == nil {
			t.Fatal("cache enabled without bounded authorization")
		}
	}
	for _, invalid := range []CacheOptions{{}, {1025, 1, time.Second}, {1, MaxCacheBytes + 1, time.Second}, {1, 1, 31 * time.Second}} {
		if _, e := newResultCache(invalid); e == nil {
			t.Fatal("unbounded cache accepted")
		}
	}
	base.Close()
}

func newTestResultCache(t *testing.T, options CacheOptions) *resultCache {
	t.Helper()
	cache, e := newResultCache(options)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { cache.cancel(); <-cache.done })
	return cache
}

func TestMemoryCacheEvictsAndClearsExpiredOwnedBuffers(t *testing.T) {
	cache := newTestResultCache(t, CacheOptions{2, 10, time.Second})
	first, second, third := sha256.Sum256([]byte("first")), sha256.Sum256([]byte("second")), sha256.Sum256([]byte("third"))
	cache.put(first, json.RawMessage(`"one"`), time.Second)
	cache.put(second, json.RawMessage(`"two"`), time.Second)
	_, _ = cache.get(first)
	cache.put(third, json.RawMessage(`"new"`), time.Second)
	if _, ok := cache.get(second); ok {
		t.Fatal("least-recently-used entry survived ceiling")
	}
	cache.put(first, json.RawMessage(`1`), time.Second)
	for _, value := range []json.RawMessage{nil, make([]byte, MaxResultBytes+1), make([]byte, 11)} {
		cache.put(first, value, time.Second)
	}
	cache.put(first, json.RawMessage(`1`), 0)
	cache.put(first, json.RawMessage(`1`), 2*time.Second)
	cache.mu.Lock()
	owned := cache.entries[first].value
	cache.now = func() time.Time { return time.Now().Add(time.Hour) }
	cache.mu.Unlock()
	if _, ok := cache.get(first); ok {
		t.Fatal("expired result was served")
	}
	for _, b := range owned {
		if b != 0 {
			t.Fatal("removed owned buffer was not cleared")
		}
	}
}

func TestCacheCloseAndIdleExpirationDoNotRetainValues(t *testing.T) {
	cache := newTestResultCache(t, CacheOptions{2, 100, 10 * time.Millisecond})
	key := sha256.Sum256([]byte("idle"))
	cache.put(key, json.RawMessage(`{"public":true}`), 10*time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for {
		cache.mu.Lock()
		count := len(cache.entries)
		cache.mu.Unlock()
		if count == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("idle expired value was retained")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cache.cancel()
	<-cache.done
	cache.put(key, json.RawMessage(`{}`), time.Millisecond)
	if _, ok := cache.get(key); ok {
		t.Fatal("closed cache retained data")
	}
}
