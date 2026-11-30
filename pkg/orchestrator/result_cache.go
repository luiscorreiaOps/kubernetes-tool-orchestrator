package orchestrator

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

const (
	MaxCacheEntries = 1024
	MaxCacheBytes   = 8 << 20
	MaxCacheTTL     = 30 * time.Second
)

type CacheOptions struct {
	Entries int
	Bytes   int
	TTL     time.Duration
}

// CacheGrant is trusted, current platform policy. A catalog author cannot mint it.
type CacheGrant struct {
	Classification        string
	AuthorizationRevision string
	TTL                   time.Duration
}

type CacheAuthorizer interface {
	AuthorizeCache(context.Context, Subject, Definition, json.RawMessage) (CacheGrant, error)
}

type cacheEntry struct {
	value   json.RawMessage
	expires time.Time
	access  uint64
}

type resultCache struct {
	mu       sync.Mutex
	options  CacheOptions
	key      string
	entries  map[[32]byte]cacheEntry
	bytes    int
	sequence uint64
	now      func() time.Time
	cancel   context.CancelFunc
	done     chan struct{}
	closed   bool
}

func newResultCache(options CacheOptions) (*resultCache, error) {
	if options.Entries < 1 || options.Entries > MaxCacheEntries || options.Bytes < 1 || options.Bytes > MaxCacheBytes || options.TTL <= 0 || options.TTL > MaxCacheTTL {
		return nil, fmt.Errorf("result cache exceeds supported envelope")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cache := &resultCache{options: options, key: rand.Text(), entries: make(map[[32]byte]cacheEntry), now: time.Now, cancel: cancel, done: make(chan struct{})}
	go cache.maintain(ctx)
	return cache, nil
}

// Close stops cache maintenance and clears owned result buffers. Applications
// embedding a cache-enabled Core must call Close when the Core is retired.
func (c *Core) Close() {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		if closer, ok := c.options.ToolFlags.(interface{ Close() }); ok {
			closer.Close()
		}
		if c.schemas != nil {
			c.schemas.close()
		}
		if c.cache != nil {
			c.cache.cancel()
			<-c.cache.done
		}
		if closer, ok := c.options.Executor.(interface{ Close() }); ok {
			closer.Close()
		}
	})
}

func (c *resultCache) maintain(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer close(c.done)
	for {
		select {
		case <-ctx.Done():
			c.mu.Lock()
			c.closed = true
			for key := range c.entries {
				c.remove(key)
			}
			c.mu.Unlock()
			return
		case <-ticker.C:
			c.mu.Lock()
			c.expire(c.now())
			c.mu.Unlock()
		}
	}
}

func (c *resultCache) remove(key [32]byte) {
	entry := c.entries[key]
	clear(entry.value)
	c.bytes -= len(entry.value)
	delete(c.entries, key)
}

func (c *resultCache) expire(now time.Time) {
	for key, entry := range c.entries {
		if !entry.expires.After(now) {
			c.remove(key)
		}
	}
}

func (c *resultCache) get(key [32]byte) (json.RawMessage, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, false
	}
	c.expire(c.now())
	entry, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	c.sequence++
	entry.access = c.sequence
	c.entries[key] = entry
	return append(json.RawMessage(nil), entry.value...), true
}

func (c *resultCache) put(key [32]byte, value json.RawMessage, ttl time.Duration) {
	if len(value) == 0 || len(value) > MaxResultBytes || len(value) > c.options.Bytes || ttl <= 0 || ttl > c.options.TTL {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	now := c.now()
	c.expire(now)
	if _, exists := c.entries[key]; exists {
		c.remove(key)
	}
	for len(c.entries) >= c.options.Entries || c.bytes+len(value) > c.options.Bytes {
		c.evict()
	}
	c.sequence++
	c.entries[key] = cacheEntry{value: append(json.RawMessage(nil), value...), expires: now.Add(ttl), access: c.sequence}
	c.bytes += len(value)
}

func (c *resultCache) evict() {
	var oldest [32]byte
	sequence := ^uint64(0)
	for key, entry := range c.entries {
		if entry.access < sequence {
			oldest, sequence = key, entry.access
		}
	}
	c.remove(oldest)
}

type cachePermission struct {
	key [32]byte
	ttl time.Duration
}

func (c *Core) cachePermission(ctx context.Context, s Subject, d Definition, revision string, args json.RawMessage) cachePermission {
	if c.cache == nil || d.Effect != "read" {
		return cachePermission{}
	}
	grant, e := c.options.CacheAuthorizer.AuthorizeCache(ctx, s, d, args)
	if e != nil || ctx.Err() != nil || grant.Classification != "public" || !ValidText(grant.AuthorizationRevision, MaxVersionBytes) || grant.TTL <= 0 {
		return cachePermission{}
	}
	taskID, _ := taskAuditIDs(ctx)
	input, e := json.Marshal(struct {
		Subject               Subject
		Definition            Definition
		BindingRevision       string
		AuthorizationRevision string
		Arguments             json.RawMessage
		TaskID                string
	}{s, d, revision, grant.AuthorizationRevision, args, taskID})
	if e != nil {
		return cachePermission{}
	}
	hash := hmac.New(sha256.New, []byte(c.cache.key))
	_, _ = hash.Write(input)
	var key [32]byte
	copy(key[:], hash.Sum(nil))
	return cachePermission{key: key, ttl: min(grant.TTL, c.cache.options.TTL)}
}

func (c *Core) executeWithCache(ctx context.Context, s Subject, d Definition, binding Binding, revision string, args json.RawMessage) (json.RawMessage, error) {
	// A call with secret handles is never cached nor answered from the cache.
	var permission cachePermission
	if len(secretHandles(ctx)) == 0 {
		permission = c.cachePermission(ctx, s, d, revision, args)
	}
	if permission.ttl > 0 {
		if output, hit := c.cache.get(permission.key); hit {
			return c.cachedResult(ctx, s, d, binding, revision, args, output)
		}
	}
	credential, e := c.resolveCredential(ctx, s, d)
	if e != nil {
		return nil, staged(ctx, StageCredential, e)
	}
	output, e := c.executeAndProtect(ctx, s, d, args, credential)
	// A large-result reference is per call and short-lived; never cache it.
	if e == nil && permission.ttl > 0 && !isLargeEnvelope(output) {
		c.cache.put(permission.key, output, permission.ttl)
	}
	return output, e
}

func (c *Core) recheckCachedAccess(ctx context.Context, s Subject, d Definition, binding Binding, revision string, args json.RawMessage) error {
	if ctx.Err() != nil {
		return fail(codeTimeout, executionDeadlineMessage)
	}
	if e := authorizeTask(ctx, c, s, d.ID); e != nil {
		return e
	}
	if e := c.recheckBinding(ctx, s, d, binding, revision); e != nil {
		return e
	}
	return c.authorizeEffect(ctx, s, d, args)
}

// cachedResult answers from the cache after access is checked again.
func (c *Core) cachedResult(ctx context.Context, s Subject, d Definition, binding Binding, revision string, args, output json.RawMessage) (json.RawMessage, error) {
	if e := c.recheckCachedAccess(ctx, s, d, binding, revision, args); e != nil {
		return nil, staged(ctx, StageCache, e)
	}
	if e := c.checkToolFlags(ctx, s, d.Entry); e != nil {
		return nil, e
	}
	expires, e := c.authorizeDispatch(ctx, s, d, args)
	if e != nil {
		return nil, e
	}
	traceOf(ctx).cacheHit = true
	cleaned, e := protectResult(output, nil, c.reveal(d))
	if e != nil {
		return nil, staged(ctx, StageProtection, e)
	}
	if e = checkDispatchDeadline(ctx, expires); e != nil {
		return nil, e
	}
	if e = c.checkToolFlags(ctx, s, d.Entry); e != nil {
		return nil, e
	}
	return cleaned, nil
}
