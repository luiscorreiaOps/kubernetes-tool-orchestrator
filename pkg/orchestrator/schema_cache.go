package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/xeipuuv/gojsonschema"
)

// SchemaCacheOptions bounds compiled schemas only. It never caches grants,
// definitions, routes, arguments, results, approvals or credentials. Bytes is
// the serialized-schema budget; compiled heap has additional overhead.
type SchemaCacheOptions struct {
	Entries          int
	Bytes            int
	PerTenantEntries int
	TTL              time.Duration
}

type schemaCacheKey struct {
	subject       Subject
	tool, version string
	digest        [32]byte
}
type compiledSchemaEntry struct {
	schema  *gojsonschema.Schema
	expires time.Time
	bytes   int
	access  uint64
}
type schemaCache struct {
	stats    schemaCacheStats
	options  SchemaCacheOptions
	gate     chan struct{}
	entries  map[schemaCacheKey]compiledSchemaEntry
	tenants  map[string]int
	bytes    int
	sequence uint64
	closed   bool
	now      func() time.Time
}

func newSchemaCache(options *SchemaCacheOptions) (*schemaCache, error) {
	if options == nil {
		return nil, nil
	}
	if options.Entries < 1 || options.Entries > 128 || options.Bytes < 1024 || options.Bytes > 2<<20 || options.PerTenantEntries < 1 || options.PerTenantEntries > options.Entries || options.TTL < time.Second || options.TTL > 5*time.Minute {
		return nil, fmt.Errorf("schema cache limits exceed supported envelope")
	}
	return &schemaCache{options: *options, gate: make(chan struct{}, 1), entries: map[schemaCacheKey]compiledSchemaEntry{}, tenants: map[string]int{}, now: time.Now}, nil
}

func (cache *schemaCache) compiled(ctx context.Context, s Subject, d Definition) (*gojsonschema.Schema, error) {
	if ctx.Err() != nil {
		return nil, fail(codeTimeout, executionDeadlineMessage)
	}
	if len(d.Schema) == 0 || len(d.Schema) > MaxSchemaBytes {
		return nil, fmt.Errorf("schema missing or too large")
	}
	key := schemaCacheKey{subject: s, tool: d.ID, version: d.Version, digest: sha256.Sum256(d.Schema)}
	select {
	case cache.gate <- struct{}{}:
	case <-ctx.Done():
		return nil, fail(codeTimeout, executionDeadlineMessage)
	}
	defer func() { <-cache.gate }()
	if cache.closed {
		return nil, fail(codeUnavailable, "schema cache closed")
	}
	now := cache.now()
	for key, entry := range cache.entries {
		if !entry.expires.After(now) {
			cache.remove(key)
			cache.stats.expired.Add(1)
		}
	}
	cache.sequence++
	if entry, ok := cache.entries[key]; ok {
		cache.stats.hits.Add(1)
		entry.access = cache.sequence
		cache.entries[key] = entry
		return entry.schema, nil
	}
	// Schemas are bounded, reference-free and operator-published. Serializing
	// misses prevents same-key compilation storms; waiting callers can cancel.
	cache.stats.misses.Add(1)
	started := time.Now()
	schema, err := compileSchema(d.Schema)
	cache.stats.compilations.Add(1)
	cache.stats.compileNS.Add(uint64(time.Since(started)))
	if err != nil {
		cache.stats.errors.Add(1)
		return nil, err
	}
	size := len(d.Schema)
	if size > cache.options.Bytes {
		cache.stats.bypassed.Add(1)
		return schema, nil
	}
	for cache.tenants[s.TenantID] >= cache.options.PerTenantEntries {
		cache.evict(s.TenantID)
	}
	for len(cache.entries) >= cache.options.Entries || cache.bytes+size > cache.options.Bytes {
		cache.evict("")
	}
	cache.entries[key] = compiledSchemaEntry{schema: schema, expires: cache.now().Add(cache.options.TTL), bytes: size, access: cache.sequence}
	cache.tenants[s.TenantID]++
	cache.bytes += size
	cache.stats.entries.Store(int64(len(cache.entries)))
	cache.stats.bytes.Store(int64(cache.bytes))
	return schema, nil
}

func (cache *schemaCache) remove(key schemaCacheKey) {
	cache.bytes -= cache.entries[key].bytes
	delete(cache.entries, key)
	cache.stats.entries.Store(int64(len(cache.entries)))
	cache.stats.bytes.Store(int64(cache.bytes))
	cache.tenants[key.subject.TenantID]--
	if cache.tenants[key.subject.TenantID] == 0 {
		delete(cache.tenants, key.subject.TenantID)
	}
}
func (cache *schemaCache) evict(tenant string) {
	var oldest schemaCacheKey
	sequence := ^uint64(0)
	for key, entry := range cache.entries {
		if (tenant == "" || key.subject.TenantID == tenant) && entry.access < sequence {
			oldest, sequence = key, entry.access
		}
	}
	cache.remove(oldest)
	cache.stats.evicted.Add(1)
}
func (cache *schemaCache) close() {
	cache.gate <- struct{}{}
	defer func() { <-cache.gate }()
	cache.closed = true
	clear(cache.entries)
	clear(cache.tenants)
	cache.bytes = 0
	cache.stats.entries.Store(0)
	cache.stats.bytes.Store(0)
}

func (c *Core) compiledSchema(ctx context.Context, s Subject, d Definition) (*gojsonschema.Schema, error) {
	if c.schemas == nil {
		return compileSchema(d.Schema)
	}
	return c.schemas.compiled(ctx, s, d)
}

func schemaValidationFailure(err error, message string) error {
	if Code(err) == codeTimeout || Code(err) == codeUnavailable {
		return err
	}
	return fail("invalid_schema", message)
}

func (c *Core) validateArguments(ctx context.Context, s Subject, d Definition, args json.RawMessage) error {
	if c.schemas == nil {
		return validateCallArguments(d, args)
	}
	compiled, err := c.compiledSchema(ctx, s, d)
	if err != nil {
		return schemaValidationFailure(err, "tool schema unavailable")
	}
	if ctx.Err() != nil {
		return fail(codeTimeout, executionDeadlineMessage)
	}
	return validateCompiledArguments(compiled, args)
}

// Counters never contain identifiers. Gauges count resident entries (including
// lazily expired entries until the next lookup), and serialized schema bytes.
type schemaCacheStats struct {
	hits, misses, compilations, errors, compileNS atomic.Uint64
	evicted, expired, bypassed                    atomic.Uint64
	entries, bytes                                atomic.Int64
}
