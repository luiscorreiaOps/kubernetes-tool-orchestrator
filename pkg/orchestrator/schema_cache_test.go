package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xeipuuv/gojsonschema"
)

func schemaCacheOptions() *SchemaCacheOptions {
	return &SchemaCacheOptions{Entries: 4, Bytes: 4096, PerTenantEntries: 2, TTL: time.Minute}
}

type schemaWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *schemaWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestSchemaCacheLimitsAndConstructorFailClosed(t *testing.T) {
	if cache, err := newSchemaCache(nil); err != nil || cache != nil {
		t.Fatal(cache, err)
	}
	for _, change := range []func(*SchemaCacheOptions){
		func(o *SchemaCacheOptions) { o.Entries = 0 }, func(o *SchemaCacheOptions) { o.Entries = 129 }, func(o *SchemaCacheOptions) { o.Bytes = 1023 }, func(o *SchemaCacheOptions) { o.Bytes = 2<<20 + 1 },
		func(o *SchemaCacheOptions) { o.PerTenantEntries = 0 }, func(o *SchemaCacheOptions) { o.PerTenantEntries = o.Entries + 1 }, func(o *SchemaCacheOptions) { o.TTL = time.Millisecond }, func(o *SchemaCacheOptions) { o.TTL = 6 * time.Minute },
	} {
		options := schemaCacheOptions()
		change(options)
		if _, err := New(Options{Registry: &fakeRegistry{}, Executor: executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			return nil, nil
		}), SchemaCache: options}); err == nil {
			t.Fatal("invalid schema cache accepted", options)
		}
	}
}

func TestCompiledSchemasAreScopedVersionedExpiringAndRevocable(t *testing.T) {
	options := schemaCacheOptions()
	options.Entries = 16
	options.PerTenantEntries = 16
	cache, err := newSchemaCache(options)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	cache.now = func() time.Time { return now }
	first, err := cache.compiled(t.Context(), subject, definition)
	if err != nil {
		t.Fatal(err)
	}
	second, err := cache.compiled(t.Context(), subject, definition)
	if err != nil || second != first {
		t.Fatal("identical scope was not reused", err)
	}
	for _, change := range []func(*Subject, *Definition){
		func(s *Subject, _ *Definition) { s.TenantID = "other" }, func(s *Subject, _ *Definition) { s.ActorID = "other" }, func(s *Subject, _ *Definition) { s.AgentID = "other" }, func(s *Subject, _ *Definition) { s.SessionID = "other" },
		func(_ *Subject, d *Definition) { d.ID = "other" }, func(_ *Subject, d *Definition) { d.Version = "2" }, func(_ *Subject, d *Definition) { d.Schema = json.RawMessage(`{"type":"object"}`) },
	} {
		s, d := subject, definition
		change(&s, &d)
		value, err := cache.compiled(t.Context(), s, d)
		if err != nil || value == first {
			t.Fatal("schema cache crossed a scope or content boundary", err)
		}
	}
	now = now.Add(time.Minute)
	expired, err := cache.compiled(t.Context(), subject, definition)
	if err != nil || expired == first || len(cache.entries) != 1 || len(cache.tenants) != 1 {
		t.Fatal("expired entries retained", err, len(cache.entries))
	}
	cache.close()
	if _, err = cache.compiled(t.Context(), subject, definition); Code(err) != codeUnavailable || cache.bytes != 0 || len(cache.entries) != 0 || len(cache.tenants) != 0 {
		t.Fatal("closed cache available", err)
	}
	allowed := true
	registry := &fakeRegistry{bindings: func() (AgentBindings, error) {
		if !allowed {
			return AgentBindings{"2", nil}, nil
		}
		return AgentBindings{"1", []Binding{{definition.ID, definition.RemoteName}}}, nil
	}}
	core := fixture(t, registry, func(o *Options) { o.SchemaCache = schemaCacheOptions() })
	defer core.Close()
	if _, err = core.Execute(t.Context(), subject, call); err != nil {
		t.Fatal(err)
	}
	allowed = false
	if _, err = core.Execute(t.Context(), subject, call); Code(err) != codeForbidden {
		t.Fatal("compiled cache bypassed revoked binding", err)
	}
}

func TestSchemaCacheEvictionAndOversizedEntriesRespectBudgets(t *testing.T) {
	options := schemaCacheOptions()
	options.PerTenantEntries = 2
	options.Entries = 3
	cache, err := newSchemaCache(options)
	if err != nil {
		t.Fatal(err)
	}
	a, b := subject, subject
	b.TenantID = "tenant-b"
	original, err := cache.compiled(t.Context(), a, definition)
	if err != nil {
		t.Fatal(err)
	}
	d2 := definition
	d2.Version = "2"
	if _, err = cache.compiled(t.Context(), a, d2); err != nil {
		t.Fatal(err)
	}
	if _, err = cache.compiled(t.Context(), b, definition); err != nil {
		t.Fatal(err)
	}
	// Touch the original so version 2 is the least-recent entry in this tenant.
	if _, err = cache.compiled(t.Context(), a, definition); err != nil {
		t.Fatal(err)
	}
	d3 := definition
	d3.Version = "3"
	if _, err = cache.compiled(t.Context(), a, d3); err != nil {
		t.Fatal(err)
	}
	if len(cache.entries) != 3 || cache.tenants[a.TenantID] != 2 {
		t.Fatal("tenant quota exceeded")
	}
	if value, err := cache.compiled(t.Context(), a, definition); err != nil || value != original {
		t.Fatal("wrong tenant entry evicted", err)
	}
	third := b
	third.TenantID = "tenant-c"
	if _, err = cache.compiled(t.Context(), third, definition); err != nil || len(cache.entries) != 3 || len(cache.tenants) != 2 {
		t.Fatal("global LRU budget exceeded", err)
	}
	cache.close()
	options = schemaCacheOptions()
	options.Bytes = 1024
	cache, err = newSchemaCache(options)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		d := definition
		d.Version = fmt.Sprint(i)
		d.Schema = json.RawMessage(`{"type":"object","description":"` + strings.Repeat("x", 600) + `"}`)
		if _, err = cache.compiled(t.Context(), subject, d); err != nil {
			t.Fatal(err)
		}
		if cache.bytes > options.Bytes || len(cache.entries) != 1 {
			t.Fatal("schema-byte budget exceeded", cache.bytes)
		}
	}
	large := definition
	large.Schema = json.RawMessage(`{"type":"object","description":"` + strings.Repeat("x", 1500) + `"}`)
	for range 2 {
		if _, err = cache.compiled(t.Context(), subject, large); err != nil || len(cache.entries) != 1 {
			t.Fatal("oversized but valid schema corrupted cache", err)
		}
	}
	cache.close()
}

func TestSchemaCacheRejectsInvalidSchemasAndCanceledWaiters(t *testing.T) {
	cache, err := newSchemaCache(schemaCacheOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []json.RawMessage{nil, json.RawMessage(strings.Repeat("x", MaxSchemaBytes+1)), json.RawMessage(`{"type":"object","properties":{"n":{"type":"invalid"}}}`), json.RawMessage(`{"type":"object","type":"object"}`)} {
		d := definition
		d.Schema = raw
		if _, err = cache.compiled(t.Context(), subject, d); err == nil || len(cache.entries) != 0 {
			t.Fatal("invalid schema cached", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = cache.compiled(ctx, subject, definition); Code(err) != codeTimeout {
		t.Fatal(err)
	}
	cache.gate <- struct{}{}
	ctx, cancel = context.WithCancel(t.Context())
	waiter := &schemaWaitContext{Context: ctx, waiting: make(chan struct{})}
	done := make(chan error, 1)
	go func() { _, err := cache.compiled(waiter, subject, definition); done <- err }()
	<-waiter.waiting
	cancel()
	if err = <-done; Code(err) != codeTimeout {
		t.Fatal("waiter ignored cancellation", err)
	}
	<-cache.gate
	core := fixture(t, nil, func(o *Options) { o.SchemaCache = schemaCacheOptions() })
	defer core.Close()
	bad := definition
	bad.Schema = json.RawMessage(`{`)
	if err = core.validateArguments(t.Context(), subject, bad, call.Arguments); Code(err) != "invalid_schema" {
		t.Fatal(err)
	}
	if err = core.validateArguments(ctx, subject, definition, call.Arguments); Code(err) != codeTimeout {
		t.Fatal(err)
	}
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	core.schemas.now = func() time.Time { cancel(); return time.Now() }
	if err = core.validateArguments(ctx, subject, definition, call.Arguments); Code(err) != codeTimeout {
		t.Fatal("cancellation after compilation ignored", err)
	}
	core.schemas.close()
	if err = core.validateArguments(t.Context(), subject, definition, call.Arguments); Code(err) != codeUnavailable {
		t.Fatal(err)
	}
}

func TestReusedSchemaKeepsStrictArgumentsAndIsRaceSafe(t *testing.T) {
	c := fixture(t, nil, func(o *Options) { o.SchemaCache = schemaCacheOptions() })
	defer c.Close()
	for _, raw := range []string{`{"message":"ok"}`, `{}`, `{"message":7}`, `{"message":"a","message":"b"}`, `{"message":"ok","other":1}`, `{"message":"ok"} {}`} {
		want := validateCallArguments(definition, json.RawMessage(raw))
		got := c.validateArguments(t.Context(), subject, definition, json.RawMessage(raw))
		if Code(want) != Code(got) {
			t.Fatal("cached validation changed semantics", raw, want, got)
		}
	}
	var group sync.WaitGroup
	for range 16 {
		group.Go(func() {
			for range 50 {
				if err := c.validateArguments(t.Context(), subject, definition, call.Arguments); err != nil {
					t.Error(err)
				}
			}
		})
	}
	group.Wait()
	if len(c.schemas.entries) != 1 {
		t.Fatal("same-key compilation storm stored duplicate schemas")
	}
}

func TestParsedTreeMatchesByteLoaderForNumbersAndStructures(t *testing.T) {
	schema := json.RawMessage(`{"type":"object","properties":{"n":{"type":"number","minimum":0},"items":{"type":"array","items":{"type":"string"}}},"additionalProperties":false}`)
	loader := gojsonschema.NewSchemaLoader()
	loader.AutoDetect = false
	loader.Draft = gojsonschema.Draft7
	baseline, err := loader.Compile(gojsonschema.NewBytesLoader(schema))
	if err != nil {
		t.Fatal(err)
	}
	optimized, err := compileSchema(schema)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{}`, `{"n":9223372036854775808}`, `{"n":1234567890123456789012345678901234567890}`, `{"n":1e1024}`, `{"n":1e-1024}`, `{"n":-0.0}`, `{"n":-1}`, `{"n":null}`, `{"items":[]}`, `{"items":["a","b"]}`, `{"items":[1]}`, `{"extra":true}`} {
		parsed, err := decodeDocument([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		before, e1 := baseline.Validate(gojsonschema.NewBytesLoader([]byte(raw)))
		after, e2 := optimized.Validate(gojsonschema.NewRawLoader(parsed))
		if e1 != nil || e2 != nil || before.Valid() != after.Valid() {
			t.Fatal("tree loader changed validation", raw, e1, e2)
		}
	}
}

func TestDiscoveryPrimesOnlyCurrentAuthorizedSchema(t *testing.T) {
	current := definition
	registry := &fakeRegistry{definition: func(string) (Definition, error) {
		d := current
		d.Schema = append(json.RawMessage(nil), current.Schema...)
		return d, nil
	}}
	c := fixture(t, registry, func(o *Options) { o.SchemaCache = schemaCacheOptions() })
	defer c.Close()
	results, err := c.Search(t.Context(), subject, "echo", 1)
	if err != nil || len(results) != 1 || len(c.schemas.entries) != 1 {
		t.Fatal("discovery did not compile selected schema", err)
	}
	before, err := c.schemas.compiled(t.Context(), subject, definition)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Execute(t.Context(), subject, call); err != nil {
		t.Fatal(err)
	}
	after, err := c.schemas.compiled(t.Context(), subject, definition)
	if err != nil || after != before {
		t.Fatal("discovery and execute did not reuse compilation", err)
	}
	current.Schema = json.RawMessage(`{"type":"object","$ref":"https://schema.example.test/blocked"}`)
	if _, err = c.Search(t.Context(), subject, "echo", 1); Code(err) != "invalid_schema" {
		t.Fatal("discovery reused schema after content changed", err)
	}
	if _, err = c.Execute(t.Context(), subject, call); Code(err) != "invalid_schema" {
		t.Fatal("execution reused schema after content changed", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = c.Search(ctx, subject, "echo", 1); Code(err) != codeTimeout {
		t.Fatal("canceled discovery returned schema", err)
	}
}
