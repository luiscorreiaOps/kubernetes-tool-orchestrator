package main

import (
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestSchemaCompilationCacheConfigurationIsOptionalBoundedAndIndependent(t *testing.T) {
	for _, config := range []*orchestrator.SchemaCacheConfig{nil, {Enabled: false}} {
		if cache, err := configuredSchemaCache(config); err != nil || cache != nil {
			t.Fatal(cache, err)
		}
	}
	for _, ttl := range []int{-1, 301} {
		config := configFixture(t)
		config.SchemaCache = &orchestrator.SchemaCacheConfig{Enabled: true, TTLSeconds: ttl}
		if _, err := build(config); err == nil {
			t.Fatal("unbounded schema cache TTL accepted")
		}
	}
	config := configFixture(t)
	config.SchemaCache = &orchestrator.SchemaCacheConfig{Enabled: true, Entries: 1}
	options, err := configuredSchemaCache(config.SchemaCache)
	if err != nil || options.TTL != time.Minute || options.Entries != 1 || options.PerTenantEntries != 1 || options.Bytes != 512<<10 {
		t.Fatal(options, err)
	}
	handler, err := build(config)
	if err != nil {
		t.Fatal(err)
	}
	handler.(*orchestrator.Server).Core.Close()
	config.SchemaCache.Entries = 129
	if _, err = build(config); err == nil {
		t.Fatal("unbounded schema entries accepted")
	}
}
