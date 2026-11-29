package main

import (
	"cmp"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"time"
)

func configuredSchemaCache(config *orchestrator.SchemaCacheConfig) (*orchestrator.SchemaCacheOptions, error) {
	if config == nil || !config.Enabled {
		return nil, nil
	}
	if config.TTLSeconds < 0 || config.TTLSeconds > 300 {
		return nil, fmt.Errorf("schema cache lifetime exceeds supported envelope")
	}
	entries := cmp.Or(config.Entries, 64)
	return &orchestrator.SchemaCacheOptions{Entries: entries, Bytes: cmp.Or(config.SchemaBytes, 512<<10), PerTenantEntries: cmp.Or(config.PerTenantEntries, min(16, entries)), TTL: time.Duration(cmp.Or(config.TTLSeconds, 60)) * time.Second}, nil
}
