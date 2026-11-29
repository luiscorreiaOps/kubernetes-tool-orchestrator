package orchestrator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestSchemaCacheMetricsDescribeBoundedWorkWithoutIdentifiers(t *testing.T) {
	c := fixture(t, nil, func(o *Options) { o.SchemaCache = schemaCacheOptions() })
	defer c.Close()
	cache := c.schemas
	now := time.Now()
	cache.now = func() time.Time { return now }
	for range 2 {
		if _, err := cache.compiled(t.Context(), subject, definition); err != nil {
			t.Fatal(err)
		}
	}
	bad := definition
	bad.Schema = json.RawMessage(`{"type":"invalid"}`)
	if _, err := cache.compiled(t.Context(), subject, bad); err == nil {
		t.Fatal("invalid schema accepted")
	}
	now = now.Add(time.Minute)
	if _, err := cache.compiled(t.Context(), subject, definition); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		d := definition
		d.Version = fmt.Sprint(i + 2)
		if _, err := cache.compiled(t.Context(), subject, d); err != nil {
			t.Fatal(err)
		}
	}
	cache.options.Bytes = 1024
	large := definition
	large.Schema = json.RawMessage(`{"type":"object","description":"` + strings.Repeat("x", 1500) + `"}`)
	if _, err := cache.compiled(t.Context(), subject, large); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	c.Metrics(&output)
	for _, expected := range []string{
		"schema_cache_hits_total 1\n", "schema_cache_misses_total 7\n", "schema_cache_compilations_total 7\n", "schema_cache_compile_errors_total 1\n",
		"schema_cache_expirations_total 1\n", "schema_cache_evictions_total 2\n", "schema_cache_oversized_bypasses_total 1\n", "schema_cache_resident_entries 2\n",
		fmt.Sprintf("schema_cache_schema_bytes %d\n", 2*len(definition.Schema)),
	} {
		if !strings.Contains(output.String(), expected) {
			t.Fatalf("missing %q in %s", expected, output.String())
		}
	}
	for _, line := range strings.Split(output.String(), "\n") {
		if strings.Contains(line, "schema_cache_") && (strings.Contains(line, "{") || strings.Contains(line, subject.TenantID) || strings.Contains(line, "description")) {
			t.Fatal("metric leaks scoped data", line)
		}
	}
	if cache.stats.compileNS.Load() == 0 {
		t.Fatal("compilation time not recorded")
	}
	cache.close()
	output.Reset()
	c.Metrics(&output)
	if !strings.Contains(output.String(), "schema_cache_resident_entries 0\n") || !strings.Contains(output.String(), "schema_cache_schema_bytes 0\n") || cache.stats.misses.Load() != 7 {
		t.Fatal(output.String())
	}
}
