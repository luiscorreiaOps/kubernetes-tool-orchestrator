package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func schemaBenchmarkInput(width int) (Definition, json.RawMessage) {
	d := definition
	properties := map[string]any{}
	arguments := map[string]any{}
	required := []string{}
	for i := range width {
		name := fmt.Sprintf("field_%02d", i)
		properties[name] = map[string]any{"type": "string", "minLength": 1, "maxLength": 128}
		arguments[name] = strings.Repeat("x", 32)
		required = append(required, name)
	}
	d.Schema, _ = json.Marshal(map[string]any{"type": "object", "properties": properties, "required": required, "additionalProperties": false})
	raw, _ := json.Marshal(arguments)
	return d, raw
}

func BenchmarkSchemaValidation(b *testing.B) {
	for _, width := range []int{1, 32} {
		b.Run(fmt.Sprintf("fields_%d", width), func(b *testing.B) {
			d, args := schemaBenchmarkInput(width)
			b.ReportAllocs()
			for b.Loop() {
				if err := validateCallArguments(d, args); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSchemaCore(b *testing.B)       { benchmarkSchemaCore(b, false) }
func BenchmarkSchemaCoreCached(b *testing.B) { benchmarkSchemaCore(b, true) }
func benchmarkSchemaCore(b *testing.B, cached bool) {
	for _, width := range []int{1, 32} {
		b.Run(fmt.Sprintf("fields_%d", width), func(b *testing.B) {
			d, args := schemaBenchmarkInput(width)
			registry := &fakeRegistry{definition: func(string) (Definition, error) { return d, nil }}
			options := Options{Registry: registry, Executor: executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
				return json.RawMessage(`{}`), nil
			})}
			if cached {
				options.SchemaCache = &SchemaCacheOptions{Entries: 16, Bytes: 64 << 10, PerTenantEntries: 8, TTL: time.Minute}
			}
			core, err := New(options)
			if err != nil {
				b.Fatal(err)
			}
			defer core.Close()
			call := Call{ToolID: d.ID, Version: d.Version, Arguments: args}
			if _, err = core.Execute(b.Context(), subject, call); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err = core.Execute(b.Context(), subject, call); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
