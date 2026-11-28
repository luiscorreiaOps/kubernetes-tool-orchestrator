package orchestrator

import (
	"strings"
	"testing"
)

func TestSchemaCompilationNeverReturnsSensitivePatterns(t *testing.T) {
	e := ValidateSchema([]byte(`{"type":"object","properties":{"value":{"type":"string","pattern":"[private-schema-marker"}}}`))
	if e == nil || strings.Contains(e.Error(), "private-schema-marker") {
		t.Fatal("schema diagnostics leaked", e)
	}
}

func TestUnsupportedSchemaDialectsAndModernKeywordsFailClosed(t *testing.T) {
	for _, schema := range []string{`{"type":"object","$schema":"https://json-schema.org/draft/2020-12/schema"}`, `{"type":"object","$schema":"http://169.254.169.254/metadata"}`, `{"type":"object","$recursiveRef":"file:///private"}`, `{"type":"object","unevaluatedProperties":false}`} {
		if e := ValidateSchema([]byte(schema)); e == nil {
			t.Fatal("unsupported validation semantics accepted")
		}
	}
	for _, schema := range []string{`{"type":"object","$schema":"http://json-schema.org/draft-07/schema#"}`, `{"type":"object","$comment":"Metadata only"}`} {
		if e := ValidateSchema([]byte(schema)); e != nil {
			t.Fatal(e)
		}
	}
}
