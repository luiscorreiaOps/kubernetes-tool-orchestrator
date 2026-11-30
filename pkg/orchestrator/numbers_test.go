package orchestrator

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestNumericRepresentationHasFiniteBounds(t *testing.T) {
	for _, text := range []string{strings.Repeat("1", 129), "1e99999999999", "1e1025", "1e-1025"} {
		count := 0
		if boundedJSON(json.Number(text), 0, &count, false) {
			t.Fatal("unbounded number accepted")
		}
	}
	for _, text := range []string{"9223372036854775807", "1e1024", "1e-1024"} {
		count := 0
		if !boundedJSON(json.Number(text), 0, &count, false) {
			t.Fatal("supported number rejected", text)
		}
	}
	if _, e := decodeDocument([]byte(`{} {}`)); e == nil {
		t.Fatal("trailing document accepted")
	}
}

func TestLargeNumericExponentsAreRejectedBeforeSchemaEvaluation(t *testing.T) {
	d := definition
	d.Schema = json.RawMessage(`{"type":"object","properties":{"value":{"type":"number"}}}`)
	if e := validateCallArguments(d, json.RawMessage(`{"value":1e-1000000000}`)); Code(e) != "invalid_arguments" {
		t.Fatal(e)
	}
	if e := ValidateSchema(json.RawMessage(`{"type":"object","properties":{"value":{"minimum":1e-1000000000}}}`)); e == nil {
		t.Fatal("unbounded schema number accepted")
	}
	if _, e := protectResult(json.RawMessage(`{"value":1e-1000000000}`), nil, 0); Code(e) != "execution_failed" {
		t.Fatal(e)
	}
}

func TestResultNumbersDoNotLosePrecision(t *testing.T) {
	output, e := protectResult(json.RawMessage(`{"value":9223372036854775807}`), nil, 0)
	if e != nil || string(output) != `{"value":9223372036854775807}` {
		t.Fatal(string(output), e)
	}
}
