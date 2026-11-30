package protection

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestMaskSensitiveValues(t *testing.T) {
	values := []string{
		"AKIAABCDEFGHIJKLMNOP", "password=hidden", "Bearer hidden",
		"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0.c2lnbmF0dXJl",
		"-----BEGIN PRIVATE KEY-----\nprivate\n-----END PRIVATE KEY-----",
		"person@example.test", "123.456.789-01", "12.345.678/0001-90",
		"123-45-6789", "4111 1111 1111 1111", "+1 (415) 555-2671",
	}
	for _, value := range values {
		t.Run(value[:min(len(value), 12)], func(t *testing.T) {
			if output := Mask(value, nil); output == value || !strings.Contains(output, Redacted) {
				t.Fatal("sensitive value was not masked")
			}
		})
	}
	if Mask("opaque-value", []string{"", "opaque-value"}) != Redacted {
		t.Fatal("literal secret masking failed")
	}
	if Mask("ordinary output", nil) != "ordinary output" {
		t.Fatal("ordinary text changed")
	}
}

func TestJSONRedactsNestedFieldsAndPreservesTypes(t *testing.T) {
	raw := json.RawMessage(`{"Full-Name":"Someone","items":[{"email":"x"},"person@example.test",7,true,null],"ok":"visible"}`)
	output, e := JSON(raw, nil)
	if e != nil || strings.Contains(string(output), "Someone") || strings.Contains(string(output), "example.test") {
		t.Fatal(string(output), e)
	}
	var decoded map[string]any
	if json.Unmarshal(output, &decoded) != nil || decoded["ok"] != "visible" {
		t.Fatal("invalid redacted output")
	}
	if _, e := JSON(json.RawMessage(`{`), nil); e == nil {
		t.Fatal("accepted malformed JSON")
	}
}

func FuzzMask(f *testing.F) {
	f.Add("token=example secret", "secret")
	f.Fuzz(func(t *testing.T, input, literal string) {
		if len(input) > 65536 || len(literal) > 8192 {
			t.Skip()
		}
		output := Mask(input, []string{literal})
		if literal != "" && !strings.Contains(Redacted, literal) && strings.Contains(output, literal) {
			t.Fatal("literal secret survived redaction")
		}
	})
}
