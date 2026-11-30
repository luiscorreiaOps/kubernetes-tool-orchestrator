package protection

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestStructuredMCPTextMasksSensitiveFieldsWithoutChangingNumbers(t *testing.T) {
	raw := json.RawMessage(`{"count":9223372036854775807,"content":[{"text":"{\"token\":\"nested-secret\",\"value\":9223372036854775807,\"full_name\":\"Private Person\"}"}]}`)
	output, e := JSON(raw, nil)
	if e != nil {
		t.Fatal(e)
	}
	for _, private := range []string{"nested-secret", "Private Person"} {
		if strings.Contains(string(output), private) {
			t.Fatal("nested sensitive field leaked")
		}
	}
	if strings.Count(string(output), "9223372036854775807") != 2 {
		t.Fatal("integer precision changed", string(output))
	}
	value, e := decode(output)
	if e != nil {
		t.Fatal(e)
	}
	text := value.(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if !json.Valid([]byte(text)) {
		t.Fatal("structured text was corrupted")
	}
}

func TestSensitiveKeysAndJSONFragmentsAreMasked(t *testing.T) {
	output, e := JSON(json.RawMessage(`{"credential-value":"safe","person@example.test":"value"}`), []string{"credential-value"})
	if e != nil {
		t.Fatal(e)
	}
	if strings.Contains(string(output), "credential-value") || strings.Contains(string(output), "example.test") {
		t.Fatal("sensitive object key leaked")
	}
	if value := Mask(`Output: {"token":"fragment-secret"}`, nil); strings.Contains(value, "fragment-secret") {
		t.Fatal("quoted secret leaked")
	}
	if value := Text(`{unfinished`, nil); value != `{unfinished` {
		t.Fatal(value)
	}
}

func TestProtectionBoundsAndStrictJSON(t *testing.T) {
	if _, e := JSON(json.RawMessage(`{} {}`), nil); e == nil {
		t.Fatal("trailing JSON accepted")
	}
	if _, e := JSON(json.RawMessage(strings.Repeat(" ", MaxDocumentBytes+1)), nil); e == nil {
		t.Fatal("oversized document accepted")
	}
	if value := Text(strings.Repeat("x", MaxDocumentBytes+1), nil); value != Redacted {
		t.Fatal("oversized text exposed")
	}
	deep := json.RawMessage(strings.Repeat("[", 40) + "0" + strings.Repeat("]", 40))
	if _, e := JSON(deep, nil); e == nil {
		t.Fatal("deep structure reached the redaction allocator")
	}
}

func TestNestedJSONStringsShareTheRedactionDepthLimit(t *testing.T) {
	inner := strings.Repeat("[", 20) + `{"public":"value"}` + strings.Repeat("]", 20)
	encoded, e := json.Marshal(inner)
	if e != nil {
		t.Fatal(e)
	}
	raw := json.RawMessage(strings.Repeat("[", 20) + string(encoded) + strings.Repeat("]", 20))
	output, e := JSON(raw, nil)
	if e != nil || !strings.Contains(string(output), Redacted) {
		t.Fatal("nested strings reset depth budget", e)
	}
}
