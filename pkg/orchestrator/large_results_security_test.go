package orchestrator

import (
	"encoding/json"
	"strings"
	"testing"
)

func sensitiveLargeDocuments() []string {
	filler := strings.Repeat("public ", 10000)
	return []string{
		`{"\u0074oken":"audit-private-secret","text":"` + filler + `"}`,
		`{"bank_account":12345678,"text":"` + filler + `"}`,
		`{"password":"` + strings.Repeat("A", 120000) + `","text":"` + filler + `"}`,
		`{"token":{"nested":"audit-private-secret"},"text":"` + filler + `"}`,
	}
}

func assertPrivateFieldsHidden(t *testing.T, raw string) {
	t.Helper()
	if strings.Contains(raw, "audit-private-secret") || strings.Contains(raw, "12345678") || strings.Contains(raw, strings.Repeat("A", 100)) {
		t.Fatal("sensitive result published")
	}
}

func TestLargeResultsProtectSensitiveFieldsInPreviewAndEveryPage(t *testing.T) {
	for _, document := range sensitiveLargeDocuments() {
		c := largeCore(t, output(document), nil)
		raw, err := c.Execute(t.Context(), subject, call)
		if err != nil {
			t.Fatal(err)
		}
		assertPrivateFieldsHidden(t, string(raw))
		ref := parseEnvelope(t, raw).LargeResult.ResultRef
		stored := readStored(t, c, ref)
		assertPrivateFieldsHidden(t, stored)
		var decoded map[string]any
		if json.Unmarshal([]byte(stored), &decoded) != nil {
			t.Fatal("redacted JSON corrupted")
		}
		for _, key := range []string{"token", "password", "bank_account"} {
			if value, ok := decoded[key]; ok && value != "[REDACTED]" {
				t.Fatal("sensitive field not hidden", key)
			}
		}
	}
}

func TestStreamingProtectsSensitiveFieldsBeforePublishing(t *testing.T) {
	for _, document := range sensitiveLargeDocuments() {
		f := newStreamFixture(t, nil)
		done, w := f.start(t.Context())
		go func() {
			for rest := document; len(rest) > 0; {
				n := min(7919, len(rest))
				if _, err := w.Write([]byte(rest[:n])); err != nil {
					return
				}
				rest = rest[n:]
			}
			_ = w.Close()
		}()
		result := <-done
		if result.err != nil {
			t.Fatal(result.err)
		}
		assertPrivateFieldsHidden(t, string(result.raw))
		ref := parseEnvelope(t, result.raw).LargeResult.ResultRef
		waitComplete(t, f.core, ref)
		assertPrivateFieldsHidden(t, readStored(t, f.core, ref))
	}
}
