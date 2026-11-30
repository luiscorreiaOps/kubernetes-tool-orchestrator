package sandbox

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRedactionAndBounds(t *testing.T) {
	values := []string{"AKIAABCDEFGHIJKLMNOP", "ASIAABCDEFGHIJKLMNOP", "password=hunter2", "token: abcdef", "Bearer xyz", "eyJhbGci.eyJzdWI.signature", "-----BEGIN RSA PRIVATE KEY-----\nprivate\n-----END RSA PRIVATE KEY-----", "literal-sensitive"}
	for _, value := range values {
		if got := Mask(value, []string{"", "literal-sensitive"}); strings.Contains(got, value) {
			t.Fatal("unmasked", value)
		}
	}
}
func TestOutputEncodingBounds(t *testing.T) {
	for _, value := range []string{"normal", strings.Repeat("世", 4096), strings.Repeat("\x00", 4096), strings.Repeat("x", 4096)} {
		for _, limit := range []int{-1, 1024, 2048} {
			b := Encode(value, value, 17, limit, nil)
			if len(b) > 3500 {
				t.Fatal(len(b))
			}
			var out Result
			if json.Unmarshal(b, &out) != nil || out.ExitCode != 17 {
				t.Fatal(string(b))
			}
		}
	}
	b := Encode("pass=normal", "", 0, 1024, nil)
	var result Result
	_ = json.Unmarshal(b, &result)
	if result.Truncated {
		t.Fatal("unexpected truncation")
	}
	if value, truncated := truncate("世界", 4); !truncated || value != "世" {
		t.Fatal(value, truncated)
	}
}

func TestOversizedTextIsWithheldAndMarkedTruncated(t *testing.T) {
	encoded := Encode(strings.Repeat("x", 65537), "", 0, 1024, nil)
	var result Result
	if json.Unmarshal(encoded, &result) != nil || !result.Truncated || result.Stdout != "[REDACTED]" {
		t.Fatal("oversized output was not withheld")
	}
	encoded = Encode(`{"cpf":12345678909,"value":9223372036854775807}`, "", 0, 1024, nil)
	if json.Unmarshal(encoded, &result) != nil || !json.Valid([]byte(result.Stdout)) {
		t.Fatal("structured stdout corrupted")
	}
	if !strings.Contains(result.Stdout, "9223372036854775807") {
		t.Fatal("stdout number changed")
	}
}
