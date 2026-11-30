package protection

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestStructuralMaskerRetainsStateAcrossEveryBoundary(t *testing.T) {
	cases := map[string]string{
		`{"\u0074oken":"private","ok":12}`:                                                         `{"\u0074oken":"[REDACTED]","ok":12}`,
		`{"bank_account":12345678,"token":null,"ok":false}`:                                        `{"bank_account":"[REDACTED]","token":"[REDACTED]","ok":false}`,
		`{"ToKeN":{"nested":["private",{"key":"hidden"}]},"public":[1,{"ok":"escaped\"quote\\"}]}`: `{"ToKeN":"[REDACTED]","public":[1,{"ok":"escaped\"quote\\"}]}`,
		"{\n\"private-key\": \t[1,2],\r\"safe\": true}":                                            "{\n\"private-key\": \t\"[REDACTED]\",\r\"safe\": true}",
	}
	for raw, want := range cases {
		for split := 0; split <= len(raw); split++ {
			var m StructuralMasker
			got := append(m.Feed([]byte(raw[:split]), false), m.Feed([]byte(raw[split:]), true)...)
			if string(got) != want || !json.Valid(got) {
				t.Fatalf("split %d: %s", split, got)
			}
		}
		var m StructuralMasker
		var out strings.Builder
		for _, b := range []byte(raw) {
			out.Write(m.Feed([]byte{b}, false))
		}
		out.Write(m.Feed(nil, true))
		if out.String() != want {
			t.Fatal(out.String())
		}
	}
}

func TestStructuralMaskerBoundsKeysAndDiscardsLongValues(t *testing.T) {
	raw := `{"password":"` + strings.Repeat("A", 200000) + `","` + strings.Repeat("x", 300) + `":"safe"}`
	var m StructuralMasker
	var out strings.Builder
	for len(raw) > 0 {
		n := min(37, len(raw))
		out.Write(m.Feed([]byte(raw[:n]), false))
		raw = raw[n:]
		if len(m.token) > 256 {
			t.Fatal("key buffer grew")
		}
	}
	out.Write(m.Feed(nil, true))
	if out.String() != `{"password":"[REDACTED]","[REDACTED]":"safe"}` {
		t.Fatal(out.String())
	}
	// An incomplete/malformed key is never published as a sensitive key prefix.
	m = StructuralMasker{}
	if got := string(m.Feed([]byte(`{"bad\z":"ok"}`), true)); got != `{"[REDACTED]":"ok"}` {
		t.Fatal(got)
	}
	for _, raw := range []string{`:`, `,`, `}`, `]`, `plain text`, `"root"`} {
		m = StructuralMasker{}
		if got := string(m.Feed([]byte(raw), true)); got != raw {
			t.Fatal(got)
		}
	}
}

func FuzzStructuralMasker(f *testing.F) {
	for _, seed := range []string{`{"token":[1,{"secret":"private"}],"ok":true}`, `{"\u0074oken":1234,"text":"escaped\"quote"}`, `[null,false,{"bank_account":42}]`, `{"password":"` + strings.Repeat("x", 80000) + `"}`, `{"x":`, `{"content":[{"type":"text","text":"{\"token\":\"t\",\"a\":[\"{\\\"email\\\":1}\"]}"}]}`, `["  [{\"Phone\":\"1\"}]"]`} {
		f.Add([]byte(seed), uint16(17))
	}
	f.Fuzz(func(t *testing.T, raw []byte, width uint16) {
		if len(raw) > 128<<10 || !json.Valid(raw) {
			t.Skip()
		}
		var whole, stream StructuralMasker
		want := whole.Feed(raw, true)
		var got []byte
		step := int(width%1024) + 1
		for rest := raw; len(rest) > 0; {
			n := min(step, len(rest))
			got = append(got, stream.Feed(rest[:n], false)...)
			rest = rest[n:]
		}
		got = append(got, stream.Feed(nil, true)...)
		if string(got) != string(want) || !json.Valid(got) {
			t.Fatal("chunking changed redaction or corrupted JSON")
		}
		decoder := json.NewDecoder(strings.NewReader(string(got)))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			t.Fatal(err)
		}
		var check func(any)
		check = func(value any) {
			switch node := value.(type) {
			case map[string]any:
				for key, item := range node {
					if hiddenKey(key, 0) && item != Redacted {
						t.Fatal("sensitive field survived")
					}
					check(item)
				}
			case []any:
				for _, item := range node {
					check(item)
				}
			case string:
				// A JSON document carried as text is masked like a nested value.
				if trimmed := strings.TrimLeft(node, " \t\r\n"); strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
					nested := json.NewDecoder(strings.NewReader(node))
					nested.UseNumber()
					var inner any
					if nested.Decode(&inner) == nil {
						check(inner)
					}
				}
			}
		}
		check(value)
	})
}
