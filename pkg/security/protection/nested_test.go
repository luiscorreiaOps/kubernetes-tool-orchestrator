package protection

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// feedChunks feeds doc in pieces of size n, as a network stream would.
func feedChunks(m *StructuralMasker, doc string, n int) string {
	var out []byte
	for i := 0; i < len(doc); i += n {
		end := min(i+n, len(doc))
		out = append(out, m.Feed([]byte(doc[i:end]), end == len(doc))...)
	}
	return string(out)
}

func mcpText(inner string) string {
	encoded, _ := json.Marshal(inner)
	return `{"content":[{"type":"text","text":` + string(encoded) + `}]}`
}

// A JSON document carried as text is masked by key name on the structural
// path, however the stream is split, and the result is still valid JSON.
func TestStructuralMaskerMasksJSONInsideStrings(t *testing.T) {
	doc := mcpText(` {"full_name":"Maria Silva","token":"tkn-0123456789abcdef","address":"Rua X 10","note":"ok \"quoted\" é","items":[{"email":"a@b.test"}]}`)
	var first string
	for _, n := range []int{1, 2, 3, 7, len(doc)} {
		out := feedChunks(&StructuralMasker{}, doc, n)
		if first == "" {
			first = out
		} else if out != first {
			t.Fatalf("split %d differs:\n%s\n%s", n, out, first)
		}
	}
	for _, leak := range []string{"Maria Silva", "tkn-0123456789abcdef", "Rua X 10", "a@b.test"} {
		if strings.Contains(first, leak) {
			t.Fatalf("leaked %q: %s", leak, first)
		}
	}
	var envelope struct {
		Content []struct{ Text string } `json:"content"`
	}
	if e := json.Unmarshal([]byte(first), &envelope); e != nil {
		t.Fatal(e, first)
	}
	var inner map[string]any
	if e := json.Unmarshal([]byte(envelope.Content[0].Text), &inner); e != nil {
		t.Fatal(e, envelope.Content[0].Text)
	}
	if inner["note"] != `ok "quoted" é` || inner["token"] != Redacted || inner["full_name"] != Redacted {
		t.Fatal(inner)
	}
}

// Ordinary strings, including every escape form, pass through byte for byte.
func TestStructuralMaskerKeepsOrdinaryStrings(t *testing.T) {
	docs := []string{
		`{"text":"plain status ok","n":1}`,
		`{"text":"line\nbreak \"q\" \\ \/ \u00e9 \ud83d\ude00 \b\f\t\r"}`,
		`["  leading spaces then text", "", "{not json because no brace first? yes it is"]`,
		`{"text":"` + strings.Repeat(" ", maxPendingBytes+10) + `{\"token\":\"x\"}"}`,
		`"top level string"`,
	}
	for _, doc := range docs[:2] {
		if out := feedChunks(&StructuralMasker{}, doc, 1); out != doc {
			t.Fatalf("changed:\n%s\n%s", doc, out)
		}
	}
	if out := feedChunks(&StructuralMasker{}, docs[2], 1); !json.Valid([]byte(out)) {
		t.Fatal("invalid output:", out)
	}
	if out := feedChunks(&StructuralMasker{}, docs[3], 1); out != docs[3] {
		t.Fatal("whitespace beyond the pending bound must pass as plain text:", out)
	}
	if out := feedChunks(&StructuralMasker{}, docs[4], 5); out != docs[4] {
		t.Fatal(out)
	}
}

func TestStructuralMaskerNestedEscapes(t *testing.T) {
	cases := map[string]string{
		// \u0022 is a quote: the inner key is "token".
		`{"t":"{\u0022token\u0022:\u0022abc\u0022}"}`: `{"t":"{\"token\":\"[REDACTED]\"}"}`,
		// Surrogate pair, lone high surrogate, invalid hex, control escape.
		`{"t":"[\"\ud83d\ude00\", \"\ud83dx\", \"\u0001\b\f\"]"}`: `{"t":"[\"😀\", \"�x\", \"\u0001\u0008\u000c\"]"}`,
		`{"t":"[\"\uZZZZ\"]"}`: `{"t":"[\"�\"]"}`,
		// Upper-case hex and a carriage return inside the document.
		`{"t":"{\"n\":\"\u00C9\r\"}"}`: `{"t":"{\"n\":\"É\r\"}"}`,
		// Leading escaped whitespace before the document.
		`{"t":"\n\t{\"email\":\"a@b.test\"}"}`: `{"t":"\n\t{\"email\":\"[REDACTED]\"}"}`,
	}
	for in, want := range cases {
		if out := feedChunks(&StructuralMasker{}, in, 1); out != want {
			t.Fatalf("\nin   %s\nout  %s\nwant %s", in, out, want)
		}
	}
}

func TestStructuralMaskerNestedRevealAndDepth(t *testing.T) {
	doc := mcpText(`{"email":"a@b.test","token":"tkn"}`)
	out := feedChunks(&StructuralMasker{Reveal: RevealEmail}, doc, 4)
	if !strings.Contains(out, "a@b.test") || strings.Contains(out, "tkn") {
		t.Fatal(out)
	}
	// A string nested deeper than maxDepth is left to the text patterns.
	// (Each nesting level doubles the escapes, so start the masker at depth.)
	deep := mcpText(`{"full_name":"Maria"}`)
	if out := feedChunks(&StructuralMasker{depth: maxDepth}, deep, 1); out != deep {
		t.Fatal("nested beyond maxDepth must pass unchanged:", out)
	}
	if out := feedChunks(&StructuralMasker{depth: maxDepth - 1}, deep, 1); strings.Contains(out, "Maria") {
		t.Fatal("nested at maxDepth must be masked:", out)
	}
	// An unterminated nested string at the end of input is flushed safely.
	if out := (&StructuralMasker{}).Feed([]byte(`{"t":"{\"a\":1`), true); !strings.HasPrefix(string(out), `{"t":"{\"a\":1`) {
		t.Fatal(string(out))
	}
	if out := (&StructuralMasker{}).Feed([]byte(`{"t":"  `), true); string(out) != `{"t":"  ` {
		t.Fatal(string(out))
	}
}

// The inline path and the structural path agree on a document carried as text.
func TestNestedTextInlineAndStructuralAgree(t *testing.T) {
	doc := mcpText(`{"full_name":"Maria","phone":"+1 (415) 555-2671","ok":"visible","n":[1,2]}`)
	inline, e := JSON(json.RawMessage(doc), nil)
	if e != nil {
		t.Fatal(e)
	}
	structural := Mask(feedChunks(&StructuralMasker{}, doc, 3), nil)
	var a, b any
	_ = json.Unmarshal(inline, &a)
	_ = json.Unmarshal([]byte(structural), &b)
	decodeText := func(v any) any {
		text := v.(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
		var inner any
		if e := json.Unmarshal([]byte(text), &inner); e != nil {
			t.Fatal(e, text)
		}
		return inner
	}
	if !reflect.DeepEqual(decodeText(a), decodeText(b)) {
		t.Fatalf("inline %s\nstructural %s", inline, structural)
	}
}
