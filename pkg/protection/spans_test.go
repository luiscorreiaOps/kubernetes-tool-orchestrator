package protection

import (
	"strings"
	"testing"
)

// applySpans rebuilds value with every span replaced, as a windowed caller does.
func applySpans(value string, spans []Span) string {
	var out strings.Builder
	cursor := 0
	for _, span := range spans {
		out.WriteString(value[cursor:span.Start])
		out.WriteString(span.Replacement)
		cursor = span.End
	}
	out.WriteString(value[cursor:])
	return out.String()
}

func TestSpansMatchMask(t *testing.T) {
	values := []string{
		"plain text without anything sensitive",
		"contact person@example.test or other@example.test today",
		"key AKIAABCDEFGHIJKLMNOP and Bearer abc.def",
		`{"password":"hunter2","note":"ok"}`,
		`{"email":"person@example.test","note":"ok"}`,
		"literal-credential appears twice: literal-credential",
	}
	for _, value := range values {
		got := applySpans(value, Spans(value, []string{"literal-credential", ""}))
		if want := Mask(value, []string{"literal-credential"}); got != want {
			t.Fatalf("spans and mask differ for %q:\n%s\n%s", value, got, want)
		}
	}
	if spans := Spans("nothing here", nil); len(spans) != 0 {
		t.Fatal(spans)
	}
}

func TestSpansAreOrderedAndMergeOverlaps(t *testing.T) {
	// The literal and the e-mail pattern overlap; the quoted key also covers the value.
	value := `{"email":"person@example.test"} then person@example.test`
	spans := Spans(value, []string{"example"})
	for i := 1; i < len(spans); i++ {
		if spans[i].Start < spans[i-1].End {
			t.Fatal("overlapping spans", spans)
		}
	}
	masked := applySpans(value, spans)
	if strings.Contains(masked, "person") || strings.Contains(masked, "example") {
		t.Fatal(masked)
	}
	merged := mergeSpans([]Span{{10, 20, Redacted}, {0, 5, `"` + Redacted + `"`}, {3, 8, Redacted}, {15, 18, Redacted}})
	if len(merged) != 2 || merged[0] != (Span{0, 8, Redacted}) || merged[1] != (Span{10, 20, Redacted}) {
		t.Fatal(merged)
	}
	// A pattern match inside a quoted JSON value keeps the value quoted.
	if merged = mergeSpans([]Span{{2, 6, Redacted}, {0, 10, `"` + Redacted + `"`}}); len(merged) != 1 || merged[0] != (Span{0, 10, `"` + Redacted + `"`}) {
		t.Fatal("quoted replacement lost for a contained span", merged)
	}
}

func TestBearerMaskKeepsJSONQuotes(t *testing.T) {
	masked := Mask(`{"note":"Bearer abc.def"}`, nil)
	if masked != `{"note":"[REDACTED]"}` {
		t.Fatal(masked)
	}
}
