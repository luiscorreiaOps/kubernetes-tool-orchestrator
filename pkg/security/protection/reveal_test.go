package protection

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestParseReveal(t *testing.T) {
	r, e := ParseReveal([]string{"email", "phone", "email"})
	if e != nil || r != RevealEmail|RevealPhone {
		t.Fatal(r, e)
	}
	for _, name := range []string{"token", "password", "Email", ""} {
		if _, e := ParseReveal([]string{name}); e == nil {
			t.Fatalf("category %q accepted", name)
		}
	}
	if r, e := ParseReveal(nil); e != nil || r != 0 {
		t.Fatal(r, e)
	}
}

const revealDocument = `{"email":"person@example.test","phone":"+1 (415) 555-2671","token":"tkn-secret","Full-Name":"Someone","note":"mail other@example.test, key AKIAABCDEFGHIJKLMNOP"}`

func TestJSONRevealKeepsOnlyRevealedCategories(t *testing.T) {
	output, e := JSONReveal(json.RawMessage(revealDocument), []string{"literal-cred"}, RevealEmail)
	if e != nil {
		t.Fatal(e)
	}
	var got map[string]any
	if e := json.Unmarshal(output, &got); e != nil {
		t.Fatal(e)
	}
	if got["email"] != "person@example.test" || !strings.Contains(got["note"].(string), "other@example.test") {
		t.Fatal("revealed email masked:", string(output))
	}
	for _, key := range []string{"phone", "token", "Full-Name"} {
		if got[key] != Redacted {
			t.Fatalf("%s not masked: %s", key, output)
		}
	}
	if strings.Contains(got["note"].(string), "AKIA") {
		t.Fatal("credential pattern revealed:", got["note"])
	}
	if masked, _ := JSON(json.RawMessage(revealDocument), nil); strings.Contains(string(masked), "example.test") {
		t.Fatal("JSON without reveal leaked email:", string(masked))
	}
}

func TestMaskRevealQuotedFields(t *testing.T) {
	text := `prefix {"email":"person@example.test","token":"abc","address":"Rua X"} suffix`
	got := mask(text, nil, RevealEmail|RevealAddress)
	if !strings.Contains(got, `"email":"person@example.test"`) || !strings.Contains(got, `"address":"Rua X"`) || strings.Contains(got, `"abc"`) {
		t.Fatal(got)
	}
	if got := Mask(text, nil); strings.Contains(got, "Rua X") || strings.Contains(got, "example.test") {
		t.Fatal(got)
	}
}

// The windowed path (Spans) and the whole-text path (mask) must agree under
// every reveal set.
func TestSpansRevealMatchesMask(t *testing.T) {
	text := `{"email":"person@example.test","phone":"+1 (415) 555-2671","password":"hunter2"} Bearer abc.def 4111 1111 1111 1111`
	for _, r := range []Reveal{0, RevealEmail, RevealPhone | RevealPayment, 0x7f} {
		var b strings.Builder
		cursor := 0
		for _, span := range SpansReveal(text, nil, r) {
			b.WriteString(text[cursor:span.Start])
			b.WriteString(span.Replacement)
			cursor = span.End
		}
		b.WriteString(text[cursor:])
		if want := mask(text, nil, r); b.String() != want {
			t.Fatalf("reveal %b:\nspans %s\nmask  %s", r, b.String(), want)
		}
		if strings.Contains(b.String(), "hunter2") || strings.Contains(b.String(), "abc.def") {
			t.Fatalf("credential revealed under %b: %s", r, b.String())
		}
	}
}

func TestStructuralMaskerReveal(t *testing.T) {
	m := StructuralMasker{Reveal: RevealEmail}
	out := string(m.Feed([]byte(`{"email":"person@example.test","secret":"s3cr3t","phone":"123"}`), true))
	if !strings.Contains(out, "person@example.test") || strings.Contains(out, "s3cr3t") || strings.Contains(out, `"123"`) {
		t.Fatal(out)
	}
}

func TestNumberValidators(t *testing.T) {
	for value, want := range map[string]bool{"4111111111111111": true, "5555555555554444": true, "4111 1111 1111 1111": true, "4111111111111112": false, "1732900000000": false, "9111111111111111": false} {
		if validCard(value) != want {
			t.Fatalf("validCard(%s) != %v", value, want)
		}
	}
	for value, want := range map[string]bool{"52998224725": true, "12345678901": false, "11111111111": false, "52998224715": false} {
		if formattedOr(validCPF)(value) != want {
			t.Fatalf("cpf %s != %v", value, want)
		}
	}
	for value, want := range map[string]bool{"11222333000181": true, "11222333000180": false, "11222333000191": false, "11.222.333/0001-80": true, "123.456.789-01": true} {
		if formattedOr(validCNPJ)(value) != want {
			t.Fatalf("cnpj %s != %v", value, want)
		}
	}
}

// Numbers that only look like documents (timestamps, IDs) stay readable on
// every path; real documents and cards are masked on every path.
func TestJSONNumbersMatchTextMasking(t *testing.T) {
	raw := `{"documento":52998224725,"empresa":11222333000181,"pan":4111111111111111,"created_at_ms":1732900000000,"order_id":12345678901,"total":1999}`
	inline, e := JSON(json.RawMessage(raw), nil)
	if e != nil {
		t.Fatal(e)
	}
	var got map[string]any
	if e := json.Unmarshal(inline, &got); e != nil {
		t.Fatal(e)
	}
	for _, key := range []string{"documento", "empresa", "pan"} {
		if got[key] != Redacted {
			t.Fatalf("%s not masked: %s", key, inline)
		}
	}
	for key, want := range map[string]float64{"created_at_ms": 1732900000000, "order_id": 12345678901, "total": 1999} {
		if got[key] != want {
			t.Fatalf("%s changed: %s", key, inline)
		}
	}
	text := Mask(raw, nil)
	for _, kept := range []string{"1732900000000", "12345678901", "1999"} {
		if !strings.Contains(text, kept) {
			t.Fatalf("text path masked %s: %s", kept, text)
		}
	}
	for _, hidden := range []string{"52998224725", "11222333000181", "4111111111111111"} {
		if strings.Contains(text, hidden) {
			t.Fatalf("text path kept %s: %s", hidden, text)
		}
	}
	revealed, _ := JSONReveal(json.RawMessage(raw), nil, RevealPayment)
	if !strings.Contains(string(revealed), "4111111111111111") || strings.Contains(string(revealed), "52998224725") {
		t.Fatal("reveal payment:", string(revealed))
	}
}
