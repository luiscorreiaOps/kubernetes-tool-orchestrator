package orchestrator

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
)

func revealOption(o *Options) {
	o.ResultReveal = map[string]protection.Reveal{definition.ID: protection.RevealEmail}
}

// revealedDocument pads a document carrying a revealed email and a credential.
func revealedDocument(pad int) string {
	return `{"email":"person@example.com","token":"tkn-0123456789","note":"` + strings.Repeat("status ok ", pad/10) + `"}`
}

func checkRevealed(t *testing.T, path, text string) {
	t.Helper()
	if !strings.Contains(text, "person@example.com") || strings.Contains(text, "tkn-0123456789") {
		t.Fatalf("%s: email must stay and token must be masked: %.300s", path, text)
	}
}

// Inline, kept and streamed results apply the same per-tool reveal.
func TestResultRevealAppliesToEveryPath(t *testing.T) {
	out := output(revealedDocument(0))
	c := largeCore(t, out, revealOption)
	raw, e := c.Execute(t.Context(), subject, call)
	if e != nil {
		t.Fatal(e)
	}
	checkRevealed(t, "inline", string(raw))

	out.Store(json.RawMessage(revealedDocument(20 << 10)))
	envelope := keepResult(t, c, subject)
	checkRevealed(t, "kept", readStored(t, c, envelope.LargeResult.ResultRef))

	f := newStreamFixture(t, revealOption)
	document := []byte(revealedDocument(200 << 10))
	done, w := f.start(t.Context())
	_, _ = w.Write(document)
	_ = w.Close()
	first := <-done
	if first.err != nil {
		t.Fatal(first.err)
	}
	ref := parseEnvelope(t, first.raw).LargeResult.ResultRef
	waitComplete(t, f.core, ref)
	stored := readStored(t, f.core, ref)
	checkRevealed(t, "streamed", stored)
	if stored != maskLargeResult(document, nil, protection.RevealEmail) {
		t.Fatal("streamed text differs from whole-result redaction")
	}
}

func TestResultRevealIsPerTool(t *testing.T) {
	c := largeCore(t, output(revealedDocument(0)), func(o *Options) {
		o.ResultReveal = map[string]protection.Reveal{"another-tool": protection.RevealEmail}
	})
	raw, e := c.Execute(t.Context(), subject, call)
	if e != nil || strings.Contains(string(raw), "person@example.com") {
		t.Fatal("reveal for another tool applied:", string(raw), e)
	}
}

// An MCP result carrying a JSON document as text is masked by key name on the
// inline and the kept path alike.
func TestNestedJSONTextMaskedInlineAndLarge(t *testing.T) {
	document := func(pad int) string {
		inner, _ := json.Marshal(`{"full_name":"Maria Silva","token":"tkn-0123456789abcdef","address":"Rua X 10","note":"` + strings.Repeat("x", pad) + `"}`)
		return `{"content":[{"type":"text","text":` + string(inner) + `}]}`
	}
	out := output(document(0))
	c := largeCore(t, out, nil)
	raw, e := c.Execute(t.Context(), subject, call)
	if e != nil {
		t.Fatal(e)
	}
	out.Store(json.RawMessage(document(20 << 10)))
	stored := readStored(t, c, keepResult(t, c, subject).LargeResult.ResultRef)
	for _, leak := range []string{"Maria Silva", "tkn-0123456789abcdef", "Rua X 10"} {
		if strings.Contains(string(raw), leak) || strings.Contains(stored, leak) {
			t.Fatalf("leaked %q\ninline %s\nkept %.400s", leak, raw, stored)
		}
	}
}
