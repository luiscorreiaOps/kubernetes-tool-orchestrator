package internet

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// largeHTML is a page larger than MaxPageBytes with a bounded token count, like
// a real documentation page; tailMarker lies beyond the reading budget.
const tailMarker = "tail-marker-beyond-budget"

func largeHTML() string {
	paragraph := "<p>" + strings.Repeat("x", 1000) + "</p>"
	return "<title>Docs</title><main><p>first paragraph</p>" + strings.Repeat(paragraph, 600) + "<p>" + tailMarker + "</p></main>"
}

func TestFetchReadsPrefixOfPageLargerThanBudget(t *testing.T) {
	body := largeHTML()
	if len(body) <= MaxPageBytes {
		t.Fatal("fixture must exceed the page budget")
	}
	f := &fetcher{client: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		response := siteResponse(body, "text/html; charset=utf-8")
		response.ContentLength = int64(len(body))
		return response, nil
	})}}
	doc, e := f.fetch(t.Context(), "https://example.com/docs")
	if e != nil || !doc.Truncated || doc.Title != "Docs" || !strings.Contains(doc.Text, "first paragraph") || strings.Contains(doc.Text, tailMarker) {
		t.Fatal(doc.Title, doc.Truncated, len(doc.Text), e)
	}
}

// exactPage returns a page of exactly MaxPageBytes whose only text is "ok".
// HTML padding is split by comments so no single token exceeds the tokenizer
// buffer.
func exactPage(kind string) string {
	if kind == "text/plain" {
		return "ok" + strings.Repeat(" ", MaxPageBytes-2)
	}
	chunk := strings.Repeat(" ", 32<<10-7) + "<!---->"
	page := "ok" + strings.Repeat(chunk, (MaxPageBytes-2)/len(chunk))
	return page + strings.Repeat(" ", MaxPageBytes-len(page))
}

func TestReadPageMarksOnlyLongerPagesTruncated(t *testing.T) {
	for _, kind := range []string{"text/plain", "text/html"} {
		exact := exactPage(kind)
		if len(exact) != MaxPageBytes {
			t.Fatal("fixture size", len(exact))
		}
		doc, e := readPage(kind, strings.NewReader(exact))
		if e != nil || doc.Truncated || doc.Text != "ok" {
			t.Fatal(kind, doc, e)
		}
		doc, e = readPage(kind, strings.NewReader(exact+" more"))
		if e != nil || !doc.Truncated || doc.Text != "ok" {
			t.Fatal(kind, doc, e)
		}
	}
}

func TestExtractionTokenBudgetTruncatesInsteadOfFailing(t *testing.T) {
	doc, e := extractHTML(strings.NewReader("<p>early</p>" + strings.Repeat("<br>", MaxHTMLTokens) + "<p>late</p>"))
	if e != nil || !doc.Truncated || doc.Text != "early" {
		t.Fatal(doc, e)
	}
}

func TestPageBudgetFailuresAreNotPolicyDenials(t *testing.T) {
	_, e := readPage("text/html", strings.NewReader(strings.Repeat("<div>", MaxHTMLDepth+1)))
	var failure *Failure
	if orchestrator.Code(e) != "limit_exceeded" || !errors.As(e, &failure) || failure.Stage != "extract" || failure.Reason != "document_budget_exceeded" {
		t.Fatal(e)
	}
	for _, kind := range []string{"text/plain", "text/html"} {
		if _, e = readPage(kind, brokenReader{}); orchestrator.Code(e) != "unavailable" {
			t.Fatal(kind, e)
		}
	}
}

func TestPagePrefixProbesOnceAndKeepsTransportErrors(t *testing.T) {
	page := &pagePrefix{reader: strings.NewReader("abcd"), remaining: 2}
	if body, e := io.ReadAll(page); e != nil || string(body) != "ab" || !page.exceeded {
		t.Fatal(string(body), e, page.exceeded)
	}
	if n, e := page.Read(make([]byte, 1)); n != 0 || e != io.EOF || !page.exceeded {
		t.Fatal("prefix read past its limit", n, e)
	}
	page = &pagePrefix{reader: io.MultiReader(strings.NewReader("ab"), brokenReader{}), remaining: 2}
	if body, e := io.ReadAll(page); e != nil || string(body) != "ab" || page.err == nil || page.exceeded {
		t.Fatal("probe error", e, page.err)
	}
	if n, e := page.Read(make([]byte, 1)); n != 0 || e != io.EOF {
		t.Fatal("probe repeated after error", n, e)
	}
	if _, e := readPage("text/html", io.MultiReader(strings.NewReader(largeHTML()[:MaxPageBytes]), brokenReader{})); orchestrator.Code(e) != "unavailable" {
		t.Fatal("transport error after the budget was hidden", e)
	}
}
