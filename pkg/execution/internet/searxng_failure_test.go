package internet

import (
	"errors"
	"net/http"
	"strings"
	"testing"
)

func TestSearxngDistinguishesEngineOutageFromEmptySearch(t *testing.T) {
	for _, test := range []struct {
		name, body, reason string
		results            int
	}{
		{"empty search", `{"results":[],"unresponsive_engines":[]}`, "", 0},
		{"omitted diagnostics", `{"results":[]}`, "", 0},
		{"missing results", `{}`, "provider_response_invalid", 0},
		{"null results", `{"results":null}`, "provider_response_invalid", 0},
		{"engine failure", `{"results":[],"unresponsive_engines":[["fixture","private-diagnostic"]]}`, "searxng_engines_unavailable", 0},
		{"partial results", `{"results":[{"title":"Reference","url":"https://example.org","content":"Approved text"}],"unresponsive_engines":[["fixture","private-diagnostic"]]}`, "", 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			provider, err := newProviders("http://fixture.local", "")
			if err != nil {
				t.Fatal(err)
			}
			defer provider.close()
			provider.searxng.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
				return siteResponse(test.body, "application/json"), nil
			})
			results, err := provider.searchSearxng(t.Context(), "reference", 5)
			checkSearxngOutcome(t, test.reason, test.results, results, err)
		})
	}
}

// checkSearxngOutcome expects either the given result count with no error, or
// a retryable failure with the given reason that leaks no results or engine
// diagnostics.
func checkSearxngOutcome(t *testing.T, reason string, want int, results []providerResult, err error) {
	t.Helper()
	if reason == "" {
		if err != nil || len(results) != want {
			t.Fatalf("healthy or partial result lost: %d, %v", len(results), err)
		}
		return
	}
	var failure *Failure
	if !errors.As(err, &failure) || failure.Reason != reason || !failure.Retryable {
		t.Fatalf("missing controlled provider failure: %v", err)
	}
	if strings.Contains(err.Error(), "private-diagnostic") || len(results) != 0 {
		t.Fatal("provider diagnostics or results escaped a failed request")
	}
}
