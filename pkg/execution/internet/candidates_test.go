package internet

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func searxResults(hosts ...string) string {
	results := make([]string, 0, len(hosts))
	for i, host := range hosts {
		results = append(results, fmt.Sprintf(`{"title":"Result %d","url":"https://%s/page%d","content":"Kubernetes"}`, i, host, i))
	}
	return `{"results":[` + strings.Join(results, ",") + `]}`
}

func TestCandidateLimitIsBoundedMultipleOfResultLimit(t *testing.T) {
	for limit, want := range map[int]int{1: 4, 2: 8, MaxResults: MaxCandidates} {
		if got := candidateLimit(limit); got != want || got > MaxCandidates {
			t.Fatal(limit, got, want)
		}
	}
}

func TestDeniedDomainsDoNotConsumeResultSlots(t *testing.T) {
	x, source, _ := newFixture(t)
	source.chain[0].Policy.ResultLimit = 2
	source.chain[0].Policy.DeniedDomains = []string{"blocked.example.com"}
	blocked := strings.Repeat("blocked.example.com ", 5)
	configureSearx(t, x, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, searxResults(append(strings.Fields(blocked), "example.com", "docs.example.com", "www.example.com")...))
	})
	out, e := callInternet(t, x, "web_search", map[string]string{"query": "Kubernetes"})
	if e != nil || len(out.Sources) != 2 || out.Omitted != 5 {
		t.Fatal(out, e)
	}
	for _, s := range out.Sources {
		if strings.Contains(s.URL, "blocked.example.com") {
			t.Fatal("denied domain returned", s.URL)
		}
	}
}

func TestBraveRequestsBoundedCandidateCount(t *testing.T) {
	x, source, _ := newFixture(t)
	source.chain[0].Policy.PreferredProvider = "brave"
	source.chain[0].Policy.ResultLimit = 2
	x.providers.braveKeyFile = "fixture"
	x.providers.readKey = func(string) ([]byte, error) { return []byte("key"), nil }
	var count string
	x.providers.brave.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		count = r.URL.Query().Get("count")
		return siteResponse(`{"web":{"results":[]}}`, "application/json"), nil
	})
	if _, e := callInternet(t, x, "web_search", map[string]string{"query": "Kubernetes"}); e != nil || count != "8" {
		t.Fatal(count, e)
	}
}

func TestObservedEventCarriesOperationAndVersion(t *testing.T) {
	x, _, _ := newFixture(t)
	var events []Event
	x.Observe = func(e Event) { events = append(events, e) }
	configureSearx(t, x, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, searxResults("example.com")) })
	if _, e := callInternet(t, x, "web_search", map[string]string{"query": "Kubernetes"}); e != nil {
		t.Fatal(e)
	}
	if len(events) != 1 || events[0].Operation != "web_search" || events[0].Version != "v1" || events[0].Outcome != "success" || events[0].Stage != "" {
		t.Fatal(events)
	}
}
