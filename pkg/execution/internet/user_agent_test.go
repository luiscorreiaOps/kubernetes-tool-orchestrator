package internet

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

const customAgent = "Research-Bot/2.0 (+https://example.com/bot)"

func TestUserAgentValidation(t *testing.T) {
	if agent, e := validUserAgent(""); e != nil || agent != DefaultUserAgent {
		t.Fatal(agent, e)
	}
	if agent, e := validUserAgent(customAgent); e != nil || agent != customAgent {
		t.Fatal(agent, e)
	}
	for _, invalid := range []string{" padded", "padded ", "line\r\nX-Injected: 1", "tab\tagent", "agent\x7f", "agént", strings.Repeat("a", MaxUserAgentBytes+1)} {
		if _, e := validUserAgent(invalid); e == nil {
			t.Fatalf("invalid user agent accepted: %q", invalid)
		}
	}
	if _, e := validUserAgent(strings.Repeat("a", MaxUserAgentBytes)); e != nil {
		t.Fatal(e)
	}
}

func userAgentExecutor(t *testing.T, agent string) (*Executor, error) {
	t.Helper()
	keyFile := filepath.Join(t.TempDir(), "key")
	if e := os.WriteFile(keyFile, []byte(strings.Repeat("k", 32)), 0600); e != nil {
		t.Fatal(e)
	}
	source := &policyFixture{chain: []ScopedPolicy{{testSubject(), testPolicy()}}}
	x, e := New(Config{Enabled: true, ReferenceKeyFile: keyFile, Concurrency: 2, UserAgent: agent}, source, &guardFixture{public: true, disclosure: true}, nil)
	if x != nil {
		t.Cleanup(x.Close)
	}
	return x, e
}

func TestNewRejectsInvalidUserAgent(t *testing.T) {
	if _, e := userAgentExecutor(t, "bad\nagent"); e == nil {
		t.Fatal("invalid user agent accepted")
	}
}

func TestDefaultUserAgentOnPageRequests(t *testing.T) {
	x, e := userAgentExecutor(t, "")
	if e != nil {
		t.Fatal(e)
	}
	reference := oneSource(t, x)
	x.fetcher.client.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("User-Agent") != DefaultUserAgent {
			t.Error("page request without default user agent:", r.Header.Get("User-Agent"))
		}
		return siteResponse("<main>Kubernetes</main>", "text/html"), nil
	})
	if _, e = callInternet(t, x, "web_read", map[string]string{"source_id": reference}); e != nil {
		t.Fatal(e)
	}
}

func TestConfiguredUserAgentOnProviderAndPageRequests(t *testing.T) {
	x, e := userAgentExecutor(t, customAgent)
	if e != nil {
		t.Fatal(e)
	}
	var seen atomic.Int32
	configureSearx(t, x, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("User-Agent") == customAgent {
			seen.Add(1)
		}
		_, _ = io.WriteString(w, `{"results":[{"title":"Example","url":"https://example.com/docs","content":"Kubernetes"}]}`)
	})
	out, e := callInternet(t, x, "web_search", map[string]string{"query": "Kubernetes"})
	if e != nil || len(out.Sources) != 1 || seen.Load() != 1 {
		t.Fatal("SearXNG request without configured user agent", out, e)
	}
	x.fetcher.client.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("User-Agent") == customAgent {
			seen.Add(1)
		}
		return siteResponse("<main>Kubernetes</main>", "text/html"), nil
	})
	if _, e = callInternet(t, x, "web_read", map[string]string{"source_id": out.Sources[0].SourceID}); e != nil || seen.Load() != 2 {
		t.Fatal("page request without configured user agent", e)
	}
	x.providers.braveKeyFile = "fixture"
	x.providers.readKey = func(string) ([]byte, error) { return []byte("key"), nil }
	x.providers.brave.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("User-Agent") == customAgent {
			seen.Add(1)
		}
		return siteResponse(`{"web":{"results":[]}}`, "application/json"), nil
	})
	if _, e = x.providers.search(t.Context(), "brave", "Kubernetes", 1); e != nil || seen.Load() != 3 {
		t.Fatal("Brave request without configured user agent", e)
	}
}
