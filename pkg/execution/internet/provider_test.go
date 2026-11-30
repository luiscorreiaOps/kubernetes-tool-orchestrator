package internet

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestProviderResponsesRejectMalformedAndExcessContent(t *testing.T) {
	for _, mutate := range []func(*http.Response){
		func(r *http.Response) { r.StatusCode = 401 }, func(r *http.Response) { r.StatusCode = 429 }, func(r *http.Response) { r.StatusCode = 500 },
		func(r *http.Response) { r.Header.Set("Content-Encoding", "gzip") },
		func(r *http.Response) {
			r.Body = io.NopCloser(strings.NewReader(strings.Repeat("x", MaxProviderBytes+1)))
		},
		func(r *http.Response) { r.Body = io.NopCloser(brokenReader{}) },
		func(r *http.Response) { r.Body = io.NopCloser(strings.NewReader(`{"results":{} ,"results":[]}`)) },
		func(r *http.Response) { r.Body = io.NopCloser(strings.NewReader(`{"results":{}}`)) },
	} {
		client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
			response := siteResponse(`{"results":[]}`, "application/json")
			mutate(response)
			return response, nil
		})}
		request, _ := http.NewRequest("GET", "https://example.com", nil)
		var out struct{ Results []string }
		if e := providerResponse(client, request, DefaultUserAgent, &out); e == nil {
			t.Fatal("invalid provider response")
		}
	}
	client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { return nil, errors.New("private network error") })}
	request, _ := http.NewRequest("GET", "https://example.com", nil)
	if e := providerResponse(client, request, DefaultUserAgent, new(any)); e == nil || strings.Contains(e.Error(), "private") {
		t.Fatal(e)
	}
}

func TestProviderConfigurationAndCredentialLifecycle(t *testing.T) {
	if _, e := newProviders("https://user:password@example.com", ""); e == nil {
		t.Fatal("URL credentials")
	}
	providers, e := newProviders("", "")
	if e != nil {
		t.Fatal(e)
	}
	defer providers.close()
	if providers.searxng.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("redirects")
	}
	for _, provider := range []string{"unknown", "searxng", "brave"} {
		if _, e := providers.search(t.Context(), provider, "docs", 1); e == nil {
			t.Fatal("unconfigured provider")
		}
	}
	for _, limit := range []int{0, MaxCandidates + 1} {
		if _, e := providers.search(t.Context(), "searxng", "docs", limit); e == nil {
			t.Fatal("result limit")
		}
	}
	providers.searxngURL = "http://bad\nendpoint"
	if _, e := providers.search(t.Context(), "searxng", "docs", 1); e == nil {
		t.Fatal("invalid provider request")
	}
	providers.braveKeyFile = "fixture"
	providers.readKey = func(string) ([]byte, error) { return nil, errors.New("private key error") }
	if _, e := providers.search(t.Context(), "brave", "docs", 1); e == nil {
		t.Fatal("missing key")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	providers.readKey = func(string) ([]byte, error) { return []byte("key"), nil }
	if _, e := providers.search(ctx, "brave", "docs", 1); e == nil {
		t.Fatal("canceled provider")
	}
}

func TestProviderKeyFileIsBoundedAndTrimmed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key")
	if _, e := boundedProviderKey(path); e == nil {
		t.Fatal("missing file")
	}
	for _, value := range []string{"", strings.Repeat("k", 513), "key\nsecond", "key\x00"} {
		if e := os.WriteFile(path, []byte(value), 0600); e != nil {
			t.Fatal(e)
		}
		if _, e := boundedProviderKey(path); e == nil {
			t.Fatal("invalid credential")
		}
	}
	if e := os.WriteFile(path, []byte(" key-value \n"), 0600); e != nil {
		t.Fatal(e)
	}
	if key, e := boundedProviderKey(path); e != nil || string(key) != "key-value" {
		t.Fatal(string(key), e)
	}
	if _, e := boundedProviderKey(filepath.Dir(path)); e == nil {
		t.Fatal("directory key")
	}
}

func TestAdmissionKeyConfigurationAndMaintenance(t *testing.T) {
	x, source, _ := newFixture(t)
	config := x.config
	for _, change := range []func(*Config){func(c *Config) { c.Enabled = false }, func(c *Config) { c.ReferenceKeyFile = "/does-not-exist" }, func(c *Config) { c.SearxngEndpoint = "https://user:pass@example.com" }, func(c *Config) { c.DomainListFile = "/does-not-exist" }} {
		changed := config
		change(&changed)
		if worker, e := New(changed, source, x.guard, nil); e == nil {
			worker.Close()
			t.Fatal("invalid config")
		}
	}
	path := filepath.Join(t.TempDir(), "short")
	for _, value := range []string{"short", strings.Repeat("k", 65)} {
		if e := os.WriteFile(path, []byte(value), 0600); e != nil {
			t.Fatal(e)
		}
		if _, e := readReferenceKey(path); e == nil {
			t.Fatal("key size")
		}
	}
	if _, e := readReferenceKey(filepath.Dir(path)); e == nil {
		t.Fatal("key directory")
	}
	checkActorRateLimit(t, x, source.chain)
	chain := source.chain
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	x.Run(ctx)
	if _, e := x.approve(ctx, chain, "page", "text", false); e == nil {
		t.Fatal("canceled guard")
	}
	if decodeArguments([]byte(strings.Repeat("x", 8193)), new(any)) {
		t.Fatal("argument size")
	}
	out := response{TrustLevel: "untrusted", Sources: []sourceResult{{Content: strings.Repeat("x", MaxOutputBytes)}}}
	if len(boundedResponse(out, 4096)) > 4096 {
		t.Fatal("output envelope")
	}
}

// checkActorRateLimit proves the per-actor request budget, its one-minute
// expiry and the bounded rate table.
func checkActorRateLimit(t *testing.T, x *Executor, chain []ScopedPolicy) {
	t.Helper()
	chain[0].Policy.RequestsPerMinute = 1
	now := time.Now()
	x.clock = func() time.Time { return now }
	if e := x.reserveRequest(chain); e != nil {
		t.Fatal(e)
	}
	if e := x.reserveRequest(chain); e == nil {
		t.Fatal("actor rate")
	}
	now = now.Add(time.Minute)
	if e := x.reserveRequest(chain); e != nil {
		t.Fatal("rate expiry", e)
	}
	x.rates = map[string]rateBucket{}
	for i := range 1024 {
		x.rates[string(rune(i))] = rateBucket{expires: now.Add(time.Minute)}
	}
	if e := x.reserveRequest(chain); e == nil {
		t.Fatal("rate capacity")
	}
}
