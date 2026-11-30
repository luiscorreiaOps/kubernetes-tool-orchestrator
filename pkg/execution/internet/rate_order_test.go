package internet

import (
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
)

func requireActorRateLimit(t *testing.T, e error) {
	t.Helper()
	var failure *Failure
	if !errors.As(e, &failure) || failure.Code != codeOverloaded || failure.Stage != stageAdmission || failure.Reason != "actor_rate_limit" || e.Error() != "Internet operation could not complete" {
		t.Fatal("expected the actor rate limit failure, got", e)
	}
}

// A rate-limited search or read is rejected before any guardrail call, so it
// never reaches the (often billed) guardrail provider.
func TestRateLimitedOperationsMakeNoGuardrailCall(t *testing.T) {
	x, source, guard := newFixture(t)
	source.chain[0].Policy.RequestsPerMinute = 1
	reference := signReference(x.key, "https://example.com/docs", policyFingerprint(source.chain, nil), x.clock())
	if e := x.reserveRequest(source.chain); e != nil {
		t.Fatal(e)
	}
	guard.stages = nil
	_, e := callInternet(t, x, "web_search", map[string]string{"query": "docs"})
	requireActorRateLimit(t, e)
	_, e = callInternet(t, x, "web_read", map[string]string{"source_id": reference})
	requireActorRateLimit(t, e)
	if len(guard.stages) != 0 {
		t.Fatal("rate-limited operations called the guardrail:", guard.stages)
	}
}

// Cached reads count as operations, and a read that misses the cache and
// fetches counts once, not twice.
func TestReadsCountOncePerOperationIncludingCacheHits(t *testing.T) {
	x, source, _ := newFixture(t)
	source.chain[0].Policy.RequestsPerMinute = 2
	fingerprint := policyFingerprint(source.chain, nil)
	reference := signReference(x.key, "https://example.com/docs", fingerprint, x.clock())
	var fetches atomic.Int32
	x.fetcher.client.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		fetches.Add(1)
		return siteResponse(`<html><head><title>Docs</title></head><body><main>Useful facts</main></body></html>`, "text/html; charset=utf-8"), nil
	})
	read := func() error {
		_, e := callInternet(t, x, "web_read", map[string]string{"source_id": reference})
		return e
	}
	if e := read(); e != nil {
		t.Fatal("cache miss", e)
	}
	if e := read(); e != nil {
		t.Fatal("cache hit", e)
	}
	if fetches.Load() != 1 {
		t.Fatal("second read did not use the cache:", fetches.Load())
	}
	requireActorRateLimit(t, read())
	if fetches.Load() != 1 {
		t.Fatal("rate-limited read fetched")
	}
}

// Requests rejected by local validation before the reservation do not consume
// the actor's allowance.
func TestLocalValidationFailuresDoNotConsumeAllowance(t *testing.T) {
	x, source, guard := newFixture(t)
	source.chain[0].Policy.RequestsPerMinute = 1
	fingerprint := policyFingerprint(source.chain, nil)
	reference := signReference(x.key, "https://example.com/docs", fingerprint, x.clock())
	guard.stages = nil
	rejected := []struct {
		operation string
		args      any
	}{
		{"web_search", map[string]any{"query": 7}},
		{"web_read", map[string]any{"source_id": 7}},
		{"web_read", map[string]string{"source_id": "forged"}},
		{"web_read", map[string]string{"source_id": signReference(x.key, "http://localhost", fingerprint, x.clock())}},
	}
	for _, request := range rejected {
		if _, e := callInternet(t, x, request.operation, request.args); e == nil {
			t.Fatal("accepted invalid request", request)
		}
	}
	source.chain[0].Policy.PreferredProvider = "brave"
	source.chain[0].Policy.AllowedProviders = []string{"searxng"}
	if _, e := callInternet(t, x, "web_search", map[string]string{"query": "docs"}); e == nil {
		t.Fatal("unauthorized provider accepted")
	}
	source.chain[0].Policy = testPolicy()
	source.chain[0].Policy.RequestsPerMinute = 1
	if len(guard.stages) != 0 {
		t.Fatal("locally rejected requests called the guardrail:", guard.stages)
	}
	x.fetcher.client.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		return siteResponse(`<html><body><main>Useful facts</main></body></html>`, "text/html; charset=utf-8"), nil
	})
	if _, e := callInternet(t, x, "web_read", map[string]string{"source_id": reference}); e != nil {
		t.Fatal("allowance consumed by rejected requests", e)
	}
}
