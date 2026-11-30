package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
)

type limitClock struct{ t time.Time }

func (c *limitClock) now() time.Time { return c.t }

func limitedServer(t *testing.T, c *RateLimitConfig) (*Server, *limitClock, *atomic.Int32) {
	t.Helper()
	clock := &limitClock{t: time.Unix(1_700_000_000, 0)}
	limits, e := NewRequestLimits(c, clock.now)
	if e != nil {
		t.Fatal(e)
	}
	calls := &atomic.Int32{}
	s, _ := serverFixture(t)
	s.Limits = limits
	s.Auth = AuthenticatorFunc(func(_ context.Context, r *http.Request) (Subject, error) {
		calls.Add(1)
		if r.Header.Get(authorizationHeader) != runtimeToken {
			return Subject{}, errors.New("token")
		}
		other := subject
		other.ActorID = r.Header.Get("X-Test-Actor")
		if other.ActorID == "" {
			other.ActorID = subject.ActorID
		}
		return other, nil
	})
	return s, clock, calls
}

func limitedRequest(s http.Handler, remote, token, actor, path string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, path, nil)
	r.RemoteAddr = remote
	if token != "" {
		r.Header.Set(authorizationHeader, token)
	}
	if actor != "" {
		r.Header.Set("X-Test-Actor", actor)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestActorRequestRateIsPerActor(t *testing.T) {
	s, clock, _ := limitedServer(t, &RateLimitConfig{RequestsPerSecond: 2, Burst: 3})
	for range 3 {
		if w := limitedRequest(s, "192.0.2.1:1000", runtimeToken, "", "/v1/catalog"); w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	w := limitedRequest(s, "192.0.2.1:1000", runtimeToken, "", "/v1/catalog")
	if w.Code != 429 || w.Header().Get("Retry-After") != "1" || !strings.Contains(w.Body.String(), `"overloaded"`) {
		t.Fatal(w.Code, w.Header(), w.Body.String())
	}
	if w := limitedRequest(s, "192.0.2.1:1000", runtimeToken, "user-b", "/v1/catalog"); w.Code != 200 {
		t.Fatal("one actor's limit blocked another", w.Code)
	}
	clock.t = clock.t.Add(time.Second)
	if w := limitedRequest(s, "192.0.2.1:1000", runtimeToken, "", "/v1/catalog"); w.Code != 200 {
		t.Fatal("refill", w.Code)
	}
	if w := limitedRequest(s, "192.0.2.1:1000", "", "", "/healthz"); w.Code != 200 {
		t.Fatal("health probes are exempt", w.Code)
	}
}

func TestFailedAuthenticationsBlockTheSourceBeforeTheIdentityProvider(t *testing.T) {
	s, clock, calls := limitedServer(t, &RateLimitConfig{FailedAuthPerMinute: 3})
	for range 3 {
		if w := limitedRequest(s, "198.51.100.7:1000", "Bearer wrong", "", "/v1/catalog"); w.Code != 401 {
			t.Fatal(w.Code)
		}
	}
	w := limitedRequest(s, "198.51.100.7:2000", runtimeToken, "", "/v1/catalog")
	if w.Code != 429 || w.Header().Get("Retry-After") != "20" || calls.Load() != 3 {
		t.Fatal("a blocked source reached the identity provider", w.Code, w.Header(), calls.Load())
	}
	if w := limitedRequest(s, "198.51.100.8:1000", runtimeToken, "", "/v1/catalog"); w.Code != 200 {
		t.Fatal("another source was blocked", w.Code)
	}
	clock.t = clock.t.Add(20 * time.Second)
	if w := limitedRequest(s, "198.51.100.7:1000", runtimeToken, "", "/v1/catalog"); w.Code != 200 {
		t.Fatal("backoff did not expire", w.Code)
	}
	oversized := httptest.NewRequest(http.MethodGet, "/v1/catalog", nil)
	oversized.RemoteAddr = "203.0.113.9:1"
	oversized.Header.Set(authorizationHeader, strings.Repeat("x", MaxRuntimeAuthorizationBytes+1))
	s.ServeHTTP(httptest.NewRecorder(), oversized)
	if s.Limits.sources.Wait("203.0.113.9", 3) == 0 {
		t.Fatal("an oversized credential was not charged")
	}
}

func TestIdentityConcurrencyBound(t *testing.T) {
	s, _, calls := limitedServer(t, &RateLimitConfig{IdentityConcurrency: 1})
	s.once.Do(s.initialize)
	s.Limits.identity.TryAcquire()
	w := limitedRequest(s, "192.0.2.1:1000", runtimeToken, "", "/v1/catalog")
	if w.Code != 429 || w.Header().Get("Retry-After") != "1" || calls.Load() != 0 {
		t.Fatal(w.Code, calls.Load())
	}
	s.Limits.identity.Release()
	if w := limitedRequest(s, "192.0.2.1:1000", runtimeToken, "", "/v1/catalog"); w.Code != 200 {
		t.Fatal(w.Code)
	}
}

func TestMetricsRateAndCounters(t *testing.T) {
	s, _, _ := limitedServer(t, &RateLimitConfig{MetricsRequestsPerSecond: 1})
	token := strings.Repeat("t", 24)
	s.MetricsToken = func() string { return token }
	for i := range DefaultFailedAuthPerMinute + 1 {
		want := http.StatusForbidden
		if i == DefaultFailedAuthPerMinute {
			want = http.StatusTooManyRequests
		}
		if w := limitedRequest(s, "192.0.2.1:1", "Bearer wrong-token", "", "/metrics"); w.Code != want {
			t.Fatal(w.Code, want)
		}
	}
	w := limitedRequest(s, "192.0.2.1:1", "Bearer "+token, "", "/metrics")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `tool_orchestrator_rate_limited_requests_total{limit="actor"} 0`) {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := limitedRequest(s, "192.0.2.1:1", "Bearer "+token, "", "/metrics"); w.Code != 200 {
		t.Fatal("unauthenticated requests consumed metrics quota", w.Code)
	}
	if w := limitedRequest(s, "192.0.2.1:1", "Bearer "+token, "", "/metrics"); w.Code != 429 {
		t.Fatal("metrics limit", w.Code)
	}
	if s.Limits.limited[limitMetrics].Load() != 1 || s.Limits.sources.Wait("192.0.2.1", 10) == 0 {
		t.Fatal("counters or failed telemetry credential")
	}
}

func TestSourceAddressAndTrustedProxies(t *testing.T) {
	l, e := NewRequestLimits(&RateLimitConfig{TrustedProxies: []string{"10.0.0.0/8", "2001:db8:ffff::/48"}}, nil)
	if e != nil {
		t.Fatal(e)
	}
	cases := []struct{ remote, forwarded, want string }{
		{"192.0.2.1:1", "203.0.113.1", "192.0.2.1"},
		{"10.0.0.1:1", "203.0.113.1, 10.0.0.2", "203.0.113.1"},
		{"10.0.0.1:1", "garbage, 10.0.0.2", "10.0.0.2"},
		{"10.0.0.1:1", "10.0.0.3", "10.0.0.3"},
		{"10.0.0.1:1", "", "10.0.0.1"},
		{"[2001:db8:1:2:3::4]:1", "", "2001:db8:1:2::/64"},
		{"[::ffff:192.0.2.5]:1", "", "192.0.2.5"},
		{"[2001:db8:ffff::1]:1", "2001:db8:9:9::1", "2001:db8:9:9::/64"},
		{"pipe", "", "unknown"},
	}
	for _, tc := range cases {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.RemoteAddr = tc.remote
		if tc.forwarded != "" {
			r.Header.Set("X-Forwarded-For", tc.forwarded)
		}
		if got := l.source(r); got != tc.want {
			t.Fatal(tc.remote, tc.forwarded, got)
		}
	}
	hops := strings.Repeat("10.0.0.9,", maxForwardedHops+4) + "10.0.0.9"
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr, r.Header["X-Forwarded-For"] = "10.0.0.1:1", []string{"203.0.113.1, " + hops}
	if got := l.source(r); got != "10.0.0.9" {
		t.Fatal("forwarded walk is unbounded", got)
	}
}

func TestRateLimitConfigCeilings(t *testing.T) {
	invalid := []RateLimitConfig{
		{RequestsPerSecond: MaxActorRequestsPerSecond + 1}, {Burst: MaxActorRequestBurst + 1}, {RequestsPerSecond: -1},
		{MetricsRequestsPerSecond: MaxMetricsRequestsPerSecond + 1}, {FailedAuthPerMinute: MaxFailedAuthPerMinute + 1},
		{IdentityConcurrency: MaxIdentityConcurrency + 1}, {TrustedProxies: make([]string, MaxTrustedProxies+1)}, {TrustedProxies: []string{"10.0.0.1"}},
	}
	for i, c := range invalid {
		if _, e := NewRequestLimits(&c, nil); e == nil || !strings.Contains(e.Error(), "rate_limits") {
			t.Fatal(i, e)
		}
	}
}

func TestPulseReportsAreLimitedPerActorOverHTTP(t *testing.T) {
	registry, e := pulse.New(&pulse.Config{Enabled: true, ReportLimits: pulse.ReportLimits{PerActorSamplesPerSecond: 1, PerActorBurst: pulse.MaxReportSamples},
		Resources: []pulse.ResourceConfig{{ID: "primary", Kind: pulse.KindLLM, AcceptReports: true, AcceptReportsFrom: []string{subject.TenantID}}}}, pulse.Options{})
	if e != nil {
		t.Fatal(e)
	}
	s := pulseServer(t, registry, nil)
	body := `{"samples":[` + strings.TrimSuffix(strings.Repeat(`{"resource_id":"primary","outcome":"ok"},`, pulse.MaxReportSamples), ",") + `]}`
	if w := pulseRequest(s, http.MethodPost, "/v1/pulse/report", body); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	w := pulseRequest(s, http.MethodPost, "/v1/pulse/report", body)
	if w.Code != 429 || w.Header().Get("Retry-After") == "" || s.Limits.limited[limitPulseReport].Load() != 1 {
		t.Fatal(w.Code, w.Header(), w.Body.String())
	}
}
