package orchestrator

import (
	"cmp"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/ratelimit"
)

// Request-rate defaults and ceilings. Every limit applies per replica.
const (
	DefaultActorRequestsPerSecond   = 20
	DefaultActorRequestBurst        = 60
	MaxActorRequestsPerSecond       = 500
	MaxActorRequestBurst            = 1000
	DefaultMetricsRequestsPerSecond = 2
	MaxMetricsRequestsPerSecond     = 20
	DefaultFailedAuthPerMinute      = 10
	MaxFailedAuthPerMinute          = 600
	DefaultIdentityConcurrency      = 8
	MaxIdentityConcurrency          = MaxHTTPRequests
	MaxTrustedProxies               = 32
	// MaxRateLimitKeys bounds the tracked actors and, separately, sources.
	MaxRateLimitKeys = 4096
	// maxForwardedHops bounds how many X-Forwarded-For entries are examined.
	maxForwardedHops = 16
)

// RateLimitConfig is the optional `rate_limits` block. Zero values select the
// defaults; values above the ceilings stop startup.
type RateLimitConfig struct {
	// RequestsPerSecond and Burst bound authenticated requests per
	// (tenant, actor).
	RequestsPerSecond int `json:"requests_per_second,omitempty"`
	Burst             int `json:"burst,omitempty"`
	// MetricsRequestsPerSecond bounds /metrics for every caller together;
	// the burst is twice the rate.
	MetricsRequestsPerSecond int `json:"metrics_requests_per_second,omitempty"`
	// FailedAuthPerMinute bounds failed authentications per source; a
	// source that used them up is answered 429 without reaching the identity
	// provider until a token refills.
	FailedAuthPerMinute int `json:"failed_auth_per_minute,omitempty"`
	// IdentityConcurrency bounds concurrent identity verifications.
	IdentityConcurrency int `json:"identity_concurrency,omitempty"`
	// TrustedProxies lists the proxy CIDRs whose X-Forwarded-For is believed.
	// Without it the source is always the TCP peer address.
	TrustedProxies []string `json:"trusted_proxies,omitempty"`
}

// Rate-limited request kinds, exported as the `limit` label.
const (
	limitActor = iota
	limitSource
	limitIdentity
	limitMetrics
	limitPulseReport
	limitKinds
)

var limitNames = [limitKinds]string{"actor", "source", "identity_concurrency", "metrics", "pulse_report"}

// RequestLimits holds the request-rate state of one replica.
type RequestLimits struct {
	actors   *ratelimit.Keyed
	sources  *ratelimit.Keyed
	metrics  *ratelimit.Keyed
	identity ratelimit.Semaphore
	trusted  []netip.Prefix
	limited  [limitKinds]atomic.Uint64
}

func rateLimitError() error {
	return fmt.Errorf("rate_limits: requests_per_second must be 1..%d, burst 1..%d, metrics_requests_per_second 1..%d, failed_auth_per_minute 1..%d, identity_concurrency 1..%d, trusted_proxies up to %d CIDRs",
		MaxActorRequestsPerSecond, MaxActorRequestBurst, MaxMetricsRequestsPerSecond, MaxFailedAuthPerMinute, MaxIdentityConcurrency, MaxTrustedProxies)
}

func within(value, ceiling int) bool { return value >= 1 && value <= ceiling }

// NewRequestLimits validates c (nil selects every default). now defaults to
// time.Now.
func NewRequestLimits(c *RateLimitConfig, now func() time.Time) (*RequestLimits, error) {
	var config RateLimitConfig
	if c != nil {
		config = *c
	}
	rate, burst := cmp.Or(config.RequestsPerSecond, DefaultActorRequestsPerSecond), cmp.Or(config.Burst, DefaultActorRequestBurst)
	metrics, failed := cmp.Or(config.MetricsRequestsPerSecond, DefaultMetricsRequestsPerSecond), cmp.Or(config.FailedAuthPerMinute, DefaultFailedAuthPerMinute)
	identity := cmp.Or(config.IdentityConcurrency, DefaultIdentityConcurrency)
	if !within(rate, MaxActorRequestsPerSecond) || !within(burst, MaxActorRequestBurst) || !within(metrics, MaxMetricsRequestsPerSecond) ||
		!within(failed, MaxFailedAuthPerMinute) || !within(identity, MaxIdentityConcurrency) || len(config.TrustedProxies) > MaxTrustedProxies {
		return nil, rateLimitError()
	}
	l := &RequestLimits{actors: ratelimit.New(float64(rate), float64(burst), MaxRateLimitKeys, now),
		sources:  ratelimit.New(float64(failed)/60, float64(failed), MaxRateLimitKeys, now),
		metrics:  ratelimit.New(float64(metrics), float64(2*metrics), 1, now),
		identity: make(ratelimit.Semaphore, identity)}
	for _, cidr := range config.TrustedProxies {
		prefix, e := netip.ParsePrefix(cidr)
		if e != nil {
			return nil, rateLimitError()
		}
		l.trusted = append(l.trusted, prefix.Masked())
	}
	return l, nil
}

func (l *RequestLimits) reject(kind int, message string, wait time.Duration) error {
	l.limited[kind].Add(1)
	return &Error{Code: codeOverloaded, Message: message, RetryAfter: wait}
}

// source names the client of r: the TCP peer address, or, when the peer is a
// trusted proxy, the nearest untrusted X-Forwarded-For address. IPv6 clients
// are grouped by /64, the smallest block a site usually receives.
func (l *RequestLimits) source(r *http.Request) string {
	peer, e := netip.ParseAddrPort(r.RemoteAddr)
	if e != nil {
		return "unknown"
	}
	address := peer.Addr().Unmap()
	if l.trustedAddress(address) {
		address = l.forwarded(r, address)
	}
	if address.Is6() {
		prefix, _ := address.Prefix(64)
		return prefix.String()
	}
	return address.String()
}

func (l *RequestLimits) trustedAddress(address netip.Addr) bool {
	for _, prefix := range l.trusted {
		if prefix.Contains(address) {
			return true
		}
	}
	return false
}

// forwarded walks X-Forwarded-For from the right, skipping trusted proxies.
// A malformed entry stops the walk at the last address known to be real.
func (l *RequestLimits) forwarded(r *http.Request, peer netip.Addr) netip.Addr {
	hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(hops) - 1; i >= 0 && i >= len(hops)-maxForwardedHops; i-- {
		address, e := netip.ParseAddr(strings.TrimSpace(hops[i]))
		if e != nil {
			return peer
		}
		peer = address.Unmap()
		if !l.trustedAddress(peer) {
			return peer
		}
	}
	return peer
}

// blocked rejects a source that used up its failed authentications.
func (l *RequestLimits) blocked(source string) error {
	if wait := l.sources.Wait(source, 1); wait > 0 {
		return l.reject(limitSource, "too many failed authentications from this source", wait)
	}
	return nil
}

// failed charges one failed authentication to source.
func (l *RequestLimits) failed(source string) { l.sources.Take(source, 1) }

// admitActor charges one request to the verified (tenant, actor).
func (l *RequestLimits) admitActor(s Subject) error {
	if wait := l.actors.Take(s.TenantID+"\x00"+s.ActorID, 1); wait > 0 {
		return l.reject(limitActor, "request rate limit reached for this actor", wait)
	}
	return nil
}

func (l *RequestLimits) admitMetrics() error {
	if wait := l.metrics.Take("", 1); wait > 0 {
		return l.reject(limitMetrics, "telemetry request rate limit reached", wait)
	}
	return nil
}

// writeMetrics emits rate-limited request counters. Labels name the limit
// only, never an identity or address.
func (l *RequestLimits) writeMetrics(w io.Writer) {
	_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_rate_limited_requests_total counter")
	for i, name := range limitNames {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_rate_limited_requests_total{limit=%q} %d\n", name, l.limited[i].Load())
	}
}
