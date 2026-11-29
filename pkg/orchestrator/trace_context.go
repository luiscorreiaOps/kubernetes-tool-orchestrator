package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strings"
)

// TraceContextConfig enables bounded, payload-free correlation. This is a
// traceparent v00 privacy profile, not an SDK or a span exporter. Incoming
// correlation is untrusted and never contributes to identity or authorization.
type TraceContextConfig struct {
	Enabled       bool `json:"enabled"`
	TrustIncoming bool `json:"trust_incoming,omitempty"`
}

type traceContextKey struct{}
type traceContext struct{ traceID, spanID, parentID, flags string }

func traceContextOf(ctx context.Context) traceContext {
	value, _ := ctx.Value(traceContextKey{}).(traceContext)
	return value
}

func randomTraceID(size int) string {
	raw := make([]byte, size)
	for {
		// Go 1.26 crypto/rand.Read fills the buffer or terminates the process.
		_, _ = rand.Read(raw)
		id := hex.EncodeToString(raw)
		if strings.Trim(id, "0") != "" {
			return id
		}
	}
}

func parseTraceParent(value string) (traceContext, bool) {
	// Unsupported versions and malformed/ambiguous input restart correlation.
	if len(value) != 55 || value[:3] != "00-" || value[35] != '-' || value[52] != '-' {
		return traceContext{}, false
	}
	for _, part := range []string{value[3:35], value[36:52], value[53:55]} {
		if strings.ContainsFunc(part, func(r rune) bool { return (r < '0' || r > '9') && (r < 'a' || r > 'f') }) {
			return traceContext{}, false
		}
	}
	if strings.Trim(value[3:35], "0") == "" || strings.Trim(value[36:52], "0") == "" {
		return traceContext{}, false
	}
	flags, _ := hex.DecodeString(value[53:55])
	sampled := "00"
	if flags[0]&1 != 0 {
		sampled = "01"
	}
	return traceContext{traceID: value[3:35], spanID: value[36:52], flags: sampled}, true
}

func withRequestTraceContext(ctx context.Context, headers http.Header, config *TraceContextConfig) context.Context {
	if config == nil || !config.Enabled {
		return ctx
	}
	if config.TrustIncoming && len(headers.Values("Traceparent")) == 1 {
		if parent, ok := parseTraceParent(headers.Get("Traceparent")); ok {
			return context.WithValue(ctx, traceContextKey{}, parent)
		}
	}
	return context.WithValue(ctx, traceContextKey{}, traceContext{traceID: randomTraceID(16), spanID: randomTraceID(8), flags: "00"})
}

func withInvocationTraceContext(ctx context.Context) context.Context {
	parent := traceContextOf(ctx)
	if parent.traceID == "" {
		parent.traceID = randomTraceID(16)
		parent.flags = "00"
	}
	child := traceContext{traceID: parent.traceID, spanID: randomTraceID(8), parentID: parent.spanID, flags: parent.flags}
	return context.WithValue(ctx, traceContextKey{}, child)
}

// TraceContextIDs returns correlation metadata only. It must not be treated as
// authentication, approval, ownership, an idempotency key or a metric label.
func TraceContextIDs(ctx context.Context) (traceID, spanID, parentSpanID string) {
	value := traceContextOf(ctx)
	return value.traceID, value.spanID, value.parentID
}

// InjectTraceParent writes only the bounded v00 identifiers. Arbitrary baggage
// and tracestate never cross this privacy boundary. It creates no network span.
func InjectTraceParent(ctx context.Context, headers http.Header) {
	headers.Del("Traceparent")
	headers.Del("Tracestate")
	headers.Del("Baggage")
	value := traceContextOf(ctx)
	if value.traceID != "" && value.spanID != "" {
		headers.Set("Traceparent", "00-"+value.traceID+"-"+value.spanID+"-"+value.flags)
	}
}
