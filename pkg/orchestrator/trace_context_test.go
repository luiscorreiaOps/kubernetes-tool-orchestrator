package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

const testTraceID = "11111111111111111111111111111111"
const testParentID = "2222222222222222"
const testTraceParent = "00-" + testTraceID + "-" + testParentID + "-01"

func TestTraceParentPrivacyProfileRejectsInvalidAndAmbiguousInput(t *testing.T) {
	for _, raw := range []string{"", testTraceParent + " ", " " + testTraceParent, testTraceParent + ", " + testTraceParent,
		"01" + testTraceParent[2:], strings.Replace(testTraceParent, testTraceID, strings.Repeat("0", 32), 1), strings.Replace(testTraceParent, testParentID, strings.Repeat("0", 16), 1),
		strings.Replace(testTraceParent, testTraceID, "G"+testTraceID[1:], 1), strings.Replace(testTraceParent, testParentID, "aBcdef1234567890", 1),
		testTraceParent[:35] + "_" + testTraceParent[36:], testTraceParent[:52] + "_01", testTraceParent[:53] + "gg", testTraceParent[:53] + "FF",
	} {
		if _, ok := parseTraceParent(raw); ok {
			t.Fatal("accepted malformed context", raw)
		}
	}
	for _, flags := range []string{"00", "01", "02", "03", "fe", "ff"} {
		parsed, ok := parseTraceParent(testTraceParent[:53] + flags)
		if !ok || parsed.traceID != testTraceID || parsed.spanID != testParentID {
			t.Fatal(flags, parsed)
		}
		expected := "00"
		if flags == "01" || flags == "03" || flags == "ff" {
			expected = "01"
		}
		if parsed.flags != expected {
			t.Fatal("unknown flags propagated", flags, parsed.flags)
		}
	}
	header := http.Header{}
	header.Add("Traceparent", testTraceParent)
	header.Add("Traceparent", testTraceParent)
	ctx := withRequestTraceContext(t.Context(), header, &TraceContextConfig{Enabled: true, TrustIncoming: true})
	if actual, _, _ := TraceContextIDs(ctx); actual == testTraceID || len(actual) != 32 {
		t.Fatal("ambiguous parent adopted", actual)
	}
}

func TestTraceContextIsOptionalAndDoesNotCarryBaggage(t *testing.T) {
	header := http.Header{"Traceparent": {testTraceParent}, "Baggage": {"credential=never-forward"}, "Tracestate": {"private=never-forward"}}
	for _, config := range []*TraceContextConfig{nil, {Enabled: false, TrustIncoming: true}} {
		ctx := withRequestTraceContext(t.Context(), header, config)
		if actual, _, _ := TraceContextIDs(ctx); actual != "" {
			t.Fatal("disabled trace generated correlation")
		}
	}
	for _, trust := range []bool{false, true} {
		ctx := withRequestTraceContext(t.Context(), header, &TraceContextConfig{Enabled: true, TrustIncoming: trust})
		parent := traceContextOf(ctx)
		if (parent.traceID == testTraceID) != trust {
			t.Fatal("incoming trust ignored", parent)
		}
		child := withInvocationTraceContext(ctx)
		value := traceContextOf(child)
		if value.traceID != parent.traceID || value.parentID != parent.spanID || value.spanID == parent.spanID {
			t.Fatal("child context mixed", value, parent)
		}
		out := header.Clone()
		InjectTraceParent(child, out)
		if _, ok := parseTraceParent(out.Get("Traceparent")); !ok || out.Get("Baggage") != "" || out.Get("Tracestate") != "" {
			t.Fatal("unsafe propagation", out)
		}
	}
	InjectTraceParent(context.Background(), header)
	if header.Get("Traceparent") != "" || header.Get("Baggage") != "" || header.Get("Tracestate") != "" {
		t.Fatal("stale metadata retained")
	}
	local := withInvocationTraceContext(t.Context())
	if id, span, parent := TraceContextIDs(local); len(id) != 32 || len(span) != 16 || parent != "" {
		t.Fatal("invalid local root", id, span, parent)
	}
}

func TestBatchTraceSharesOnlyParentAndKeepsDistinctInvocations(t *testing.T) {
	var mu sync.Mutex
	events := map[string]Event{}
	c := fixture(t, nil, func(o *Options) {
		o.TraceContext = true
		o.Observer = ObserverFunc(func(e Event) { mu.Lock(); defer mu.Unlock(); events[e.InvocationID] = e })
	})
	defer c.Close()
	ctx := withRequestTraceContext(t.Context(), http.Header{"Traceparent": {testTraceParent}}, &TraceContextConfig{Enabled: true, TrustIncoming: true})
	results, err := c.ExecuteBatch(ctx, subject, batchCalls(16))
	if err != nil || len(results) != 16 {
		t.Fatal(err)
	}
	spans := map[string]bool{}
	for _, result := range results {
		event := events[result.InvocationID]
		if event.TraceID != testTraceID || event.ParentSpanID != testParentID || len(event.SpanID) != 16 || spans[event.SpanID] {
			t.Fatal("batch trace mixed", event)
		}
		spans[event.SpanID] = true
	}
}

func TestAuthenticatedHTTPTraceCannotChooseInvocationOrOwnership(t *testing.T) {
	var event Event
	c := fixture(t, nil, func(o *Options) { o.TraceContext = true; o.Observer = ObserverFunc(func(e Event) { event = e }) })
	defer c.Close()
	server := &Server{Core: c, TraceContext: &TraceContextConfig{Enabled: true, TrustIncoming: true}, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	req := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(`{"tool_id":"id-a","version":"1","arguments":{"message":"hello"}}`))
	req.Header.Set("Traceparent", testTraceParent)
	req.Header.Set("X-Tool-Invocation-ID", "forged-invocation")
	req.Header.Set("X-Tenant-ID", "forged-tenant")
	req.Header.Set("Baggage", "secret-marker=never-forward")
	out := httptest.NewRecorder()
	server.ServeHTTP(out, req)
	if out.Code != 401 || out.Header().Get("X-Tool-Trace-ID") != "" || event.InvocationID != "" {
		t.Fatal("forged ownership was accepted or traced", out.Code, event)
	}
	req.Header.Del("X-Tenant-ID")
	out = httptest.NewRecorder()
	server.ServeHTTP(out, req)
	if out.Code != 200 || out.Header().Get("X-Tool-Trace-ID") != testTraceID || event.TraceID != testTraceID || event.ParentSpanID != testParentID || event.TenantID != subject.TenantID || event.InvocationID == "forged-invocation" || event.InvocationID != out.Header().Get("X-Tool-Invocation-ID") {
		t.Fatal(out.Code, event)
	}
	raw, _ := json.Marshal(event)
	if strings.Contains(string(raw), "never-forward") || strings.Contains(string(raw), "hello") {
		t.Fatal("trace collected payload")
	}
}
