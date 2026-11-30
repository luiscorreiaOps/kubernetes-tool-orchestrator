package orchestrator

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func scrape(t *testing.T, s *Server) string {
	t.Helper()
	s.MetricsToken = func() string { return strings.Repeat("m", 32) }
	r := httptest.NewRequest("GET", "/metrics", nil)
	r.Header.Set("Authorization", "Bearer "+strings.Repeat("m", 32))
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w.Body.String()
}

// Every endpoint is measured by route and status class, with a bounded set of
// route labels: an unknown path is "other", never the path itself.
func TestHTTPMetricsPerRoute(t *testing.T) {
	s := &Server{Core: fixture(t, nil, nil), Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	request(s, "GET", "/healthz", "")
	request(s, "POST", "/v1/execute", `{"tool_id":"id-a","version":"1","arguments":{"message":"hi"}}`)
	request(s, "POST", "/v1/execute", `{`)
	request(s, "POST", "/v1/invocations/abc", `{}`)
	request(s, "GET", "/secret/path/with/user-data", "")
	out := scrape(t, s)
	for _, line := range []string{
		`tool_orchestrator_http_requests_total{route="/healthz",code="2xx"} 1`,
		`tool_orchestrator_http_requests_total{route="/v1/execute",code="2xx"} 1`,
		`tool_orchestrator_http_requests_total{route="/v1/execute",code="4xx"} 1`,
		`tool_orchestrator_http_requests_total{route="/v1/invocations",code="4xx"} 1`,
		`tool_orchestrator_http_request_duration_seconds_count{route="/v1/execute"} 2`,
		`tool_orchestrator_http_request_duration_seconds_bucket{route="/v1/execute",le="+Inf"} 2`,
	} {
		if !strings.Contains(out, line) {
			t.Fatal(line)
		}
	}
	if strings.Contains(out, "user-data") || !strings.Contains(out, `route="other",code="4xx"} 1`) {
		t.Fatal("an unknown path must be counted as other")
	}
}

func TestHTTPMetricsClassesAndDurations(t *testing.T) {
	m := newHTTPMetrics()
	m.observe("/mcp", 503, 3*time.Second)
	m.observe("/mcp", 302, time.Millisecond)
	m.observe("/mcp", 100, time.Millisecond)
	m.observe("/mcp", 700, time.Millisecond)
	var out bytes.Buffer
	m.write(&out)
	for _, line := range []string{
		`{route="/mcp",code="5xx"} 2`, `{route="/mcp",code="3xx"} 1`, `{route="/mcp",code="2xx"} 1`,
		`{route="/mcp",le="2"} 3`, `{route="/mcp",le="5"} 4`,
	} {
		if !strings.Contains(out.String(), line) {
			t.Fatal(line, out.String())
		}
	}
}

func TestStatusRecorderKeepsStreamingWorking(t *testing.T) {
	inner := httptest.NewRecorder()
	wrapped, recorder := record(inner)
	wrapped.WriteHeader(http.StatusAccepted)
	wrapped.WriteHeader(http.StatusTeapot)
	_, _ = wrapped.Write([]byte("x"))
	wrapped.(http.Flusher).Flush()
	if recorder.status != http.StatusAccepted || !inner.Flushed || recorder.Unwrap() != inner {
		t.Fatal(recorder.status, inner.Flushed)
	}
	if e := http.NewResponseController(wrapped).Flush(); e != nil {
		t.Fatal(e)
	}
	written := &statusRecorder{ResponseWriter: httptest.NewRecorder()}
	_, _ = written.Write([]byte("x"))
	if written.status != http.StatusOK {
		t.Fatal(written.status)
	}
	// A writer that cannot stream is not offered as one.
	if plain, _ := record(struct{ http.ResponseWriter }{httptest.NewRecorder()}); plain != nil {
		if _, ok := plain.(http.Flusher); ok {
			t.Fatal("a non-streaming writer was presented as a Flusher")
		}
	}
}
