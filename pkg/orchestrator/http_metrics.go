package orchestrator

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// httpRoutes are the endpoints measured one by one. Any other path is counted
// as "other", so request paths never become unbounded metric labels.
var httpRoutes = []string{
	"/mcp", "/v1/search", "/v1/execute", "/v1/execute-batch", "/v1/execute-batch/events", "/v1/tasks/execute",
	"/v1/results/read", "/v1/get-vault", "/v1/get-schedule", "/v1/get-standard", "/v1/pulse", "/v1/pulse/recommend",
	"/v1/pulse/report", "/v1/catalog", "/v1/groups", "/v1/budget", "/v1/invocations", workspaceFilesPath,
	secretRedeemPath, scheduleHealthRoute, "/metrics", "/healthz", "/readyz", "other",
}

var httpClasses = []string{"2xx", "3xx", "4xx", "5xx"}

// httpMetrics counts requests per route and status class, and their duration.
type httpMetrics struct {
	requests [][]atomic.Uint64 // route x class
	buckets  [][]atomic.Uint64 // route x duration bound
	count    []atomic.Uint64
	sumNS    []atomic.Uint64
}

func newHTTPMetrics() *httpMetrics {
	m := &httpMetrics{requests: make([][]atomic.Uint64, len(httpRoutes)), buckets: make([][]atomic.Uint64, len(httpRoutes)), count: make([]atomic.Uint64, len(httpRoutes)), sumNS: make([]atomic.Uint64, len(httpRoutes))}
	for i := range httpRoutes {
		m.requests[i] = make([]atomic.Uint64, len(httpClasses))
		m.buckets[i] = make([]atomic.Uint64, len(durationBounds))
	}
	return m
}

// routeIndex maps a request path to its measured route.
func routeIndex(path string) int {
	if strings.HasPrefix(path, "/v1/invocations/") {
		path = "/v1/invocations"
	}
	for i, route := range httpRoutes[:len(httpRoutes)-1] {
		if path == route {
			return i
		}
	}
	return len(httpRoutes) - 1
}

func (m *httpMetrics) observe(path string, status int, elapsed time.Duration) {
	route := routeIndex(path)
	class := min(max(status/100-2, 0), len(httpClasses)-1)
	m.requests[route][class].Add(1)
	m.count[route].Add(1)
	m.sumNS[route].Add(uint64(elapsed))
	for i, bound := range durationBounds {
		if elapsed <= bound {
			m.buckets[route][i].Add(1)
		}
	}
}

func (m *httpMetrics) write(w io.Writer) {
	_, _ = io.WriteString(w, "# TYPE tool_orchestrator_http_requests_total counter\n")
	for i, route := range httpRoutes {
		for j, class := range httpClasses {
			_, _ = fmt.Fprintf(w, "tool_orchestrator_http_requests_total{route=%q,code=%q} %d\n", route, class, m.requests[i][j].Load())
		}
	}
	_, _ = io.WriteString(w, "# TYPE tool_orchestrator_http_request_duration_seconds histogram\n")
	for i, route := range httpRoutes {
		for j, bound := range durationBounds {
			_, _ = fmt.Fprintf(w, "tool_orchestrator_http_request_duration_seconds_bucket{route=%q,le=%q} %d\n", route, fmt.Sprintf("%g", bound.Seconds()), m.buckets[i][j].Load())
		}
		_, _ = fmt.Fprintf(w, "tool_orchestrator_http_request_duration_seconds_bucket{route=%q,le=\"+Inf\"} %d\ntool_orchestrator_http_request_duration_seconds_sum{route=%q} %g\ntool_orchestrator_http_request_duration_seconds_count{route=%q} %d\n",
			route, m.count[i].Load(), route, time.Duration(m.sumNS[i].Load()).Seconds(), route, m.count[i].Load())
	}
}

// statusRecorder keeps the status a handler wrote and exposes the underlying
// writer to http.ResponseController, so deadlines keep working.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

// flushRecorder is a statusRecorder over a writer that can stream: only then
// is http.Flusher offered, so a handler that needs streaming still sees
// whether the connection supports it.
type flushRecorder struct{ *statusRecorder }

// record wraps w, keeping its ability to stream.
func record(w http.ResponseWriter) (http.ResponseWriter, *statusRecorder) {
	recorder := &statusRecorder{ResponseWriter: w}
	if _, ok := w.(http.Flusher); ok {
		return flushRecorder{recorder}, recorder
	}
	return recorder, recorder
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

// FlushError reports a failed flush of the underlying connection, which
// http.ResponseController prefers over Flush, so delivery errors still reach
// streaming handlers.
func (r flushRecorder) FlushError() error {
	return http.NewResponseController(r.ResponseWriter).Flush()
}

func (r flushRecorder) Flush() { _ = r.FlushError() }

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
