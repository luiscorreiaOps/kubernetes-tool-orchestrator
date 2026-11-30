package pulse

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

type listerFunc func(context.Context, string, http.Header) ([]string, error)

func (f listerFunc) ListTools(ctx context.Context, endpoint string, header http.Header, _ MCPListLimits) (MCPToolList, error) {
	names, e := f(ctx, endpoint, header)
	return MCPToolList{Names: names}, e
}

type listFunc func(MCPListLimits) MCPToolList

func (f listFunc) ListTools(_ context.Context, _ string, _ http.Header, limits MCPListLimits) (MCPToolList, error) {
	return f(limits), nil
}

type statusError int

func (e statusError) Error() string   { return "status" }
func (e statusError) HTTPStatus() int { return int(e) }

type timeoutError struct{}

func (timeoutError) Error() string   { return "timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func probeRegistry(t *testing.T, probe ProbeConfig, lister MCPLister) (*Registry, *probeJob) {
	t.Helper()
	resource := ResourceConfig{ID: "probed", Kind: KindLLM, Probe: &probe}
	r := build(t, &Config{Enabled: true, Resources: []ResourceConfig{resource}}, Options{MCP: lister})
	r.prober.jitter = func(time.Duration) time.Duration { return 0 }
	return r, r.prober.jobs[0]
}

func runProbe(t *testing.T, r *Registry, job *probeJob) Outcome {
	t.Helper()
	before := r.byID[job.res.id].count
	r.prober.probe(context.Background(), job)
	res := r.byID[job.res.id]
	if res.count != before+1 {
		t.Fatal("probe recorded no sample")
	}
	return res.samples[(res.head-1+MaxSamples)%MaxSamples].outcome
}

func TestHTTPProbeOutcomes(t *testing.T) {
	status := atomic.Int32{}
	var seen http.Header
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = r.Header.Clone()
		mu.Unlock()
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(int(status.Load()))
		_, _ = w.Write([]byte("{}"))
	}))
	defer server.Close()
	key := filepath.Join(t.TempDir(), "key")
	if e := os.WriteFile(key, []byte("secret-value\n"), 0o600); e != nil {
		t.Fatal(e)
	}
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeHTTP, URL: server.URL, AllowHTTP: true, ExpectedStatus: []int{200, 401}, Headers: map[string]HeaderValue{"Authorization": {File: key, Prefix: "Bearer "}, "Api-Version": {Value: "1"}}}, nil)
	for code, want := range map[int]Outcome{200: OutcomeOK, 401: OutcomeOK, 429: OutcomeRateLimited, 503: OutcomeUnavailable, 500: OutcomeError, 302: OutcomeError} {
		status.Store(int32(code))
		if got := runProbe(t, r, job); got != want {
			t.Fatal(code, got)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if seen.Get("Authorization") != "Bearer secret-value" || seen.Get("Api-Version") != "1" || seen.Get("User-Agent") != ProbeUserAgent {
		t.Fatal(seen)
	}
}

func TestInferenceProbeSendsBody(t *testing.T) {
	var body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		body = r.Method + " " + r.Header.Get("Content-Type") + " " + string(b)
	}))
	defer server.Close()
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeInference, URL: server.URL, AllowHTTP: true, Body: []byte(`{"max_tokens":1}`)}, nil)
	if runProbe(t, r, job) != OutcomeOK || body != `POST application/json {"max_tokens":1}` {
		t.Fatal(body)
	}
}

func TestHTTPProbeFailures(t *testing.T) {
	truncated := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = w.Write([]byte("short"))
	}))
	defer truncated.Close()
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeHTTP, URL: truncated.URL, Method: "POST", AllowHTTP: true}, nil)
	if got := runProbe(t, r, job); got != OutcomeUnavailable {
		t.Fatal("truncated body", got)
	}
	truncated.Close()
	if got := runProbe(t, r, job); got != OutcomeUnavailable {
		t.Fatal("closed server", got)
	}
	job.cfg.Headers = map[string]HeaderValue{"X-Key": {File: filepath.Join(t.TempDir(), "missing")}}
	if got := runProbe(t, r, job); got != OutcomeError {
		t.Fatal("missing header file", got)
	}
	if _, e := r.prober.request(context.Background(), ProbeConfig{URL: "%zz"}); e == nil {
		t.Fatal("built a request for an invalid URL")
	}
}

func TestHeaderFiles(t *testing.T) {
	p := &prober{readFile: func(string) ([]byte, error) { return []byte(" \n"), nil }}
	if _, e := p.headers(t.Context(), map[string]HeaderValue{"X-Key": {File: "f"}}); e == nil {
		t.Fatal("accepted an empty header file")
	}
	p.readFile = func(string) ([]byte, error) { return make([]byte, maxHeaderFileBytes+1), nil }
	if _, e := p.headers(t.Context(), map[string]HeaderValue{"X-Key": {File: "f"}}); e == nil {
		t.Fatal("accepted an oversized header file")
	}
	path := filepath.Join(t.TempDir(), "value")
	_ = os.WriteFile(path, []byte("v"), 0o600)
	if b, e := readHeaderFile(path); e != nil || string(b) != "v" {
		t.Fatal(b, e)
	}
}

func TestTCPProbe(t *testing.T) {
	listener, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeTCP, Address: listener.Addr().String()}, nil)
	if got := runProbe(t, r, job); got != OutcomeOK {
		t.Fatal("open port", got)
	}
	_ = listener.Close()
	if got := runProbe(t, r, job); got != OutcomeUnavailable {
		t.Fatal("closed port", got)
	}
}

func TestMCPProbe(t *testing.T) {
	var lister listerFunc = func(_ context.Context, endpoint string, header http.Header) ([]string, error) {
		if header.Get("X-Version") != "2" {
			return nil, errors.New("headers")
		}
		return []string{"search"}, nil
	}
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeMCP, URL: secureURL, ExpectedTools: []string{"search", "fetch"}, Headers: map[string]HeaderValue{"X-Version": {Value: "2"}}}, lister)
	if got := runProbe(t, r, job); got != OutcomeOK {
		t.Fatal(got)
	}
	status := expectState(t, r, "probed", StateDegraded, ReasonMissingTools)
	if *status.ToolsAvailable != 1 || status.Probe != ProbeMCP {
		t.Fatal(status)
	}
	r.prober.mcp = listerFunc(func(context.Context, string, http.Header) ([]string, error) { return nil, statusError(503) })
	if got := runProbe(t, r, job); got != OutcomeUnavailable {
		t.Fatal(got)
	}
	job.cfg.Headers = map[string]HeaderValue{"X-Key": {File: filepath.Join(t.TempDir(), "missing")}}
	if got := runProbe(t, r, job); got != OutcomeError {
		t.Fatal(got)
	}
}

func TestClassify(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	background := context.Background()
	cases := []struct {
		ctx  context.Context
		e    error
		want probeResult
	}{
		{cancelled, errors.New("x"), probeResult{OutcomeTimeout, CauseTimeout}}, {background, context.DeadlineExceeded, probeResult{OutcomeTimeout, CauseTimeout}},
		{background, statusError(429), probeResult{OutcomeRateLimited, "http_429"}}, {background, &egress.Error{Reason: "denied", Denied: true}, probeResult{OutcomeError, CauseEgressDenied}},
		{background, &egress.Error{Reason: "proxy unreachable"}, probeResult{OutcomeUnavailable, CauseProxy}},
		{background, &tls.CertificateVerificationError{Err: errors.New("bad")}, probeResult{OutcomeUnavailable, CauseTLS}},
		{background, x509.UnknownAuthorityError{}, probeResult{OutcomeUnavailable, CauseTLS}},
		{background, tls.RecordHeaderError{Msg: "not tls"}, probeResult{OutcomeUnavailable, CauseTLS}},
		{background, &net.OpError{Op: "dial", Err: timeoutError{}}, probeResult{OutcomeTimeout, CauseTimeout}}, {background, errors.New("refused"), probeResult{OutcomeUnavailable, CauseConnection}},
	}
	for i, tc := range cases {
		if got := classify(tc.ctx, tc.e); got != tc.want {
			t.Fatal(i, got)
		}
	}
}

func TestProbeLoop(t *testing.T) {
	calls := atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer server.Close()
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeHTTP, URL: server.URL, AllowHTTP: true}, nil)
	r.prober.tick = 5 * time.Millisecond
	job.next = time.Time{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if calls.Load() != 1 {
		t.Fatal("probe ran", calls.Load())
	}
	empty := build(t, &Config{Enabled: true}, Options{})
	empty.Run(context.Background())
}

func TestDispatchBounds(t *testing.T) {
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeTCP, Address: "127.0.0.1:1"}, nil)
	job.next = time.Time{}
	var running sync.WaitGroup
	full := make(chan struct{}, 1)
	full <- struct{}{}
	r.prober.dispatch(context.Background(), full, &running)
	job.running.Store(true)
	r.prober.dispatch(context.Background(), make(chan struct{}, 1), &running)
	running.Wait()
	if r.byID["probed"].count != 0 {
		t.Fatal("dispatched a probe without a slot or while running")
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	r.prober.probe(cancelled, job)
	if r.byID["probed"].count != 0 {
		t.Fatal("recorded a probe cancelled by shutdown")
	}
	if randomJitter(0) != 0 || randomJitter(time.Second) >= time.Second {
		t.Fatal("jitter")
	}
}

func TestInferenceProbeFirstRunSpreadsOverItsInterval(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	now := start
	limits := []time.Duration{}
	jitter := func(limit time.Duration) time.Duration {
		limits = append(limits, limit)
		return limit - time.Second
	}
	inference := ProbeConfig{Type: ProbeInference, URL: "https://llm.example.com/v1/chat", Body: []byte(`{}`), IntervalSeconds: 900}
	listing := ProbeConfig{Type: ProbeHTTP, URL: "https://llm.example.com/v1/models", IntervalSeconds: 60}
	r := build(t, &Config{Enabled: true, Resources: []ResourceConfig{{ID: "billed", Kind: KindLLM, Probe: &inference}, {ID: "listed", Kind: KindLLM, Probe: &listing}}}, Options{Now: func() time.Time { return now }, Jitter: jitter})
	if len(limits) != 2 || limits[0] != 900*time.Second || limits[1] != MinProbeInterval {
		t.Fatal("first-run jitter limits", limits)
	}
	billed, listed := r.prober.jobs[0], r.prober.jobs[1]
	if !billed.next.Equal(start.Add(899*time.Second)) || !listed.next.Equal(start.Add(14*time.Second)) {
		t.Fatal("first runs", billed.next, listed.next)
	}
	now = start.Add(898 * time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var running sync.WaitGroup
	slots := make(chan struct{}, MaxProbeConcurrency)
	r.prober.jobs = []*probeJob{billed}
	r.prober.dispatch(ctx, slots, &running)
	running.Wait()
	if len(slots) != 0 || !billed.next.Equal(start.Add(899*time.Second)) {
		t.Fatal("an inference probe ran before its jittered first run")
	}
}

func TestDefaultJitterIsRandomAndBounded(t *testing.T) {
	r := build(t, &Config{Enabled: true}, Options{})
	if r.prober.jitter == nil || r.prober.jitter(0) != 0 || r.prober.jitter(time.Second) >= time.Second {
		t.Fatal("default jitter")
	}
}

func TestTruncatedMCPListIsDegradedNotOffline(t *testing.T) {
	var seen MCPListLimits
	lister := listFunc(func(limits MCPListLimits) MCPToolList {
		seen = limits
		return MCPToolList{Names: []string{"search"}, Truncated: true}
	})
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeMCP, URL: "https://mcp.example.test/mcp", ExpectedTools: []string{"search", "fetch"}, MaxPageBytes: 2 << 20, MaxPages: 3}, lister)
	for range 4 {
		if outcome := runProbe(t, r, job); outcome != OutcomeOK {
			t.Fatal("a truncated list is not an outage", outcome)
		}
	}
	if seen != (MCPListLimits{PageBytes: 2 << 20, TotalBytes: DefaultMCPTotalBytes, Pages: 3, Tools: DefaultMCPTools}) {
		t.Fatal("limits", seen)
	}
	status := r.status(r.byID["probed"], r.now())
	if status.State != StateDegraded || status.Reason != ReasonToolsListTooLarge || !status.ListTruncated || len(status.MissingTools) != 0 || *status.ToolsAvailable != 1 {
		t.Fatalf("%+v", status)
	}
	if b := brief(status); !b.ListTruncated {
		t.Fatal("brief hides truncation")
	}
	if peer := r.peerStatus(status, status); !peer.ListTruncated || peer.Reason != ReasonToolsListTooLarge {
		t.Fatalf("peer %+v", peer)
	}
	r.prober.mcp = listFunc(func(MCPListLimits) MCPToolList { return MCPToolList{Names: []string{"search"}} })
	runProbe(t, r, job)
	if status := r.status(r.byID["probed"], r.now()); status.Reason != ReasonMissingTools || status.ListTruncated || len(status.MissingTools) != 1 {
		t.Fatalf("a complete list must report missing tools: %+v", status)
	}
}

func TestMCPProbeLimitValidation(t *testing.T) {
	cases := []ProbeConfig{
		{Type: ProbeHTTP, URL: "https://a.example.test", MaxPages: 2},
		{Type: ProbeMCP, URL: "https://a.example.test", MaxPageBytes: MaxMCPPageBytes + 1},
		{Type: ProbeMCP, URL: "https://a.example.test", MaxTotalBytes: MaxMCPTotalBytes + 1},
		{Type: ProbeMCP, URL: "https://a.example.test", MaxPages: MaxMCPPages + 1},
		{Type: ProbeMCP, URL: "https://a.example.test", MaxTools: MaxMCPTools + 1},
		{Type: ProbeMCP, URL: "https://a.example.test", MaxTools: -1},
	}
	for i, probe := range cases {
		if _, e := New(&Config{Enabled: true, Resources: []ResourceConfig{probeResource(probe)}}, Options{MCP: listFunc(nil)}); e == nil {
			t.Fatal(i, "accepted invalid mcp probe limits")
		}
	}
}
