package pulse

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// ProbeUserAgent identifies active probes to the probed service.
const ProbeUserAgent = "KTO-Pulse/0.1"

const maxHeaderFileBytes = 4 << 10

type probeJob struct {
	res      *resource
	cfg      ProbeConfig
	interval time.Duration
	timeout  time.Duration
	next     time.Time
	running  atomic.Bool
}

type prober struct {
	registry *Registry
	jobs     []*probeJob
	client   *http.Client
	dial     func(ctx context.Context, network, address string) (net.Conn, error)
	mcp      MCPLister
	tick     time.Duration
	jitter   func(time.Duration) time.Duration
	readFile func(string) ([]byte, error)
	tokens   oauth2Tokens
}

func randomJitter(limit time.Duration) time.Duration {
	if limit <= 0 {
		return 0
	}
	return rand.N(limit)
}

// readHeaderFile reads a secret from a regular file only. A FIFO, device, or
// directory could block a probe past its deadline (file reads ignore the
// context) or stream unbounded data.
func readHeaderFile(path string) ([]byte, error) {
	if info, e := os.Stat(path); e != nil || !info.Mode().IsRegular() {
		return nil, errHeaderFile
	}
	file, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer func() { _ = file.Close() }()
	return io.ReadAll(io.LimitReader(file, maxHeaderFileBytes+1))
}

var errHeaderFile = errors.New("probe header file unavailable or invalid")

// hasControl reports ASCII control characters, including CR, LF, NUL, and TAB,
// which have no place in a credential and could split or corrupt a header.
func hasControl(value string) bool {
	return strings.ContainsFunc(value, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

func newProber(r *Registry, c *Config, o Options) (*prober, error) {
	p := &prober{registry: r, mcp: o.MCP, tick: time.Second, jitter: o.Jitter, readFile: readHeaderFile, dial: (&net.Dialer{}).DialContext, tokens: oauth2Tokens{tokens: map[OAuth2ClientCredentials]oauth2Token{}, now: time.Now}}
	if p.jitter == nil {
		p.jitter = randomJitter
	}
	for _, rc := range c.Resources {
		if rc.Probe != nil {
			p.add(r.byID[rc.ID], *rc.Probe)
		}
	}
	if e := p.addTargetProbes(c, o.Targets); e != nil {
		return nil, e
	}
	if p.needsMCP() && o.MCP == nil {
		return nil, configError("mcp probes need an MCP client")
	}
	policy, e := egress.New(o.Outbound)
	if e != nil {
		return nil, e
	}
	transport := &http.Transport{MaxResponseHeaderBytes: 16 << 10, MaxIdleConns: MaxProbeConcurrency, MaxIdleConnsPerHost: 1, IdleConnTimeout: 30 * time.Second, TLSHandshakeTimeout: 5 * time.Second, DisableCompression: true}
	policy.Apply(transport)
	p.client = &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return p, nil
}

func (p *prober) add(res *resource, cfg ProbeConfig) {
	minimum := MinProbeInterval
	if cfg.Type == ProbeInference {
		minimum = MinInferenceInterval
	}
	job := &probeJob{res: res, cfg: cfg, interval: seconds(cfg.IntervalSeconds, max(minimum, DefaultMCPInterval)), timeout: seconds(cfg.TimeoutSeconds, DefaultProbeTimeout)}
	// A billed inference probe first runs at a random point of its whole
	// interval, so restarts and crash loops do not add provider calls.
	first := min(job.interval, MinProbeInterval)
	if cfg.Type == ProbeInference {
		first = job.interval
	}
	job.next = p.registry.now().Add(p.jitter(first))
	p.jobs = append(p.jobs, job)
}

func (p *prober) addTargetProbes(c *Config, targets map[string]TargetInfo) error {
	interval := seconds(c.MCPProbeIntervalSeconds, DefaultMCPInterval)
	if interval < MinProbeInterval || interval > MaxProbeInterval {
		return configError("mcp_probe_interval_seconds must be 15..3600")
	}
	for alias, target := range targets {
		res := p.registry.byID[TargetPrefix+alias]
		if res != nil && res.probeType == ProbeMCP {
			p.add(res, ProbeConfig{Type: ProbeMCP, URL: target.URL, IntervalSeconds: int(interval / time.Second), AllowHTTP: true})
		}
	}
	return nil
}

func (p *prober) needsMCP() bool {
	return slices.ContainsFunc(p.jobs, func(j *probeJob) bool { return j.cfg.Type == ProbeMCP })
}

// Run executes due probes until ctx ends. At most MaxProbeConcurrency probes
// run at once; a probe never overlaps itself.
func (r *Registry) Run(ctx context.Context) {
	p := r.prober
	if len(p.jobs) == 0 {
		return
	}
	ticker := time.NewTicker(p.tick)
	defer ticker.Stop()
	slots := make(chan struct{}, MaxProbeConcurrency)
	var running sync.WaitGroup
	defer running.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.dispatch(ctx, slots, &running)
		}
	}
}

func (p *prober) dispatch(ctx context.Context, slots chan struct{}, running *sync.WaitGroup) {
	now := p.registry.now()
	for _, job := range p.jobs {
		if job.running.Load() || now.Before(job.next) {
			continue
		}
		select {
		case slots <- struct{}{}:
		default:
			return
		}
		job.running.Store(true)
		job.next = now.Add(job.interval + p.jitter(job.interval/10))
		running.Go(func() {
			defer func() { <-slots; job.running.Store(false) }()
			p.probe(ctx, job)
		})
	}
}

// Probe failure causes are a fixed vocabulary plus http_<status>; they never
// carry error text, URLs or response bodies.
const (
	CauseTimeout        = "timeout"
	CauseConnection     = "connection"
	CauseTLS            = "tls"
	CauseProxy          = "proxy"
	CauseEgressDenied   = "egress_denied"
	CauseCredentialFile = "credential_file"
	// CauseCredentialToken: an oauth2 probe header could not get a token.
	CauseCredentialToken = "credential_token"
	CauseRequest         = "request_invalid"
)

var probeCauses = []string{CauseTimeout, CauseConnection, CauseTLS, CauseProxy, CauseEgressDenied, CauseCredentialFile, CauseCredentialToken, CauseRequest}

// probeResult is an outcome and, for a failure, its cause.
type probeResult struct {
	outcome Outcome
	cause   string
}

var probeOK = probeResult{outcome: OutcomeOK}

func (p *prober) probe(ctx context.Context, job *probeJob) {
	work, cancel := context.WithTimeout(ctx, job.timeout)
	defer cancel()
	started := time.Now()
	result := p.execute(work, job)
	if ctx.Err() != nil {
		return
	}
	p.registry.record(job.res, sample{at: p.registry.now(), latency: time.Since(started), outcome: result.outcome, cause: result.cause})
}

func (p *prober) execute(ctx context.Context, job *probeJob) probeResult {
	switch job.cfg.Type {
	case ProbeTCP:
		return p.tcp(ctx, job.cfg.Address)
	case ProbeMCP:
		return p.listTools(ctx, job)
	}
	return p.http(ctx, job.cfg)
}

func (p *prober) tcp(ctx context.Context, address string) probeResult {
	connection, e := p.dial(ctx, "tcp", address)
	if e != nil {
		return classify(ctx, e)
	}
	_ = connection.Close()
	return probeOK
}

func (p *prober) listTools(ctx context.Context, job *probeJob) probeResult {
	header, e := p.headers(ctx, job.cfg.Headers)
	if e != nil {
		return credentialFailure(e)
	}
	list, e := p.mcp.ListTools(ctx, job.cfg.URL, header, mcpLimits(job.cfg))
	if e != nil {
		return classify(ctx, e)
	}
	p.registry.setTools(job.res, list)
	return probeOK
}

func (p *prober) http(ctx context.Context, cfg ProbeConfig) probeResult {
	request, e := p.request(ctx, cfg)
	if e != nil {
		if errors.Is(e, errHeaderFile) || errors.Is(e, errOAuth2Token) {
			return credentialFailure(e)
		}
		return probeResult{OutcomeError, CauseRequest}
	}
	response, e := p.client.Do(request)
	if e != nil {
		return classify(ctx, e)
	}
	defer func() { _ = response.Body.Close() }()
	if _, e = io.Copy(io.Discard, io.LimitReader(response.Body, MaxProbeResponseBytes)); e != nil {
		return classify(ctx, e)
	}
	return statusOutcome(response.StatusCode, cfg.ExpectedStatus)
}

func (p *prober) request(ctx context.Context, cfg ProbeConfig) (*http.Request, error) {
	header, e := p.headers(ctx, cfg.Headers)
	if e != nil {
		return nil, e
	}
	method := cfg.Method
	if method == "" {
		method = http.MethodGet
	}
	var body io.Reader
	if cfg.Type == ProbeInference {
		method, body = http.MethodPost, bytes.NewReader(cfg.Body)
		header.Set("Content-Type", "application/json")
	}
	request, e := http.NewRequestWithContext(ctx, method, cfg.URL, body)
	if e != nil {
		return nil, e
	}
	request.Header = header
	return request, nil
}

// headers resolves configured headers, reading file values on every probe so
// rotated secrets apply without a restart.
func (p *prober) headers(ctx context.Context, values map[string]HeaderValue) (http.Header, error) {
	header := http.Header{}
	header.Set("User-Agent", ProbeUserAgent)
	for name, value := range values {
		resolved := value.Value
		if value.File != "" {
			data, e := p.readFile(value.File)
			resolved = strings.TrimSpace(string(data))
			clear(data)
			if e != nil || len(data) > maxHeaderFileBytes || resolved == "" || hasControl(resolved) {
				return nil, errHeaderFile
			}
		}
		if value.OAuth2 != nil {
			token, e := p.oauth2(ctx, *value.OAuth2)
			if e != nil {
				return nil, e
			}
			resolved = token
		}
		header.Set(name, value.Prefix+resolved)
	}
	return header, nil
}

func statusOutcome(status int, expected []int) probeResult {
	if slices.Contains(expected, status) || (len(expected) == 0 && status >= 200 && status <= 299) {
		return probeOK
	}
	cause := "http_" + strconv.Itoa(status)
	switch status {
	case http.StatusTooManyRequests:
		return probeResult{OutcomeRateLimited, cause}
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return probeResult{OutcomeUnavailable, cause}
	}
	return probeResult{OutcomeError, cause}
}

// classify maps a transport failure to an outcome and cause without keeping
// its text.
func classify(ctx context.Context, e error) probeResult {
	var status interface{ HTTPStatus() int }
	var egressError *egress.Error
	var network net.Error
	var verification *tls.CertificateVerificationError
	var authority x509.UnknownAuthorityError
	var record tls.RecordHeaderError
	switch {
	case ctx.Err() != nil || errors.Is(e, context.DeadlineExceeded):
		return probeResult{OutcomeTimeout, CauseTimeout}
	case errors.As(e, &status):
		return statusOutcome(status.HTTPStatus(), nil)
	case errors.As(e, &egressError) && egressError.Denied:
		return probeResult{OutcomeError, CauseEgressDenied}
	case errors.As(e, &egressError):
		return probeResult{OutcomeUnavailable, CauseProxy}
	case errors.As(e, &verification) || errors.As(e, &authority) || errors.As(e, &record):
		return probeResult{OutcomeUnavailable, CauseTLS}
	case errors.As(e, &network) && network.Timeout():
		return probeResult{OutcomeTimeout, CauseTimeout}
	}
	return probeResult{OutcomeUnavailable, CauseConnection}
}

// credentialFailure names a probe header that could not be resolved.
func credentialFailure(e error) probeResult {
	if errors.Is(e, errOAuth2Token) {
		return probeResult{OutcomeError, CauseCredentialToken}
	}
	return probeResult{OutcomeError, CauseCredentialFile}
}
