package secrets

import (
	"cmp"
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// maxResponseBytes bounds every backend answer; a larger one fails without
// being decoded.
const maxResponseBytes = 64 << 10

// client is one backend's HTTP client: HTTPS endpoints fixed by
// configuration, the service outbound policy (proxy, CA), verified TLS, no
// redirects, bounded answers and a concurrency limit. Backend answers and
// errors are never returned, logged or wrapped; only controlled reasons are.
type client struct {
	http    *http.Client
	slots   chan struct{}
	timeout time.Duration
}

func newClient(b BackendConfig, fallback egress.Config) (*client, error) {
	policy, e := egress.New(b.Outbound.Or(fallback))
	if e != nil {
		return nil, e
	}
	concurrency := cmp.Or(b.Concurrency, defaultConcurrency)
	timeout := time.Duration(cmp.Or(b.TimeoutSeconds, defaultBackendTimeout)) * time.Second
	transport := &http.Transport{MaxResponseHeaderBytes: orchestrator.MaxHeaderBytes, MaxConnsPerHost: concurrency, MaxIdleConnsPerHost: concurrency, IdleConnTimeout: 30 * time.Second, ResponseHeaderTimeout: timeout, TLSHandshakeTimeout: timeout}
	policy.Apply(transport)
	if transport.TLSClientConfig == nil {
		transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return &client{http: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, slots: make(chan struct{}, concurrency), timeout: timeout}, nil
}

// do sends one request and returns its status and bounded body. The caller
// clears the body once decoded.
func (c *client) do(ctx context.Context, request *http.Request) (int, []byte, error) {
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return 0, nil, orchestrator.SecretError("backend_overloaded")
	}
	defer func() { <-c.slots }()
	response, e := c.http.Do(request)
	if e != nil {
		return 0, nil, transportFailure(ctx)
	}
	defer func() { _ = response.Body.Close() }()
	body, e := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if e != nil {
		clear(body)
		return 0, nil, transportFailure(ctx)
	}
	if len(body) > maxResponseBytes {
		clear(body)
		return 0, nil, orchestrator.SecretError("response_too_large")
	}
	return response.StatusCode, body, nil
}

func transportFailure(ctx context.Context) error {
	if ctx.Err() != nil {
		return orchestrator.SecretError("backend_timeout")
	}
	return orchestrator.SecretError("backend_unreachable")
}
