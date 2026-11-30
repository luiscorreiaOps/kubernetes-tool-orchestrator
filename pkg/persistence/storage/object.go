package storage

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// ErrObjectNotFound is a read of an object the bucket does not hold, as
// opposed to a denied or failed read.
var ErrObjectNotFound = errors.New("object not found")

// Capability is an expiring, exact-object presigned operation. The private
// platform reuses its existing S3/S3-compatible, Azure, or Google credentials to
// mint it. The orchestrator receives no long-lived cloud key or account-wide role.
type Capability struct {
	Provider  string    `json:"provider"`
	Scope     string    `json:"scope"`
	Key       string    `json:"key"`
	Method    string    `json:"method"`
	URL       string    `json:"url"`
	ExpiresAt time.Time `json:"expires_at"`
	Bound     bool      `json:"bound"`
}
type CapabilitySource interface {
	ResolveStorageCapability(context.Context, string, string, string) (Capability, error)
}
type ObjectConfig struct {
	Provider     string
	Scope        string
	AllowedHosts []string
	Outbound     egress.Config
}
type Object struct {
	config ObjectConfig
	source CapabilitySource
	direct *s3Direct
	client *http.Client
	now    func() time.Time
	slots  chan struct{}
}

func NewObject(config ObjectConfig, source CapabilitySource) (*Object, error) {
	if source == nil {
		return nil, fmt.Errorf("invalid private object-storage configuration")
	}
	return newObject(config, source, nil)
}

func newObject(config ObjectConfig, source CapabilitySource, direct *s3Direct) (*Object, error) {
	if !slices.Contains([]string{"s3", "azure", "gcs"}, config.Provider) || len(config.Scope) < 1 || len(config.Scope) > 128 || strings.ContainsAny(config.Scope, "\r\n\x00") || len(config.AllowedHosts) < 1 || len(config.AllowedHosts) > 8 {
		return nil, fmt.Errorf("invalid private object-storage configuration")
	}
	for _, host := range config.AllowedHosts {
		if host == "" || len(host) > 253 || strings.ContainsAny(host, "/:@?#\r\n\x00") || host != strings.ToLower(host) {
			return nil, fmt.Errorf("object storage requires exact approved hosts")
		}
	}
	config.AllowedHosts = append([]string(nil), config.AllowedHosts...)
	transport := &http.Transport{Proxy: nil, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, TLSHandshakeTimeout: 2 * time.Second, ResponseHeaderTimeout: 5 * time.Second, MaxResponseHeaderBytes: 16 << 10, MaxConnsPerHost: 2, MaxIdleConns: 2, MaxIdleConnsPerHost: 2, IdleConnTimeout: 15 * time.Second, DisableCompression: true}
	policy, e := egress.New(config.Outbound)
	if e != nil {
		return nil, e
	}
	policy.Apply(transport)
	return &Object{config: config, source: source, direct: direct, client: &http.Client{Timeout: 15 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, now: time.Now, slots: make(chan struct{}, 2)}, nil
}
func (s *Object) Close() { s.client.CloseIdleConnections() }

func (s *Object) request(ctx context.Context, key, method string, body []byte) (*http.Response, error) {
	if !ValidKey(key) || ctx.Err() != nil {
		return nil, fmt.Errorf("object operation denied")
	}
	if s.direct != nil {
		return s.directRequest(ctx, key, method, body)
	}
	capability, e := s.source.ResolveStorageCapability(ctx, s.config.Scope, key, method)
	if e != nil || !s.validCapability(capability, key, method) {
		return nil, fmt.Errorf("bound object capability unavailable")
	}
	target, e := url.Parse(capability.URL)
	if e != nil || len(capability.URL) > 8192 || target.Scheme != "https" || target.User != nil || target.Fragment != "" || target.Opaque != "" || target.Port() != "" && target.Port() != "443" || !slices.Contains(s.config.AllowedHosts, strings.ToLower(target.Hostname())) {
		return nil, fmt.Errorf("object destination denied")
	}
	request := (&http.Request{Method: method, URL: target, Header: make(http.Header)}).WithContext(ctx)
	if body != nil {
		request.Body = io.NopCloser(bytes.NewReader(body))
		request.ContentLength = int64(len(body))
	}
	request.Header.Set("Accept-Encoding", "identity")
	if method == http.MethodPut {
		request.Header.Set("Content-Type", "application/octet-stream")
		if s.config.Provider == "azure" {
			request.Header.Set("x-ms-blob-type", "BlockBlob")
		}
	}
	response, e := s.client.Do(request)
	if e != nil {
		return nil, fmt.Errorf("object storage unavailable")
	}
	return response, nil
}

func (s *Object) validCapability(capability Capability, key, method string) bool {
	now := s.now()
	return capability.Bound && capability.Provider == s.config.Provider && capability.Scope == s.config.Scope && capability.Key == key && capability.Method == method && capability.ExpiresAt.After(now) && !capability.ExpiresAt.After(now.Add(30*time.Second))
}

func (s *Object) Put(ctx context.Context, key string, body []byte) error {
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		return fmt.Errorf("artifact storage capacity reached")
	}
	if e := checkWrite(ctx, key, body); e != nil {
		return e
	}
	response, e := s.request(ctx, key, http.MethodPut, body)
	if e != nil {
		return e
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != 200 && response.StatusCode != 201 && response.StatusCode != 204 {
		return fmt.Errorf("object write failed")
	}
	return nil
}
func (s *Object) Get(ctx context.Context, key string) ([]byte, error) {
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		return nil, fmt.Errorf("artifact storage capacity reached")
	}
	response, e := s.request(ctx, key, http.MethodGet, nil)
	if e != nil {
		return nil, e
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode == http.StatusNotFound {
		return nil, ErrObjectNotFound
	}
	encoding := response.Header.Get("Content-Encoding")
	if response.StatusCode != 200 || response.ContentLength > MaxObjectBytes || (encoding != "" && encoding != "identity") {
		return nil, fmt.Errorf("object read denied or exceeded")
	}
	body, e := io.ReadAll(io.LimitReader(response.Body, MaxObjectBytes+1))
	if e != nil || len(body) > MaxObjectBytes || ctx.Err() != nil {
		return nil, fmt.Errorf("object response exceeded or incomplete")
	}
	return body, nil
}
