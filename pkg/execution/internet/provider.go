package internet

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const MaxProviderBytes = 512 << 10

type providerResult struct {
	Title   string
	URL     string
	Snippet string
}

type providers struct {
	searxngURL   string
	searxng      *http.Client
	brave        *http.Client
	braveKeyFile string
	readKey      func(string) ([]byte, error)
	userAgent    string
}

func newProviders(searxngEndpoint, braveKeyFile string) (*providers, error) {
	u, e := url.Parse(searxngEndpoint)
	if searxngEndpoint != "" && (e != nil || len(searxngEndpoint) > MaxURLBytes || u.Host == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || (u.Scheme != "https" && u.Scheme != "http")) {
		return nil, fmt.Errorf("invalid configured SearXNG endpoint")
	}
	public, _ := newPublicClient()
	private := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{Proxy: nil, TLSHandshakeTimeout: 2 * time.Second, ResponseHeaderTimeout: 10 * time.Second, MaxResponseHeaderBytes: MaxHeaderBytes, MaxConnsPerHost: 16, MaxIdleConns: 4, MaxIdleConnsPerHost: 4, IdleConnTimeout: 15 * time.Second, DisableCompression: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &providers{searxngURL: strings.TrimSuffix(searxngEndpoint, "/"), searxng: private, brave: public, braveKeyFile: braveKeyFile, readKey: boundedProviderKey, userAgent: DefaultUserAgent}, nil
}

func boundedProviderKey(path string) ([]byte, error) {
	file, e := os.Open(path)
	if e != nil {
		return nil, fmt.Errorf("search provider credential unavailable")
	}
	defer func() { _ = file.Close() }()
	value, e := io.ReadAll(io.LimitReader(file, 513))
	if e != nil || len(value) > 512 {
		return nil, fmt.Errorf("search provider credential exceeds envelope")
	}
	value = bytes.TrimSpace(value)
	if len(value) == 0 || bytes.ContainsAny(value, "\r\n\x00") {
		return nil, fmt.Errorf("invalid search provider credential")
	}
	return value, nil
}

func (p *providers) search(ctx context.Context, provider, query string, limit int) ([]providerResult, error) {
	if limit < 1 || limit > MaxCandidates {
		return nil, denied(stageProvider, "invalid_result_limit")
	}
	if provider == "searxng" {
		return p.searchSearxng(ctx, query, limit)
	}
	if provider == "brave" {
		return p.searchBrave(ctx, query, limit)
	}
	return nil, denied(stageProvider, "provider_not_configured")
}

func (p *providers) searchSearxng(ctx context.Context, query string, limit int) ([]providerResult, error) {
	if p.searxngURL == "" {
		return nil, unavailable(stageProvider, "searxng_not_configured")
	}
	form := url.Values{"q": {query}, "format": {"json"}, "safesearch": {"2"}, "pageno": {"1"}}
	req, e := http.NewRequestWithContext(ctx, "POST", p.searxngURL+"/search", strings.NewReader(form.Encode()))
	if e != nil {
		return nil, unavailable(stageProvider, "provider_request_invalid")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	var out struct {
		Results []struct {
			Title   string `json:"title"`
			URL     string `json:"url"`
			Content string `json:"content"`
		} `json:"results"`
		UnresponsiveEngines []json.RawMessage `json:"unresponsive_engines"`
	}
	if e = providerResponse(p.searxng, req, p.userAgent, &out); e != nil {
		return nil, e
	}
	if out.Results == nil {
		return nil, unavailable(stageProvider, "provider_response_invalid")
	}
	if len(out.Results) == 0 && len(out.UnresponsiveEngines) != 0 {
		return nil, unavailable(stageProvider, "searxng_engines_unavailable")
	}
	results := make([]providerResult, 0, min(limit, len(out.Results)))
	for _, result := range out.Results[:min(limit, len(out.Results))] {
		results = append(results, providerResult{result.Title, result.URL, result.Content})
	}
	return results, nil
}

func (p *providers) searchBrave(ctx context.Context, query string, limit int) ([]providerResult, error) {
	if p.braveKeyFile == "" {
		return nil, denied(stageProvider, "brave_not_configured")
	}
	key, e := p.readKey(p.braveKeyFile)
	if e != nil {
		return nil, denied(stageProvider, "brave_credential_unavailable")
	}
	defer clear(key)
	// This endpoint is fixed. Neither policy nor model input can redirect a key.
	endpoint := &url.URL{Scheme: "https", Host: "api.search.brave.com", Path: "/res/v1/web/search", RawQuery: url.Values{"q": {query}, "count": {fmt.Sprint(limit)}, "safesearch": {"strict"}, "text_decorations": {"false"}}.Encode()}
	req := (&http.Request{Method: http.MethodGet, URL: endpoint, Header: make(http.Header)}).WithContext(ctx)
	req.Header.Set("X-Subscription-Token", string(key))
	var out struct {
		Web struct {
			Results []struct {
				Title       string `json:"title"`
				URL         string `json:"url"`
				Description string `json:"description"`
			} `json:"results"`
		} `json:"web"`
	}
	if e = providerResponse(p.brave, req, p.userAgent, &out); e != nil {
		return nil, e
	}
	results := make([]providerResult, 0, min(limit, len(out.Web.Results)))
	for _, result := range out.Web.Results[:min(limit, len(out.Web.Results))] {
		results = append(results, providerResult{result.Title, result.URL, result.Description})
	}
	return results, nil
}

func providerResponse(client *http.Client, req *http.Request, userAgent string, out any) error {
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept-Encoding", "identity")
	response, e := client.Do(req)
	if e != nil {
		return connectionFailure(e)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode == 401 || response.StatusCode == 403 {
		return denied(stageProvider, "provider_access_denied")
	}
	if response.StatusCode == 429 {
		return unavailable(stageProvider, "provider_rate_limited")
	}
	if response.StatusCode != 200 {
		return unavailable(stageProvider, "provider_http_error")
	}
	if encoding := response.Header.Get("Content-Encoding"); encoding != "" && encoding != "identity" {
		return unavailable(stageProvider, "provider_encoding_rejected")
	}
	body, e := io.ReadAll(io.LimitReader(response.Body, MaxProviderBytes+1))
	if e != nil || len(body) > MaxProviderBytes {
		return unavailable(stageProvider, "provider_response_exceeded")
	}
	_, e = jsonlimit.Decode(body, jsonlimit.Limits{Bytes: MaxProviderBytes, Depth: 24, Nodes: 16384, Collection: 512, NumberBytes: 128, Exponent: 1024})
	if e != nil || json.Unmarshal(body, out) != nil {
		return unavailable(stageProvider, "provider_response_invalid")
	}
	return nil
}

func (p *providers) close() { p.searxng.CloseIdleConnections(); p.brave.CloseIdleConnections() }

// Failure stage of provider errors.
const (
	stageProvider = "provider"
)
