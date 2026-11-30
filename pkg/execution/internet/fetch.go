package internet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"io"
	"mime"
	"net"
	"net/http"
	"strings"
)

const (
	// DefaultUserAgent identifies the worker to public sites and providers.
	// Several sites, including Wikimedia, reject Go's generic default.
	DefaultUserAgent  = "KTO/0.1 (+https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator)"
	MaxUserAgentBytes = 256
)

var errUserAgent = fmt.Errorf("Internet user_agent must be 1 to %d printable ASCII bytes", MaxUserAgentBytes)

type fetcher struct {
	client    *http.Client
	userAgent string
}

// validUserAgent returns the operator-configured User-Agent, or the default
// when none is configured. It accepts only bounded printable ASCII without
// surrounding spaces, so the value cannot inject headers.
func validUserAgent(configured string) (string, error) {
	if configured == "" {
		return DefaultUserAgent, nil
	}
	if len(configured) > MaxUserAgentBytes || strings.TrimSpace(configured) != configured {
		return "", errUserAgent
	}
	for _, c := range []byte(configured) {
		if c < 0x20 || c > 0x7e {
			return "", errUserAgent
		}
	}
	return configured, nil
}

func (f *fetcher) fetch(ctx context.Context, raw string) (document, error) {
	target, e := PublicURL(raw)
	if e != nil {
		return document{}, denied(stageFetch, "destination_denied")
	}
	request := (&http.Request{Method: http.MethodGet, URL: target, Header: make(http.Header)}).WithContext(ctx)
	request.Header.Set("Accept", "text/html, text/plain, application/xhtml+xml")
	request.Header.Set("Accept-Encoding", "identity")
	request.Header.Set("User-Agent", f.userAgent)
	response, e := f.client.Do(request)
	if e != nil {
		return document{}, connectionFailure(e)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return document{}, unavailable(stageFetch, "site_http_error")
	}
	if encoding := response.Header.Get("Content-Encoding"); encoding != "" && encoding != "identity" {
		return document{}, denied(stageFetch, "page_encoding_denied")
	}
	kind, params, e := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if e != nil || (kind != "text/html" && kind != "application/xhtml+xml" && kind != "text/plain") {
		return document{}, denied(stageFetch, "page_type_denied")
	}
	if charset := strings.ToLower(params["charset"]); charset != "" && charset != "utf-8" && charset != "us-ascii" {
		return document{}, denied(stageFetch, "page_charset_denied")
	}
	return readPage(kind, response.Body)
}

// readPage extracts text from at most MaxPageBytes of the body. A longer page
// is read only up to that limit and its prefix is marked truncated; it is not
// rejected. Parser budget failures are envelope failures, not policy denials.
func readPage(kind string, body io.Reader) (document, error) {
	page := &pagePrefix{reader: body, remaining: MaxPageBytes}
	var doc document
	var e error
	if kind == "text/plain" {
		doc, e = readPlain(page)
	} else {
		doc, e = extractHTML(page)
	}
	if page.err != nil {
		return document{}, connectionFailure(page.err)
	}
	if e != nil {
		return document{}, exceeded("extract", "document_budget_exceeded")
	}
	doc.Truncated = doc.Truncated || page.exceeded
	return doc, nil
}

// pagePrefix reads at most remaining bytes and then reports EOF. After the
// limit it probes one more byte to record whether the page was longer. It
// keeps the first transport error so it is classified as a network failure.
type pagePrefix struct {
	reader    io.Reader
	remaining int
	probed    bool
	exceeded  bool
	err       error
}

func (p *pagePrefix) Read(buffer []byte) (int, error) {
	if p.remaining == 0 {
		p.probe()
		return 0, io.EOF
	}
	buffer = buffer[:min(len(buffer), p.remaining)]
	n, e := p.reader.Read(buffer)
	p.remaining -= n
	p.record(e)
	return n, e
}

func (p *pagePrefix) probe() {
	if p.probed || p.err != nil {
		return
	}
	p.probed = true
	var next [1]byte
	n, e := io.ReadFull(p.reader, next[:])
	p.exceeded = n == 1
	p.record(e)
}

func (p *pagePrefix) record(e error) {
	if e != nil && e != io.EOF && p.err == nil {
		p.err = e
	}
}

func readPlain(reader io.Reader) (document, error) {
	body, e := io.ReadAll(reader)
	if e != nil {
		return document{}, e
	}
	text := cleanText(string(body))
	return document{Text: boundedText(text, MaxCleanTextBytes), Truncated: len(text) > MaxCleanTextBytes}, nil
}

func connectionFailure(e error) error {
	var proxyError *egress.Error
	if errors.As(e, &proxyError) {
		return proxyFailure(proxyError)
	}
	var failure *Failure
	if errors.As(e, &failure) {
		return failure
	}
	var dns *net.DNSError
	if errors.As(e, &dns) {
		return unavailable(stageNetwork, "dns_failure")
	}
	var certificate *tls.CertificateVerificationError
	var authority x509.UnknownAuthorityError
	if errors.As(e, &certificate) || errors.As(e, &authority) {
		return unavailable(stageNetwork, "tls_verification_failed")
	}
	var timeout net.Error
	if errors.Is(e, context.DeadlineExceeded) || errors.Is(e, context.Canceled) || (errors.As(e, &timeout) && timeout.Timeout()) {
		return unavailable(stageNetwork, "network_timeout")
	}
	return unavailable(stageNetwork, "connection_failed")
}

// Failure stages of fetches and network errors.
const (
	stageFetch   = "fetch"
	stageNetwork = "network"
)
