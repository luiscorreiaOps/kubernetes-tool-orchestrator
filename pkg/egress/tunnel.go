package egress

import (
	"bufio"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"time"
)

// Tunnel accepts only an already validated numeric HTTPS destination. It sends
// that IP in CONNECT so proxy-side DNS cannot replace the validated address.
// The caller's TLS transport still checks the original URL hostname and SNI.
func (p *Policy) Tunnel(ctx context.Context, network, address string) (net.Conn, error) {
	if !pinnedDestination(network, address) {
		return nil, failure("unpinned_proxy_destination", true)
	}
	if p.proxy == nil {
		return p.dial(ctx, network, address)
	}
	headers, e := p.authorization()
	if e != nil {
		return nil, e
	}
	connection, e := p.dial(ctx, "tcp", net.JoinHostPort(p.proxy.Hostname(), p.proxyPort()))
	if e != nil {
		return nil, failure("proxy_connection_failed", false)
	}
	return p.openTunnel(ctx, connection, address, headers)
}

func pinnedDestination(network, address string) bool {
	host, port, e := net.SplitHostPort(address)
	ip, eIP := netip.ParseAddr(host)
	return e == nil && eIP == nil && ip.IsValid() && ip.Zone() == "" && port == "443" && (network == "tcp" || network == "tcp4" || network == "tcp6")
}

func (p *Policy) proxyPort() string {
	if port := p.proxy.Port(); port != "" {
		return port
	}
	if p.proxy.Scheme == "https" {
		return "443"
	}
	return "80"
}

// openTunnel owns connection: it closes it on every failure and returns it,
// possibly wrapped in TLS to the proxy, once CONNECT succeeds.
func (p *Policy) openTunnel(ctx context.Context, connection net.Conn, address string, headers http.Header) (net.Conn, error) {
	retained := false
	defer func() {
		if !retained {
			_ = connection.Close()
		}
	}()
	deadline := time.Now().Add(3 * time.Second)
	if requested, ok := ctx.Deadline(); ok && requested.Before(deadline) {
		deadline = requested
	}
	if e := connection.SetDeadline(deadline); e != nil {
		return nil, failure("proxy_deadline_unavailable", false)
	}
	if p.proxy.Scheme == "https" {
		secured := tls.Client(connection, &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: p.roots, ServerName: p.proxy.Hostname()})
		if e := secured.HandshakeContext(ctx); e != nil {
			return nil, failure("proxy_tls_verification_failed", false)
		}
		connection = secured
	}
	if e := establishTunnel(connection, address, headers); e != nil {
		return nil, e
	}
	if e := connection.SetDeadline(time.Time{}); e != nil {
		return nil, failure("proxy_deadline_unavailable", false)
	}
	retained = true
	return connection, nil
}

// ConnectUserAgent identifies KTO to corporate proxies on CONNECT requests;
// otherwise net/http would send its generic default.
const ConnectUserAgent = "KTO/0.1 (+https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator)"

func establishTunnel(connection net.Conn, address string, headers http.Header) error {
	headers = headers.Clone()
	if headers == nil {
		headers = http.Header{}
	}
	headers.Set("User-Agent", ConnectUserAgent)
	request := &http.Request{Method: http.MethodConnect, URL: &url.URL{Opaque: address}, Host: address, Header: headers}
	if e := request.Write(connection); e != nil {
		return failure("proxy_request_failed", false)
	}
	limited := &io.LimitedReader{R: connection, N: (16 << 10) + 1}
	reader := bufio.NewReaderSize(limited, 4096)
	response, e := http.ReadResponse(reader, request)
	if e != nil || limited.N == 0 {
		return failure("proxy_response_invalid_or_exceeded", false)
	}
	if response.StatusCode == 407 {
		return failure("proxy_authentication_required", true)
	}
	if response.StatusCode == 403 {
		return failure("proxy_destination_denied", true)
	}
	if response.StatusCode != 200 {
		return failure("proxy_unavailable", false)
	}
	if response.ContentLength > 0 || len(response.TransferEncoding) > 0 || reader.Buffered() > 0 {
		return failure("proxy_unexpected_payload", true)
	}
	return nil
}
