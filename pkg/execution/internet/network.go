// Package internet implements optional, isolated public-web primitives. It never
// evaluates page code or turns external text into permission to use other tools.
package internet

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	MaxURLBytes     = 2048
	MaxDNSAddresses = 16
	MaxPageBytes    = 512 << 10
	MaxHeaderBytes  = 16 << 10
)

var dnsName = regexp.MustCompile(`(?i)^[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?$`)
var protectedSuffixes = []string{"localhost", "local", "internal", "svc", "cluster.local", "metadata.google.internal"}
var sensitiveURLKeys = regexp.MustCompile(`(?i)^(authorization|access_token|refresh_token|token|api[_-]?key|password|secret|signature|sig|credential|x-amz-.*|x-goog-.*|awsaccesskeyid)$`)
var globalIPv6 = netip.MustParsePrefix("2000::/3")

var deniedNetworks = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("169.254.0.0/16"), netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.168.0.0/16"), netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("224.0.0.0/4"), netip.MustParsePrefix("240.0.0.0/4"),
	// Azure's platform virtual IP is publicly numbered but is not a public site.
	netip.MustParsePrefix("168.63.129.16/32"),
	netip.MustParsePrefix("::/96"), netip.MustParsePrefix("64:ff9b::/96"), netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"), netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("3fff::/20"), netip.MustParsePrefix("5f00::/16"),
	netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("fc00::/7"), netip.MustParsePrefix("fe80::/10"), netip.MustParsePrefix("ff00::/8"),
}

func PublicAddress(address netip.Addr) bool {
	if !address.IsValid() || address.Zone() != "" {
		return false
	}
	address = address.Unmap()
	if address.Is6() && !globalIPv6.Contains(address) {
		return false
	}
	if !address.IsGlobalUnicast() || address.IsPrivate() || address.IsLoopback() || address.IsLinkLocalUnicast() {
		return false
	}
	for _, prefix := range deniedNetworks {
		if prefix.Contains(address) {
			return false
		}
	}
	return true
}

func domainMatches(host, domain string) bool {
	return host == domain || strings.HasSuffix(host, "."+domain)
}

func validateHostname(host string) bool {
	if !dnsName.MatchString(host) || strings.Contains(host, "..") {
		return false
	}
	if _, e := netip.ParseAddr(host); e == nil {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
			return false
		}
	}
	for _, suffix := range protectedSuffixes {
		if domainMatches(host, suffix) {
			return false
		}
	}
	return strings.Contains(host, ".")
}

func PublicURL(raw string) (*url.URL, error) {
	if len(raw) == 0 || len(raw) > MaxURLBytes || strings.ContainsAny(raw, "\r\n\x00\\") {
		return nil, fmt.Errorf("invalid public URL")
	}
	u, e := url.Parse(raw)
	if e != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Opaque != "" || (u.Port() != "" && u.Port() != "443") {
		return nil, fmt.Errorf("public HTTPS URL required")
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if !validateHostname(host) {
		return nil, fmt.Errorf("public hostname required")
	}
	query, e := url.ParseQuery(u.RawQuery)
	if e != nil {
		return nil, fmt.Errorf("invalid public URL query")
	}
	for key := range query {
		if sensitiveURLKeys.MatchString(key) {
			return nil, fmt.Errorf("credential-bearing URL denied")
		}
	}
	u.Host, u.Fragment = host, ""
	u.RawQuery = query.Encode()
	return u, nil
}

type publicTransport struct {
	lookup func(context.Context, string, string) ([]netip.Addr, error)
	dial   func(context.Context, string, string) (net.Conn, error)
	slots  chan struct{}
}

type boundedConnection struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *boundedConnection) Close() error { e := c.Conn.Close(); c.once.Do(c.release); return e }

func newPublicClient() (*http.Client, *publicTransport) {
	dialer := &net.Dialer{Timeout: 2 * time.Second, KeepAlive: 15 * time.Second}
	network := &publicTransport{lookup: net.DefaultResolver.LookupNetIP, dial: dialer.DialContext, slots: make(chan struct{}, 32)}
	transport := &http.Transport{Proxy: nil, DialContext: network.connect, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, TLSHandshakeTimeout: 2 * time.Second, ResponseHeaderTimeout: 5 * time.Second, MaxResponseHeaderBytes: MaxHeaderBytes, MaxConnsPerHost: 4, MaxIdleConns: 8, MaxIdleConnsPerHost: 2, IdleConnTimeout: 15 * time.Second, DisableCompression: true}
	return &http.Client{Timeout: 15 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, network
}

func newConfiguredPublicClient(config egress.Config) (*http.Client, *publicTransport, *egress.Policy, error) {
	client, network := newPublicClient()
	policy, e := egress.New(config)
	if e != nil {
		return nil, nil, nil, e
	}
	client.Transport.(*http.Transport).TLSClientConfig = policy.TLSConfig()
	network.dial = policy.Tunnel
	return client, network, policy, nil
}

func (p *publicTransport) connect(ctx context.Context, network, address string) (net.Conn, error) {
	select {
	case p.slots <- struct{}{}:
	default:
		return nil, &Failure{Code: codeOverloaded, Stage: stageNetwork, Reason: "public_connection_capacity"}
	}
	retained := false
	defer func() {
		if !retained {
			<-p.slots
		}
	}()
	connection, e := p.connectReserved(ctx, network, address)
	retained = e == nil
	return connection, e
}

// connectReserved runs while the caller holds one connection slot. On success
// the returned connection owns that slot and releases it when closed.
func (p *publicTransport) connectReserved(ctx context.Context, network, address string) (net.Conn, error) {
	if network != "tcp" && network != "tcp4" && network != "tcp6" {
		return nil, fmt.Errorf("public transport requires TCP")
	}
	host, port, e := net.SplitHostPort(address)
	if e != nil || port != "443" || !validateHostname(strings.ToLower(host)) {
		return nil, fmt.Errorf("public destination denied")
	}
	addresses, e := p.resolvePublic(ctx, host)
	if e != nil {
		return nil, e
	}
	return p.dialValidated(ctx, network, addresses, port)
}

func (p *publicTransport) resolvePublic(ctx context.Context, host string) ([]netip.Addr, error) {
	lookup, cancel := context.WithTimeout(ctx, time.Second)
	// A rooted name prevents resolver search-domain expansion (for example
	// Kubernetes ndots) from resolving a different name than the one validated.
	addresses, e := p.lookup(lookup, "ip", host+".")
	cancel()
	if e != nil || len(addresses) == 0 || len(addresses) > MaxDNSAddresses {
		return nil, unavailable(stageNetwork, "dns_failure")
	}
	for _, address := range addresses {
		if !PublicAddress(address) {
			return nil, denied(stageNetwork, "nonpublic_dns_answer")
		}
	}
	return addresses, nil
}

// dialValidated dials only validated numeric addresses. No second DNS lookup
// or proxy resolution may replace them; TLS still verifies the original
// hostname.
func (p *publicTransport) dialValidated(ctx context.Context, network string, addresses []netip.Addr, port string) (net.Conn, error) {
	for _, address := range addresses[:min(len(addresses), 2)] {
		connection, e := p.dial(ctx, network, net.JoinHostPort(address.String(), port))
		if e == nil {
			return &boundedConnection{Conn: connection, release: func() { <-p.slots }}, nil
		}
		var proxyError *egress.Error
		if errors.As(e, &proxyError) {
			return nil, proxyFailure(proxyError)
		}
		if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
			break
		}
	}
	return nil, fmt.Errorf("public connection failed")
}

func proxyFailure(e *egress.Error) error {
	if e.Denied {
		return denied("proxy", e.Reason)
	}
	return unavailable("proxy", e.Reason)
}
