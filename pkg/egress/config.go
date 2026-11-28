// Package egress configures explicit corporate proxy and CA trust boundaries.
// It never reads ambient proxy settings or forwards runtime identity to a proxy.
package egress

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"
)

type Config struct {
	Direct              bool     `json:"direct,omitempty"`
	ProxyURL            string   `json:"proxy_url,omitempty"`
	AuthorizationFile   string   `json:"authorization_file,omitempty"`
	CAFile              string   `json:"ca_file,omitempty"`
	AllowPlaintextProxy bool     `json:"allow_plaintext_proxy,omitempty"`
	BypassHosts         []string `json:"bypass_hosts,omitempty"`
}

func (c Config) Configured() bool {
	return c.Direct || c.ProxyURL != "" || c.AuthorizationFile != "" || c.CAFile != "" || c.AllowPlaintextProxy || len(c.BypassHosts) > 0
}
func (c Config) Or(fallback Config) Config {
	if c.Configured() {
		return c
	}
	return fallback
}

type Error struct {
	Reason string
	Denied bool
}

func (e *Error) Error() string                 { return "configured outbound connection failed" }
func failure(reason string, denied bool) error { return &Error{reason, denied} }

type Policy struct {
	config Config
	proxy  *url.URL
	roots  *x509.CertPool
	dial   func(context.Context, string, string) (net.Conn, error)
	lookup func(context.Context, string, string) ([]netip.Addr, error)
}

func New(config Config) (*Policy, error) {
	if len(config.BypassHosts) > 64 {
		return nil, fmt.Errorf("outbound bypass host limit exceeded")
	}
	for _, host := range config.BypassHosts {
		if host == "" || len(host) > 253 || host != strings.ToLower(host) || strings.ContainsAny(host, "/:@?#*\r\n\x00") {
			return nil, fmt.Errorf("outbound bypass requires exact hosts or dot-prefixed DNS suffixes")
		}
	}
	proxy, e := parseProxy(config)
	if e != nil {
		return nil, e
	}
	roots, e := readRoots(config.CAFile)
	if e != nil {
		return nil, e
	}
	config.BypassHosts = append([]string(nil), config.BypassHosts...)
	dialer := &net.Dialer{Timeout: 2 * time.Second, KeepAlive: 15 * time.Second}
	return &Policy{config: config, proxy: proxy, roots: roots, dial: dialer.DialContext, lookup: net.DefaultResolver.LookupNetIP}, nil
}

func parseProxy(config Config) (*url.URL, error) {
	if config.Direct {
		if config.ProxyURL != "" || config.AuthorizationFile != "" {
			return nil, fmt.Errorf("direct outbound mode cannot configure a proxy or proxy credential")
		}
		return nil, nil
	}
	if config.ProxyURL == "" {
		if config.AuthorizationFile != "" {
			return nil, fmt.Errorf("proxy authorization requires an explicit proxy URL")
		}
		return nil, nil
	}
	proxy, e := url.Parse(config.ProxyURL)
	if e != nil || len(config.ProxyURL) > 2048 || proxy.Host == "" || proxy.User != nil || proxy.RawQuery != "" || proxy.Fragment != "" || (proxy.Path != "" && proxy.Path != "/") || (proxy.Scheme != "http" && proxy.Scheme != "https") {
		return nil, fmt.Errorf("invalid explicit corporate proxy")
	}
	if proxy.Scheme == "http" && !config.AllowPlaintextProxy {
		return nil, fmt.Errorf("plaintext proxy transport requires explicit operator configuration")
	}
	return proxy, nil
}

func readRoots(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}
	file, e := os.Open(path)
	if e != nil {
		return nil, fmt.Errorf("configured CA bundle unavailable")
	}
	defer func() { _ = file.Close() }()
	data, e := io.ReadAll(io.LimitReader(file, (256<<10)+1))
	if e != nil || len(data) > 256<<10 {
		return nil, fmt.Errorf("configured CA bundle exceeded")
	}
	roots, e := systemRoots()
	if e != nil {
		roots = x509.NewCertPool()
	}
	if !roots.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("configured CA bundle invalid")
	}
	return roots, nil
}

var systemRoots = x509.SystemCertPool

func (p *Policy) TLSConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: p.roots}
}

func (p *Policy) authorization() (http.Header, error) {
	header := make(http.Header)
	if p.config.AuthorizationFile == "" {
		return header, nil
	}
	file, e := os.Open(p.config.AuthorizationFile)
	if e != nil {
		return nil, failure("proxy_credential_unavailable", true)
	}
	defer func() { _ = file.Close() }()
	data, e := io.ReadAll(io.LimitReader(file, 4097))
	defer clear(data)
	value := strings.TrimSpace(string(data))
	if e != nil || len(data) > 4096 || strings.ContainsAny(value, "\r\n\x00") || (!strings.HasPrefix(value, "Basic ") && !strings.HasPrefix(value, "Bearer ")) || len(value) < 8 {
		return nil, failure("proxy_credential_invalid", true)
	}
	header.Set("Proxy-Authorization", value)
	return header, nil
}

func (p *Policy) bypass(host string) bool {
	host = strings.ToLower(host)
	for _, rule := range p.config.BypassHosts {
		if host == strings.TrimPrefix(rule, ".") || (strings.HasPrefix(rule, ".") && strings.HasSuffix(host, rule)) {
			return true
		}
	}
	return false
}

// Apply is for fixed, operator-approved service/tool/storage endpoints. Public
// web requests must instead use Tunnel after public DNS/IP validation.
func (p *Policy) Apply(transport *http.Transport) {
	if !p.config.Configured() {
		transport.Proxy = nil
		return
	}
	transport.TLSClientConfig = p.TLSConfig()
	transport.Proxy = nil
	if p.proxy == nil {
		return
	}
	transport.Proxy = func(request *http.Request) (*url.URL, error) {
		if p.bypass(request.URL.Hostname()) {
			return nil, nil
		}
		if request.URL.Scheme != "https" {
			return nil, failure("plaintext_target_proxy_denied", true)
		}
		return nil, nil
	}
	transport.DialContext = p.configuredDial
}

func (p *Policy) configuredDial(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, e := net.SplitHostPort(address)
	if e != nil {
		return nil, failure("outbound_destination_invalid", true)
	}
	if p.bypass(host) {
		return p.dial(ctx, network, address)
	}
	if port != "443" {
		return nil, failure("proxy_destination_port_denied", true)
	}
	addresses := []netip.Addr{}
	if ip, e := netip.ParseAddr(host); e == nil {
		addresses = append(addresses, ip)
	} else {
		lookup, cancel := context.WithTimeout(ctx, time.Second)
		addresses, e = p.lookup(lookup, "ip", host)
		cancel()
		if e != nil || len(addresses) == 0 || len(addresses) > 16 {
			return nil, failure("outbound_dns_failed", false)
		}
	}
	// Fixed tool/service endpoints may intentionally be private. Public-web
	// clients validate every address separately before calling Tunnel.
	return p.Tunnel(ctx, network, net.JoinHostPort(addresses[0].String(), port))
}
