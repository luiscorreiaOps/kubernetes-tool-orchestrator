package egress

import (
	"bufio"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeFixtureFile(t *testing.T, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if e := os.WriteFile(path, data, 0600); e != nil {
		t.Fatal(e)
	}
	return path
}

func TestProxyIsOptionalAndDoesNotReadAmbientEnvironment(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://untrusted.example:3128")
	policy, e := New(Config{})
	if e != nil {
		t.Fatal(e)
	}
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment}
	policy.Apply(transport)
	if transport.Proxy != nil || policy.proxy != nil || policy.TLSConfig().RootCAs != nil {
		t.Fatal("ambient proxy inherited")
	}
	left, right := net.Pipe()
	defer func() { _ = right.Close() }()
	dialed := ""
	policy.dial = func(_ context.Context, _, address string) (net.Conn, error) { dialed = address; return left, nil }
	connection, e := policy.Tunnel(t.Context(), "tcp", "8.8.8.8:443")
	if e != nil || dialed != "8.8.8.8:443" {
		t.Fatal(e, dialed)
	}
	_ = connection.Close()
	if (Config{}).Configured() {
		t.Fatal("zero configuration enabled")
	}
	if selected := (Config{}).Or(Config{ProxyURL: "https://proxy.example"}); selected.ProxyURL == "" {
		t.Fatal("fallback lost")
	}
	if selected := (Config{CAFile: "local"}).Or(Config{CAFile: "fallback"}); selected.CAFile != "local" {
		t.Fatal("explicit configuration overwritten")
	}
}

func TestProxyConfigurationAndMountedCredentialsAreBounded(t *testing.T) {
	for _, config := range []Config{{ProxyURL: "http://proxy.example"}, {ProxyURL: "https://user:password@proxy.example"}, {ProxyURL: "ftp://proxy.example"}, {ProxyURL: "https://proxy.example/path"}, {ProxyURL: "https://proxy.example?q=secret"}, {ProxyURL: "https://proxy.example#fragment"}, {ProxyURL: "%"}, {AuthorizationFile: "without-proxy"}, {BypassHosts: make([]string, 65)}, {BypassHosts: []string{"UPPER.example"}}, {BypassHosts: []string{"*"}}, {CAFile: "/does-not-exist"}} {
		if _, e := New(config); e == nil {
			t.Fatal("invalid outbound configuration")
		}
	}
	for _, body := range []string{"not PEM", strings.Repeat("x", (256<<10)+1)} {
		if _, e := New(Config{CAFile: writeFixtureFile(t, "ca", []byte(body))}); e == nil {
			t.Fatal("invalid CA")
		}
	}
	if _, e := New(Config{CAFile: t.TempDir()}); e == nil {
		t.Fatal("CA directory")
	}
}

func plaintextProxyPolicy(t *testing.T) *Policy {
	t.Helper()
	policy, e := New(Config{ProxyURL: "http://proxy.example:3128", AllowPlaintextProxy: true})
	if e != nil {
		t.Fatal(e)
	}
	return policy
}

func TestMountedProxyCredentialIsBoundedAndOptional(t *testing.T) {
	policy := plaintextProxyPolicy(t)
	if headers, e := policy.authorization(); e != nil || len(headers) != 0 {
		t.Fatal(headers, e)
	}
	for _, body := range []string{"", strings.Repeat("x", 4097), "Basic fixture\nInjected: header", "Bearer fixture\x00", "Unsupported fixture"} {
		policy.config.AuthorizationFile = writeFixtureFile(t, "credential", []byte(body))
		if _, e := policy.authorization(); e == nil {
			t.Fatal("invalid proxy credential")
		}
	}
	for _, path := range []string{"/does-not-exist", t.TempDir()} {
		policy.config.AuthorizationFile = path
		if _, e := policy.authorization(); e == nil {
			t.Fatal("unavailable proxy credential")
		}
	}
	policy.config.AuthorizationFile = writeFixtureFile(t, "credential", []byte("Basic dXNlcjpwYXNz\n"))
	if headers, e := policy.authorization(); e != nil || headers.Get("Proxy-Authorization") != "Basic dXNlcjpwYXNz" {
		t.Fatal(e)
	}
}

func TestProxyBypassesInternalHostsAndRefusesPlaintextTargets(t *testing.T) {
	policy := plaintextProxyPolicy(t)
	policy.config.AuthorizationFile = writeFixtureFile(t, "credential", []byte("Basic dXNlcjpwYXNz\n"))
	policy.config.BypassHosts = []string{".svc.cluster.local", "127.0.0.1"}
	transport := &http.Transport{}
	policy.Apply(transport)
	for _, raw := range []string{"http://service.namespace.svc.cluster.local", "http://127.0.0.1"} {
		request, _ := http.NewRequest("GET", raw, nil)
		if proxy, e := transport.Proxy(request); e != nil || proxy != nil {
			t.Fatal(proxy, e)
		}
	}
	request, _ := http.NewRequest("GET", "http://public.example.com", nil)
	if _, e := transport.Proxy(request); e == nil {
		t.Fatal("plaintext target proxied")
	}
	request, _ = http.NewRequest("GET", "https://public.example.com", nil)
	if proxy, e := transport.Proxy(request); e != nil || proxy != nil {
		t.Fatal("transport should use bounded pinned tunnel", e)
	}
}

func proxyPipe(t *testing.T, response string) (net.Conn, <-chan struct{}) {
	t.Helper()
	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = server.Close() }()
		request, e := http.ReadRequest(bufio.NewReader(server))
		if e != nil {
			return
		}
		if request.Method != "CONNECT" || request.Host != "8.8.8.8:443" {
			t.Error("proxy DNS could replace destination")
		}
		if request.UserAgent() != ConnectUserAgent {
			t.Error("CONNECT does not identify KTO", request.UserAgent())
		}
		if _, e = io.WriteString(server, response); e == nil {
			var discard [1]byte
			_, _ = server.Read(discard[:])
		}
	}()
	return client, done
}

func TestCONNECTPinsDestinationAndRejectsProxyFailures(t *testing.T) {
	for _, response := range []string{"HTTP/1.1 200 Connection established\r\n\r\n", "HTTP/1.1 407 Proxy authentication required\r\n\r\n", "HTTP/1.1 403 Forbidden\r\n\r\n", "HTTP/1.1 503 Unavailable\r\n\r\n", "invalid\r\n\r\n", "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx", "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n", "HTTP/1.1 200 OK\r\nX-Large: " + strings.Repeat("x", 17<<10) + "\r\n\r\n", "HTTP/1.1 200 OK\r\n\r\nunexpected"} {
		policy, e := New(Config{ProxyURL: "http://proxy.example:3128", AllowPlaintextProxy: true})
		if e != nil {
			t.Fatal(e)
		}
		connection, done := proxyPipe(t, response)
		policy.dial = func(_ context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != "proxy.example:3128" {
				t.Error("unconfigured proxy selected")
			}
			return connection, nil
		}
		tunnel, e := policy.Tunnel(t.Context(), "tcp", "8.8.8.8:443")
		if response == "HTTP/1.1 200 Connection established\r\n\r\n" {
			if e != nil {
				t.Fatal(e)
			}
			_ = tunnel.Close()
		} else if e == nil {
			_ = tunnel.Close()
			t.Fatal("invalid proxy response accepted")
		}
		<-done
	}
}

type deadlineConnection struct {
	net.Conn
	failAt, calls int
}

func (c *deadlineConnection) SetDeadline(t time.Time) error {
	c.calls++
	if c.calls == c.failAt {
		return errors.New("deadline unavailable")
	}
	return c.Conn.SetDeadline(t)
}

type writeFailureConnection struct{ net.Conn }

func (c writeFailureConnection) Write([]byte) (int, error) {
	return 0, errors.New("sensitive proxy error")
}

func TestTunnelFailuresCloseConnectionsAndKeepDiagnosticsControlled(t *testing.T) {
	policy, e := New(Config{ProxyURL: "http://proxy.example", AllowPlaintextProxy: true})
	if e != nil {
		t.Fatal(e)
	}
	for _, address := range []string{"example.com:443", "8.8.8.8:80", "not-an-address", "[fe80::1%eth0]:443"} {
		if _, e = policy.Tunnel(t.Context(), "tcp", address); e == nil {
			t.Fatal("unpinned destination")
		}
	}
	if _, e = policy.Tunnel(t.Context(), "unix", "8.8.8.8:443"); e == nil {
		t.Fatal("unsupported transport")
	}
	policy.config.AuthorizationFile = "/does-not-exist"
	if _, e = policy.Tunnel(t.Context(), "tcp", "8.8.8.8:443"); e == nil {
		t.Fatal("credential error")
	}
	policy.config.AuthorizationFile = ""
	policy.dial = func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("sensitive private network error")
	}
	if _, e = policy.Tunnel(t.Context(), "tcp", "8.8.8.8:443"); e == nil || strings.Contains(e.Error(), "sensitive") {
		t.Fatal(e)
	}
	for _, failure := range []int{1, 2} {
		connection, done := proxyPipe(t, "HTTP/1.1 200 OK\r\n\r\n")
		policy.dial = func(context.Context, string, string) (net.Conn, error) {
			return &deadlineConnection{Conn: connection, failAt: failure}, nil
		}
		if _, e = policy.Tunnel(t.Context(), "tcp", "8.8.8.8:443"); e == nil {
			t.Fatal("deadline failure ignored")
		}
		<-done
	}
	left, right := net.Pipe()
	defer func() { _ = left.Close() }()
	defer func() { _ = right.Close() }()
	if e = establishTunnel(writeFailureConnection{left}, "8.8.8.8:443", nil); e == nil || strings.Contains(e.Error(), "sensitive") {
		t.Fatal(e)
	}
}

func TestFixedServiceRoutesUseBoundedResolutionAndExplicitBypass(t *testing.T) {
	policy, e := New(Config{ProxyURL: "http://proxy.example", AllowPlaintextProxy: true, BypassHosts: []string{".internal"}})
	if e != nil {
		t.Fatal(e)
	}
	policy.dial = func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("offline fixture") }
	if _, e = policy.configuredDial(t.Context(), "tcp", "broken"); e == nil {
		t.Fatal("invalid destination")
	}
	if _, e = policy.configuredDial(t.Context(), "tcp", "service.internal:80"); e == nil {
		t.Fatal("expected controlled direct fixture failure")
	}
	if _, e = policy.configuredDial(t.Context(), "tcp", "example.com:8443"); e == nil {
		t.Fatal("unsupported proxy port")
	}
	for _, addresses := range [][]netip.Addr{nil, make([]netip.Addr, 17)} {
		policy.lookup = func(context.Context, string, string) ([]netip.Addr, error) { return addresses, nil }
		if _, e = policy.configuredDial(t.Context(), "tcp", "example.com:443"); e == nil {
			t.Fatal("DNS envelope")
		}
	}
	policy.lookup = func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
	}
	for _, address := range []string{"example.com:443", "8.8.8.8:443"} {
		connection, done := proxyPipe(t, "HTTP/1.1 200 OK\r\n\r\n")
		policy.dial = func(context.Context, string, string) (net.Conn, error) { return connection, nil }
		tunnel, e := policy.configuredDial(t.Context(), "tcp", address)
		if e != nil {
			t.Fatal(e)
		}
		_ = tunnel.Close()
		<-done
	}
}

func TestHTTPSProxyUsesConfiguredCAAndValidatesItsCertificate(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, buffer, e := w.(http.Hijacker).Hijack()
		if e != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		_, _ = buffer.WriteString("HTTP/1.1 200 OK\r\n\r\n")
		_ = buffer.Flush()
	}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	policy, e := New(Config{ProxyURL: server.URL})
	if e != nil {
		t.Fatal(e)
	}
	if connection, e := policy.Tunnel(t.Context(), "tcp", "8.8.8.8:443"); e == nil {
		_ = connection.Close()
		t.Fatal("untrusted proxy certificate")
	}
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	policy, e = New(Config{ProxyURL: server.URL, CAFile: writeFixtureFile(t, "ca.pem", ca)})
	if e != nil {
		t.Fatal(e)
	}
	connection, e := policy.Tunnel(t.Context(), "tcp", "8.8.8.8:443")
	if e != nil {
		t.Fatal(e)
	}
	_ = connection.Close()
	original := systemRoots
	systemRoots = func() (*x509.CertPool, error) { return nil, errors.New("system store unavailable") }
	defer func() { systemRoots = original }()
	if _, e = New(Config{CAFile: writeFixtureFile(t, "ca.pem", ca)}); e != nil {
		t.Fatal("configured roots unavailable without OS trust store", e)
	}
}
