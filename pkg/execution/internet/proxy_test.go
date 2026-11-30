package internet

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func corporateCertificate(t *testing.T) (tls.Certificate, []byte) {
	t.Helper()
	key, e := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Corporate test CA"}, DNSNames: []string{corporateTargetHost}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, e := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if e != nil {
		t.Fatal(e)
	}
	keyDER, e := x509.MarshalPKCS8PrivateKey(key)
	if e != nil {
		t.Fatal(e)
	}
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	cert, e := tls.X509KeyPair(ca, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	if e != nil {
		t.Fatal(e)
	}
	return cert, ca
}

const (
	corporateTargetHost = "public.example.com"
	corporateTargetURL  = "https://" + corporateTargetHost + "/docs"
	corporateProxyAuth  = "Basic dXNlcjpwYXNz"
	publicTestAddress   = "8.8.8.8"
)

func corporateHandler(t *testing.T, certificate tls.Certificate, requests *atomic.Int32) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != "CONNECT" || r.Host != publicTestAddress+":443" || r.Header.Get("Proxy-Authorization") != corporateProxyAuth || r.Header.Get("Authorization") != "" {
			t.Error("CONNECT destination/authentication boundary failed")
			w.WriteHeader(403)
			return
		}
		connection, buffer, e := w.(http.Hijacker).Hijack()
		if e != nil {
			t.Error(e)
			return
		}
		defer func() { _ = connection.Close() }()
		if _, e = buffer.WriteString("HTTP/1.1 200 Connection established\r\n\r\n"); e != nil {
			return
		}
		if buffer.Flush() != nil {
			return
		}
		serveCorporateTarget(t, connection, certificate)
	}
}

// serveCorporateTarget plays the public HTTPS site behind an established
// CONNECT tunnel and checks that no proxy or runtime credential reaches it.
func serveCorporateTarget(t *testing.T, connection net.Conn, certificate tls.Certificate) {
	secured := tls.Server(connection, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}})
	if e := secured.HandshakeContext(t.Context()); e != nil {
		t.Error("target TLS handshake failed")
		return
	}
	request, e := http.ReadRequest(bufio.NewReader(secured))
	if e != nil {
		t.Error(e)
		return
	}
	if request.Host != corporateTargetHost || secured.ConnectionState().ServerName != corporateTargetHost || request.Header.Get("Proxy-Authorization") != "" || request.Header.Get("Authorization") != "" || request.Header.Get("X-Runtime-Authorization") != "" {
		t.Error("proxy credential or runtime identity reached public request")
	}
	body := "<main>Useful content through the configured corporate proxy</main>"
	_, _ = fmt.Fprintf(secured, "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(body), body)
}

// startCorporateProxy starts the CONNECT proxy, over TLS when secure, and
// returns it with the CA bundle that trusts both the proxy and the target.
func startCorporateProxy(t *testing.T, secure bool, requests *atomic.Int32) (*httptest.Server, []byte) {
	t.Helper()
	certificate, ca := corporateCertificate(t)
	server := httptest.NewUnstartedServer(corporateHandler(t, certificate, requests))
	if !secure {
		server.Start()
		return server, ca
	}
	server.StartTLS()
	return server, append(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})...)
}

func writeTestFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if e := os.WriteFile(path, data, 0600); e != nil {
		t.Fatal(e)
	}
}

func resolveTo(network *publicTransport, address string) {
	network.lookup = func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr(address)}, nil
	}
}

func TestPublicFetchWorksThroughCorporateHTTPAndHTTPSProxies(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run(fmt.Sprint("tls-proxy-", secure), func(t *testing.T) { checkCorporateProxyFetch(t, secure) })
	}
}

// checkCorporateProxyFetch fetches through a CONNECT proxy and proves that a
// non-public DNS answer and an invalid proxy credential both fail closed
// without reaching the proxy again.
func checkCorporateProxyFetch(t *testing.T, secure bool) {
	var requests atomic.Int32
	server, ca := startCorporateProxy(t, secure, &requests)
	defer server.Close()
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	writeTestFile(t, caPath, ca)
	authPath := filepath.Join(t.TempDir(), "proxy-auth")
	writeTestFile(t, authPath, []byte(corporateProxyAuth))
	client, network, _, e := newConfiguredPublicClient(egress.Config{ProxyURL: server.URL, CAFile: caPath, AuthorizationFile: authPath, AllowPlaintextProxy: !secure, BypassHosts: []string{corporateTargetHost}})
	if e != nil {
		t.Fatal(e)
	}
	defer client.CloseIdleConnections()
	resolveTo(network, publicTestAddress)
	ctx, e := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), "Bearer original-runtime-proof-fixture")
	if e != nil {
		t.Fatal(e)
	}
	doc, e := (&fetcher{client: client}).fetch(ctx, corporateTargetURL)
	if e != nil || doc.Text != "Useful content through the configured corporate proxy" || requests.Load() != 1 {
		t.Fatal(doc, e, requests.Load())
	}
	resolveTo(network, "169.254.169.254")
	if _, e = (&fetcher{client: client}).fetch(ctx, corporateTargetURL); e == nil || requests.Load() != 1 {
		t.Fatal("proxy bypassed metadata-address denial", e)
	}
	resolveTo(network, publicTestAddress)
	writeTestFile(t, authPath, []byte("invalid proxy credential"))
	if _, e = (&fetcher{client: client}).fetch(ctx, corporateTargetURL); orchestrator.Code(e) != "forbidden" || requests.Load() != 1 {
		t.Fatal("invalid proxy credential did not fail closed", e)
	}
}

func TestPublicConnectionCapRemainsBoundedAcrossHostsAndCancellation(t *testing.T) {
	_, network := newPublicClient()
	network.slots = make(chan struct{}, 1)
	resolveTo(network, publicTestAddress)
	left, right := net.Pipe()
	defer func() { _ = right.Close() }()
	network.dial = func(context.Context, string, string) (net.Conn, error) { return left, nil }
	connection, e := network.connect(t.Context(), "tcp", corporateTargetHost+":443")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = network.connect(t.Context(), "tcp", "other.example.com:443"); orchestrator.Code(e) != "overloaded" {
		t.Fatal("global connection limit bypassed", e)
	}
	_ = connection.Close()
	_ = connection.Close()
	if len(network.slots) != 0 {
		t.Fatal("connection capacity leaked")
	}
	network.dial = func(context.Context, string, string) (net.Conn, error) {
		return nil, &egress.Error{Reason: "proxy_unavailable"}
	}
	if _, e = network.connect(t.Context(), "tcp", corporateTargetHost+":443"); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
}

func TestInvalidCorporateProxyCannotEnableInternetWorker(t *testing.T) {
	x, source, _ := newFixture(t)
	config := x.config
	config.Outbound = egress.Config{ProxyURL: "http://proxy.example"}
	if _, e := New(config, source, x.guard, nil); e == nil {
		t.Fatal("plaintext proxy enabled without explicit configuration")
	}
	if _, _, _, e := newConfiguredPublicClient(egress.Config{CAFile: "/does-not-exist"}); e == nil {
		t.Fatal("missing corporate roots")
	}
}

func TestProxyAuthorizationDenialNeverTriggersPaidFallback(t *testing.T) {
	x, source, _ := newFixture(t)
	source.chain[0].Policy.BraveFallback = true
	x.providers.searxngURL = "https://search.example.com"
	x.providers.searxng.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		return nil, &egress.Error{Reason: "proxy_authentication_required", Denied: true}
	})
	x.providers.brave.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		t.Error("proxy authorization denial triggered fallback")
		return nil, &egress.Error{Reason: "unexpected", Denied: true}
	})
	if _, e := callInternet(t, x, "web_search", map[string]string{"query": "documentation"}); orchestrator.Code(e) != "forbidden" {
		t.Fatal(e)
	}
}
