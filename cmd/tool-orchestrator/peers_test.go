package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const testPeerService = "kto-peers.tools.svc.cluster.local"

func peerTLSFixture(t *testing.T) *orchestrator.PeerTLSFiles {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{testPeerService},
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		NotBefore:   now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, kind string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	certFile := write("cert.pem", "CERTIFICATE", der)
	return &orchestrator.PeerTLSFiles{CAFile: certFile, CertFile: certFile, KeyFile: write("key.pem", "PRIVATE KEY", keyDER)}
}

func TestPeerListenerRequiresMutualTLS(t *testing.T) {
	t.Setenv("TOOL_ORCHESTRATOR_POD_IP", "127.0.0.1")
	config := configFixture(t)
	config.LargeResults = &orchestrator.LargeResultsConfig{PeerService: testPeerService, PeerTLS: peerTLSFixture(t)}
	h, err := build(config)
	if err != nil {
		t.Fatal(err)
	}
	p := h.(*peerHandler)
	defer p.Core.Close()
	peer := httptest.NewUnstartedServer(http.HandlerFunc(p.servePeer))
	peer.TLS = p.config
	peer.StartTLS()
	defer peer.Close()
	ctx := t.Context()
	request := func(client *http.Client, path string, token string) (int, error) {
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, peer.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", token)
		response, err := client.Do(r)
		if err != nil {
			return 0, err
		}
		defer func() { _ = response.Body.Close() }()
		return response.StatusCode, nil
	}
	if status, err := request(p.PeerClient, "/v1/pulse", "Bearer runtime-context-bound-token"); err != nil || status != http.StatusNotFound {
		t.Fatal(status, err)
	}
	if status, err := request(p.PeerClient, "/v1/pulse", ""); err != nil || status != http.StatusUnauthorized {
		t.Fatal(status, err)
	}
	if status, err := request(p.PeerClient, "/healthz", ""); err != nil || status != http.StatusNotFound {
		t.Fatal(status, err)
	}
	tls := p.PeerClient.Transport.(*http.Transport).TLSClientConfig.Clone()
	tls.Certificates = nil
	if status, err := request(orchestrator.NewPeerClient(tls), "/v1/pulse", "Bearer runtime-context-bound-token"); err == nil {
		t.Fatal("peer accepted a client without a certificate", status)
	}
}

func TestPeerTLSConfigurationRejectsInvalidFiles(t *testing.T) {
	t.Setenv("TOOL_ORCHESTRATOR_POD_IP", "127.0.0.1")
	config := configFixture(t)
	files := peerTLSFixture(t)
	config.LargeResults = &orchestrator.LargeResultsConfig{PeerService: testPeerService}
	for _, test := range []orchestrator.PeerTLSFiles{
		{}, {CAFile: files.KeyFile, CertFile: files.CertFile, KeyFile: files.KeyFile},
		{CAFile: files.CAFile, CertFile: files.CertFile, KeyFile: files.CertFile},
	} {
		config.LargeResults.PeerTLS = &test
		if _, err := build(config); err == nil {
			t.Fatal("accepted invalid peer TLS")
		}
	}
	config.LargeResults.PeerTLS = files
	config.LargeResults.PeerService = "unrelated.tools.svc"
	if _, err := build(config); err == nil {
		t.Fatal("accepted the wrong peer DNS identity")
	}
}

func TestPeerServiceStartsAndClosesWithAPI(t *testing.T) {
	t.Setenv("TOOL_ORCHESTRATOR_POD_IP", "127.0.0.1")
	config := configFixture(t)
	config.LargeResults = &orchestrator.LargeResultsConfig{PeerService: testPeerService, PeerTLS: peerTLSFixture(t)}
	h, err := build(config)
	if err != nil {
		t.Fatal(err)
	}
	original := listenTCP
	t.Cleanup(func() { listenTCP = original })
	listenTCP = func(string, string) (net.Listener, error) { return nil, errors.New("peer bind failed") }
	if err = runService(t.Context(), ":8080", h); err == nil {
		t.Fatal("accepted a failed peer listener")
	}

	h, err = build(config)
	if err != nil {
		t.Fatal(err)
	}
	listenTCP = original
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = runService(ctx, "127.0.0.1:0", h); err != nil {
		t.Fatal(err)
	}
}
