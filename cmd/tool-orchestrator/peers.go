package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

type peerHandler struct {
	*orchestrator.Server
	port   int
	config *tls.Config
}

func peerPort(c *orchestrator.LargeResultsConfig) int { return cmp.Or(c.PeerPort, 8443) }

func configurePeerHandler(c *orchestrator.LargeResultsConfig, server *orchestrator.Server) (*peerHandler, error) {
	certificate, roots, err := readPeerTLS(c.PeerTLS)
	if err != nil {
		server.Core.Close()
		return nil, err
	}
	if err = certificate.Leaf.VerifyHostname(c.PeerService); err != nil {
		server.Core.Close()
		return nil, fmt.Errorf("peer certificate must identify the peer service")
	}
	shared := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certificate}}
	client := shared.Clone()
	client.ServerName, client.RootCAs = c.PeerService, roots
	server.PeerClient = orchestrator.NewPeerClient(client)
	shared.ClientAuth, shared.ClientCAs = tls.RequireAndVerifyClientCert, roots
	shared.VerifyConnection = func(state tls.ConnectionState) error {
		return state.PeerCertificates[0].VerifyHostname(c.PeerService)
	}
	return &peerHandler{Server: server, port: peerPort(c), config: shared}, nil
}

func readPeerTLS(files *orchestrator.PeerTLSFiles) (tls.Certificate, *x509.CertPool, error) {
	const maxTLSFile = 64 << 10
	ca, caErr := boundedFile(files.CAFile, maxTLSFile)
	cert, certErr := boundedFile(files.CertFile, maxTLSFile)
	key, keyErr := boundedFile(files.KeyFile, maxTLSFile)
	defer clear(key)
	if caErr != nil || certErr != nil || keyErr != nil {
		return tls.Certificate{}, nil, fmt.Errorf("cannot read peer TLS files")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return tls.Certificate{}, nil, fmt.Errorf("invalid peer CA")
	}
	certificate, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("invalid peer certificate or key")
	}
	return certificate, roots, nil
}

func (p *peerHandler) serve(ctx context.Context, address string) error {
	listener, err := listenTCP("tcp", net.JoinHostPort("", strconv.Itoa(p.port)))
	if err != nil {
		return err
	}
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	defer p.PeerClient.CloseIdleConnections()
	peerDone := make(chan error, 1)
	go func() {
		peerDone <- serveListener(work, listener, http.HandlerFunc(p.servePeer), p.config)
		cancel()
	}()
	err = serve(work, address, p.Server)
	cancel()
	return errors.Join(err, <-peerDone)
}

func (p *peerHandler) servePeer(w http.ResponseWriter, r *http.Request) {
	if (r.Method == http.MethodGet && r.URL.Path == "/v1/pulse") ||
		(r.Method == http.MethodPost && (r.URL.Path == "/v1/results/read" || r.URL.Path == "/v1/secrets/redeem")) {
		p.ServeHTTP(w, orchestrator.FromPeerListener(r))
		return
	}
	http.NotFound(w, r)
}
