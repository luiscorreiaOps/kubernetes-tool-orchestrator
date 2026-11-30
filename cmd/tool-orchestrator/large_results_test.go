package main

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func proxyFixture(t *testing.T) *adapters.ProxyExecutor {
	t.Helper()
	proxy, e := adapters.NewProxyExecutor(map[string]adapters.Target{"http": {Kind: "http", URL: "http://example.test"}})
	if e != nil {
		t.Fatal(e)
	}
	return proxy
}

func withPodIP(t *testing.T, value string) {
	t.Helper()
	old := podIP
	t.Cleanup(func() { podIP = old })
	podIP = func() string { return value }
}

func TestConfiguredLargeResultsDisabled(t *testing.T) {
	c := configFixture(t)
	if options, e := configuredLargeResults(c, proxyFixture(t)); options != nil || e != nil {
		t.Fatal("enabled without configuration", options, e)
	}
	c.LargeResults = &orchestrator.LargeResultsConfig{}
	if options, e := configuredLargeResults(c, &adapters.KubernetesCLI{}); options != nil || e != nil {
		t.Fatal("enabled for a CLI executor", options, e)
	}
}

func TestConfiguredLargeResultsLocal(t *testing.T) {
	c := configFixture(t)
	c.LargeResults = &orchestrator.LargeResultsConfig{InlineBytes: 8 << 10, MaxBytes: 1 << 20, PageBytes: 4 << 10, TTLSeconds: 60, TotalBytes: 64 << 20, ActorBytes: 8 << 20, Entries: 32}
	options, e := configuredLargeResults(c, proxyFixture(t))
	if e != nil || options.InlineBytes != 8<<10 || options.MaxBytes != 1<<20 || options.TTL != time.Minute || options.Self != "" || options.Peers != nil {
		t.Fatal(options, e)
	}
	c.LargeResults.MaxBytes = orchestrator.MaxLargeResultBytes + 1
	if _, e = configuredLargeResults(c, proxyFixture(t)); e == nil {
		t.Fatal("accepted max_bytes beyond the executor envelope")
	}
	if _, e = build(c); e == nil {
		t.Fatal("build accepted invalid large result configuration")
	}
}

func TestConfiguredLargeResultsPeers(t *testing.T) {
	c := configFixture(t)
	c.LargeResults = &orchestrator.LargeResultsConfig{PeerService: "orchestrator-peers.tools.svc.cluster.local"}
	t.Setenv("TOOL_ORCHESTRATOR_POD_IP", "10.9.8.7")
	if _, e := configuredLargeResults(c, proxyFixture(t)); e == nil || !strings.Contains(e.Error(), "peer_tls") {
		t.Fatal("accepted peer service without TLS", e)
	}
	c.LargeResults.PeerTLS = &orchestrator.PeerTLSFiles{}
	if options, e := configuredLargeResults(c, proxyFixture(t)); e != nil || options.Self != "10.9.8.7:8443" {
		t.Fatal("pod IP from the environment", options, e)
	}
	withPodIP(t, "")
	if _, e := configuredLargeResults(c, proxyFixture(t)); e == nil || !strings.Contains(e.Error(), "TOOL_ORCHESTRATOR_POD_IP") {
		t.Fatal("peer service accepted without a pod IP", e)
	}
	withPodIP(t, "10.1.2.3")
	c.LargeResults.PeerService = "Invalid_Service"
	if _, e := configuredLargeResults(c, proxyFixture(t)); e == nil {
		t.Fatal("accepted invalid peer service")
	}
	c.LargeResults.PeerService, c.LargeResults.PeerPort = "orchestrator-peers.tools.svc.cluster.local", 9090
	options, e := configuredLargeResults(c, proxyFixture(t))
	if e != nil || options.Self != "10.1.2.3:9090" || options.Peers == nil {
		t.Fatal(options, e)
	}
	c.LargeResults.PeerPort = 0
	if options, e = configuredLargeResults(c, proxyFixture(t)); e != nil || options.Self != "10.1.2.3:8443" {
		t.Fatal("default peer port", options, e)
	}
}

func TestBuildListsReadResultToolWhenEnabled(t *testing.T) {
	c := configFixture(t)
	c.LargeResults = &orchestrator.LargeResultsConfig{}
	handler, e := build(c)
	if e != nil {
		t.Fatal(e)
	}
	req := httptest.NewRequest("POST", "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	req.Header.Set("Authorization", "Bearer runtime-context-bound-token")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "tool_orchestrator_read_result") {
		t.Fatal(w.Code, w.Body.String())
	}
}
