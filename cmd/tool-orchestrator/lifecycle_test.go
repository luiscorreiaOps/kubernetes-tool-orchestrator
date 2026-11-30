package main

import (
	"context"
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestBackgroundServiceStopsAndJoinsWithHTTPServer(t *testing.T) {
	old := listenTCP
	t.Cleanup(func() { listenTCP = old })
	listenTCP = func(string, string) (net.Listener, error) { return failedListener{}, nil }
	started := 0
	server := &orchestrator.Server{Background: func(ctx context.Context) { started++; <-ctx.Done() }}
	if e := runService(t.Context(), ":0", server); e == nil {
		t.Fatal("listener failure hidden")
	}
	if started != 1 {
		t.Fatal("background service was not joined", started)
	}
	if e := runService(t.Context(), ":0", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})); e == nil {
		t.Fatal("listener failure hidden")
	}
}

func TestBackgroundOutlivesInFlightRequestsAtShutdown(t *testing.T) {
	old := listenTCP
	t.Cleanup(func() { listenTCP = old })
	bound := make(chan net.Listener, 1)
	listenTCP = func(network, address string) (net.Listener, error) {
		l, e := net.Listen(network, "127.0.0.1:0")
		bound <- l
		return l, e
	}
	entered, finished := make(chan struct{}), make(chan time.Time, 1)
	var stopped time.Time
	// The readiness probe stands in for any request still running at SIGTERM.
	server := &orchestrator.Server{Background: func(ctx context.Context) { <-ctx.Done(); stopped = time.Now() }, Ready: func() bool {
		close(entered)
		time.Sleep(100 * time.Millisecond)
		finished <- time.Now()
		return true
	}}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- runService(ctx, ":0", server) }()
	address := (<-bound).Addr().String()
	go func() {
		if response, e := http.Get("http://" + address + "/readyz"); e == nil {
			_ = response.Body.Close()
		}
	}()
	<-entered
	cancel()
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if request := <-finished; stopped.Before(request) {
		t.Fatal("background stopped before the in-flight request finished")
	}
}

func TestMaintenanceBootstrapEmitsOnlyStructuredMetadata(t *testing.T) {
	oldCLI, oldStdout := newCLI, os.Stdout
	t.Cleanup(func() { newCLI = oldCLI; os.Stdout = oldStdout })
	reader, writer, e := os.Pipe()
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = reader.Close() }()
	defer func() { _ = writer.Close() }()
	_ = reader.SetReadDeadline(time.Now().Add(time.Second))
	os.Stdout = writer
	fixture := &adapters.KubernetesCLI{API: "http://kubernetes.test", Token: func() (string, error) { return "test", nil }, Client: &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"items":[]}`))}, nil
	})}}
	newCLI = func(adapters.CLIConfig) (*adapters.KubernetesCLI, error) { return fixture, nil }
	config := configFixture(t)
	config.Mode = "cli-controller"
	config.CLI = raw(adapters.CLIConfig{})
	handler, e := build(config)
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { handler.(*orchestrator.Server).Background(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	fixture.Maintenance(adapters.MaintenanceEvent{Component: "cli-reconciler", Outcome: "stale_sessions_reclaimed", Reclaimed: 1})
	var event map[string]any
	if e = json.NewDecoder(reader).Decode(&event); e != nil {
		t.Fatal(e)
	}
	if event["component"] != "cli-reconciler" || event["resource_count"] != float64(1) {
		t.Fatal("unexpected maintenance audit", event)
	}
	for _, field := range []string{"arguments", "workspace", "credential", "stdout"} {
		if _, exists := event[field]; exists {
			t.Fatal("audit payload collected", field)
		}
	}
}
