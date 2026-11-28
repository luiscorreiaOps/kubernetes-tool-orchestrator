package adapters

import (
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Two full bursts must reuse connections instead of repeating DNS/TLS setup.
// The total idle and active budgets remain unchanged.
func TestPrivateTransportReusesBoundedConcurrentConnections(t *testing.T) {
	const count = orchestrator.MaxHTTPRequests
	entered := make(chan struct{}, count)
	release := make(chan struct{})
	defer close(release)
	var connections atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		_, _ = io.WriteString(w, "ok")
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	client := &http.Client{Transport: boundedTransport(), Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	for range 2 {
		runBoundedBurst(t, client, server.URL, count, entered, release)
	}
	if got := connections.Load(); got != count {
		t.Fatalf("connection churn across bounded bursts: got %d, want %d", got, count)
	}
}

// runBoundedBurst sends count concurrent requests, waits until all of them
// reached the server, and then releases them together.
func runBoundedBurst(t *testing.T, client *http.Client, target string, count int, entered <-chan struct{}, release chan<- struct{}) {
	t.Helper()
	var requests sync.WaitGroup
	for range count {
		requests.Go(func() { fetchAndDiscard(t, client, target) })
	}
	for range count {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("bounded request burst did not arrive")
		}
	}
	// Unbuffered sends keep the next burst blocked until all requests arrive.
	for range count {
		release <- struct{}{}
	}
	requests.Wait()
}

func fetchAndDiscard(t *testing.T, client *http.Client, target string) {
	response, err := client.Get(target)
	if err != nil {
		t.Error(err)
		return
	}
	defer func() { _ = response.Body.Close() }()
	_, err = io.Copy(io.Discard, response.Body)
	if err != nil {
		t.Error(err)
	}
}
