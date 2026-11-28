package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestSlowTargetCannotTakeAnotherTargetsCapacity(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		_, _ = w.Write([]byte(`{"slow":true}`))
	}))
	defer slow.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"healthy":true}`)) }))
	defer healthy.Close()
	x, e := NewProxyExecutor(map[string]Target{"slow": {Kind: "http", URL: slow.URL, Concurrency: 1}, "healthy": {Kind: "http", URL: healthy.URL, Concurrency: 1}})
	if e != nil {
		t.Fatal(e)
	}
	d := testSnapshot().Tools[0].Definition
	d.Target = "slow"
	done := make(chan error, 1)
	go func() { _, e := x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), ""); done <- e }()
	<-started
	if _, e = x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), ""); orchestrator.Code(e) != "overloaded" {
		t.Fatal("saturated destination was not bounded", e)
	}
	d.Target = "healthy"
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, e = x.Execute(ctx, testSubject, d, json.RawMessage(`{}`), ""); e != nil {
		t.Fatal("slow target blocked healthy target", e)
	}
	close(release)
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	if len(x.slots["slow"]) != 0 {
		t.Fatal("target reservation leaked")
	}
}

func TestTargetConcurrencyCannotBeUnbounded(t *testing.T) {
	for _, concurrency := range []int{-1, 17} {
		if _, e := NewProxyExecutor(map[string]Target{"worker": {Kind: "http", URL: "http://example.test", Concurrency: concurrency}}); e == nil {
			t.Fatal("unbounded target accepted")
		}
	}
}
