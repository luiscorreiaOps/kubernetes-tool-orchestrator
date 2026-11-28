package main

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestShutdownCancelsRequestsAndWaitsForTheirCleanup(t *testing.T) {
	listener, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	original := listenTCP
	t.Cleanup(func() { listenTCP = original })
	listenTCP = func(string, string) (net.Listener, error) { return listener, nil }
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(canceled)
		<-release
		w.WriteHeader(503)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, "unused", handler) }()
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		response, e := http.Get("http://" + listener.Addr().String())
		if e == nil {
			_ = response.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("request did not start")
	}
	cancel()
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("request did not inherit shutdown cancellation")
	}
	select {
	case e := <-done:
		t.Fatal("server returned before request cleanup", e)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case e = <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not complete")
	}
	<-clientDone
}
