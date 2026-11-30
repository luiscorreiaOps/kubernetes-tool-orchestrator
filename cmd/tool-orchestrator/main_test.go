package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func raw(v any) json.RawMessage { b, _ := json.Marshal(v); return b }
func configFixture(t *testing.T) orchestrator.ServiceConfig {
	t.Helper()
	t.Setenv("RUNTIME_TOKEN", "runtime-context-bound-token")
	subject := orchestrator.Subject{TenantID: "tenant-a", ActorID: "user-a", AgentID: "product-a", SessionID: "chat-a"}
	definition := orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo", Name: "echo", Description: "Echo input", Version: "1"}, Schema: raw(map[string]any{"type": "object"}), Target: "http", RemoteName: "echo", Effect: "read"}
	snapshot := adapters.Snapshot{Agents: []adapters.Agent{{TenantID: "tenant-a", ID: "product-a", Actors: []string{"user-a"}, Revision: "1", Bindings: []orchestrator.Binding{{ToolID: "echo", RemoteName: "echo"}}}}, Tools: []adapters.RegisteredTool{{TenantID: "tenant-a", Definition: definition}}}
	return orchestrator.ServiceConfig{Mode: "tool-api", Registry: raw(providerConfig{Kind: "memory", Snapshot: snapshot}), Auth: raw(providerConfig{Kind: "env", Identities: []adapters.Identity{{TokenEnv: "RUNTIME_TOKEN", Subject: subject}}}), Targets: raw(map[string]adapters.Target{"http": {Kind: "http", URL: "http://example.test"}})}
}
func TestBuildProviderFailures(t *testing.T) {
	tests := []func(*orchestrator.ServiceConfig){
		func(c *orchestrator.ServiceConfig) { c.Registry = json.RawMessage(`{`) }, func(c *orchestrator.ServiceConfig) { c.Registry = raw(providerConfig{Kind: "unknown"}) }, func(c *orchestrator.ServiceConfig) {
			c.Registry = raw(providerConfig{Kind: "memory", Snapshot: adapters.Snapshot{Agents: []adapters.Agent{{}}}})
		}, func(c *orchestrator.ServiceConfig) { c.Registry = raw(providerConfig{Kind: "http", Endpoint: "%"}) },
		func(c *orchestrator.ServiceConfig) { c.Auth = json.RawMessage(`{`) }, func(c *orchestrator.ServiceConfig) { c.Auth = raw(providerConfig{Kind: "unknown"}) }, func(c *orchestrator.ServiceConfig) { c.Auth = raw(providerConfig{Kind: "env"}) }, func(c *orchestrator.ServiceConfig) { c.Auth = raw(providerConfig{Kind: "http", Endpoint: "%"}) },
		func(c *orchestrator.ServiceConfig) { c.Credentials = json.RawMessage(`{`) }, func(c *orchestrator.ServiceConfig) { c.Credentials = raw(providerConfig{Kind: "unknown"}) }, func(c *orchestrator.ServiceConfig) {
			c.Credentials = raw(providerConfig{Kind: "http", Endpoint: "%"})
		},
		func(c *orchestrator.ServiceConfig) { c.Mode = "unknown" }, func(c *orchestrator.ServiceConfig) { c.Targets = json.RawMessage(`{`) }, func(c *orchestrator.ServiceConfig) {
			c.Targets = raw(map[string]adapters.Target{"x": {Kind: "bad", URL: "http://example.test"}})
		},
		func(c *orchestrator.ServiceConfig) { c.Mode = "cli-controller"; c.CLI = json.RawMessage(`{`) }, func(c *orchestrator.ServiceConfig) { c.Mode = "cli-controller"; c.CLI = raw(adapters.CLIConfig{}) }, func(c *orchestrator.ServiceConfig) { c.Concurrency = 2; c.QueueSize = 1 },
		func(c *orchestrator.ServiceConfig) {
			c.RateLimits = &orchestrator.RateLimitConfig{RequestsPerSecond: orchestrator.MaxActorRequestsPerSecond + 1}
		},
		// result_reveal can never reveal credentials: startup fails.
		func(c *orchestrator.ServiceConfig) { c.ResultReveal = map[string][]string{"echo": {"token"}} },
		func(c *orchestrator.ServiceConfig) { c.Environment = "Production env" },
	}
	for i, change := range tests {
		c := configFixture(t)
		change(&c)
		if _, e := build(c); e == nil {
			t.Fatal("accepted invalid bootstrap", i)
		}
	}
}

// The service environment reaches every HTTP integration it builds.
func TestBuildSendsTheEnvironmentToIntegrations(t *testing.T) {
	t.Setenv("REMOTE_TOKEN", "service-credential")
	seen := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get("X-KTO-Environment")
		_ = json.NewEncoder(w).Encode(orchestrator.AgentBindings{Revision: "1"})
	}))
	defer server.Close()
	c := configFixture(t)
	c.Environment = "hml"
	c.Registry = raw(providerConfig{Kind: "http", Endpoint: server.URL, TokenEnv: "REMOTE_TOKEN"})
	if _, e := build(c); e != nil {
		t.Fatal(e)
	}
	registry, _, _, e := configuredRegistry(c.Registry, nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = registry.Bindings(t.Context(), orchestrator.Subject{TenantID: "t", ActorID: "a", AgentID: "g", SessionID: "s"}); e != nil {
		t.Fatal(e)
	}
	if got := <-seen; got != "hml" {
		t.Fatal("environment header", got)
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestBuildModesAndMetadataAudit(t *testing.T) {
	for _, kind := range []string{"env", "http"} {
		c := configFixture(t)
		c.Credentials = raw(providerConfig{Kind: kind, Endpoint: "http://example.test"})
		if _, e := build(c); e != nil {
			t.Fatal(e)
		}
	}
	c := configFixture(t)
	c.Registry = raw(providerConfig{Kind: "http", Endpoint: "http://registry.test"})
	c.Auth = raw(providerConfig{Kind: "http", Endpoint: "http://identity.test"})
	if _, e := build(c); e != nil {
		t.Fatal(e)
	}
	old := newCLI
	t.Cleanup(func() { newCLI = old })
	fake := &adapters.KubernetesCLI{Config: adapters.CLIConfig{Namespace: "sessions", ServiceAccount: "session", MaxPodsPerUser: 1, Skills: map[string]adapters.Skill{"echo": {Commands: []string{"echo"}, TimeoutSeconds: 3, MemoryMi: 64, CPUMilli: 100, DiskMi: 8}}}, API: "http://kubernetes.test", Token: func() (string, error) { return "token", nil }, Client: &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		status := 200
		body := `{"metadata":{"uid":"fixture-pod-uid"}}`
		if r.Method == "POST" {
			status = 201
		}
		if r.Method == "GET" {
			body = `{"metadata":{"uid":"fixture-pod-uid"},"status":{"containerStatuses":[{"state":{"terminated":{"exitCode":0,"message":"{\"stdout\":\"ok\",\"stderr\":\"\",\"exit_code\":0}"}}}]}}`
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}}
	newCLI = func(adapters.CLIConfig) (*adapters.KubernetesCLI, error) { return fake, nil }
	c = configFixture(t)
	c.Mode = "cli-controller"
	c.CLI = raw(adapters.CLIConfig{})
	var registry providerConfig
	if e := json.Unmarshal(c.Registry, &registry); e != nil {
		t.Fatal(e)
	}
	registry.Snapshot.Tools[0].Definition.Target = "cli"
	c.Registry = raw(registry)

	handler, e := build(c)
	if e != nil {
		t.Fatal(e)
	}
	req := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(`{"tool_id":"echo","version":"1","arguments":{"argv":["echo"]}}`))
	req.Header.Set("Authorization", "Bearer runtime-context-bound-token")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
}

type failedListener struct{}

func (failedListener) Accept() (net.Conn, error) { return nil, errors.New("listener failed") }
func (failedListener) Close() error              { return nil }
func (failedListener) Addr() net.Addr            { return &net.TCPAddr{} }
func TestServeLifecycle(t *testing.T) {
	original := listenTCP
	t.Cleanup(func() { listenTCP = original })
	listenTCP = func(string, string) (net.Listener, error) { return nil, errors.New("bind denied") }
	if e := serve(t.Context(), "", http.NotFoundHandler()); e == nil {
		t.Fatal("bind failure")
	}
	listenTCP = func(string, string) (net.Listener, error) { return failedListener{}, nil }
	if e := serve(t.Context(), "", http.NotFoundHandler()); e == nil {
		t.Fatal("listener failure")
	}
	listenTCP = func(string, string) (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if e := serve(ctx, "", http.NotFoundHandler()); e != nil {
		t.Fatal(e)
	}
}
func TestRunAndMain(t *testing.T) {
	if e := run(t.Context(), nil); e == nil {
		t.Fatal("usage")
	}
	originalRead, originalListen, originalExit, originalArgs := readConfig, listenTCP, exitProcess, os.Args
	t.Cleanup(func() {
		readConfig = originalRead
		listenTCP = originalListen
		exitProcess = originalExit
		os.Args = originalArgs
	})
	readConfig = func(string) ([]byte, error) { return nil, errors.New("missing") }
	if e := run(t.Context(), []string{"config"}); e == nil {
		t.Fatal("read")
	}
	readConfig = func(string) ([]byte, error) { return []byte(`{`), nil }
	if e := run(t.Context(), []string{"config"}); e == nil {
		t.Fatal("JSON")
	}
	readConfig = func(string) ([]byte, error) { return []byte(`{}`), nil }
	if e := run(t.Context(), []string{"config"}); e == nil {
		t.Fatal("bootstrap")
	}
	config := configFixture(t)
	readConfig = func(string) ([]byte, error) { return json.Marshal(config) }
	listenTCP = func(string, string) (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if e := run(ctx, []string{"config"}); e != nil {
		t.Fatal(e)
	}
	os.Args = []string{"tool-orchestrator"}
	exit := -1
	exitProcess = func(code int) { exit = code }
	main()
	if exit != 1 {
		t.Fatal(exit)
	}
}
