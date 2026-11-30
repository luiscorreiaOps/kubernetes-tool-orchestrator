package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/catalog/toolflags"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func flagsDirectory(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}
func TestToolFlagsConfigurationRejectsAmbiguityBeforeUse(t *testing.T) {
	dir := flagsDirectory(t)
	base := toolFlagsConfig{Kind: "file", Directory: dir, Environment: "development", RequiredTools: []string{"echo"}}
	invalid := []json.RawMessage{raw(map[string]any{"kind": "file", "environment": "development", "unexpected": true}), json.RawMessage(`{`), json.RawMessage(strings.Repeat(" ", 65537))}
	for _, change := range []func(*toolFlagsConfig){
		func(c *toolFlagsConfig) { c.Environment = "" }, func(c *toolFlagsConfig) { c.RequiredTools = []string{""} }, func(c *toolFlagsConfig) { c.RequiredTools = []string{"echo", "echo"} }, func(c *toolFlagsConfig) { c.RequiredTools = make([]string, orchestrator.MaxTools+1) },
		func(c *toolFlagsConfig) { c.Kind = "unknown" }, func(c *toolFlagsConfig) { c.Endpoint = "http://service.test" }, func(c *toolFlagsConfig) { c.RefreshMS = 2000 }, func(c *toolFlagsConfig) { c.Directory = filepath.Join(dir, "absent") },
		func(c *toolFlagsConfig) { c.Kind = "http"; c.TokenEnv = "SERVICE_PROOF" },
		func(c *toolFlagsConfig) { c.Kind = "http"; c.Directory = "" },
		func(c *toolFlagsConfig) {
			c.Kind = "http"
			c.Directory = ""
			c.TokenEnv = "SERVICE_PROOF"
			c.TokenFile = "/proof"
		},
		func(c *toolFlagsConfig) {
			c.Kind = "http"
			c.Directory = ""
			c.TokenEnv = "SERVICE_PROOF"
			c.Endpoint = "%"
		},
	} {
		config := base
		change(&config)
		invalid = append(invalid, raw(config))
	}
	for _, data := range invalid {
		config := configFixture(t)
		config.ToolFlags = data
		if api, err := build(config); err == nil {
			api.(*orchestrator.Server).Core.Close()
			t.Fatal("invalid tool flags accepted", string(data)[:min(len(data), 120)])
		}
	}
	config := configFixture(t)
	config.ToolFlags = raw(base)
	config.Concurrency = 2
	config.QueueSize = 1
	if _, err := build(config); err == nil {
		t.Fatal("invalid core accepted after flag source opened")
	}
}
func TestFileToolFlagsAreLiveAndAdministrationIsNotAnAgentRoute(t *testing.T) {
	var dispatched atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { dispatched.Add(1); _, _ = w.Write([]byte(`{"ok":true}`)) }))
	defer target.Close()
	dir := flagsDirectory(t)
	p := toolflags.Policy{Flags: []toolflags.Flag{{TenantID: "tenant-a", ToolID: "echo", Enabled: true, Rules: []toolflags.Rule{{Seed: "release", RolloutBasisPoints: 10000}}}}}
	first, err := toolflags.Apply(t.Context(), dir, toolflags.Update{ExpectedRevision: "initial", Reason: "reviewed release", Policy: &p})
	if err != nil {
		t.Fatal(err)
	}
	config := configFixture(t)
	config.Targets = raw(map[string]adapters.Target{"http": {Kind: "http", URL: target.URL}})
	config.ToolFlags = raw(toolFlagsConfig{Kind: "file", Directory: dir, Environment: "development", RefreshMS: 50, RequiredTools: []string{"echo"}})
	api, err := build(config)
	if err != nil {
		t.Fatal(err)
	}
	defer api.(*orchestrator.Server).Core.Close()
	request := func(path, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest("POST", path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer runtime-context-bound-token")
		response := httptest.NewRecorder()
		api.ServeHTTP(response, req)
		return response
	}
	body := `{"tool_id":"echo","version":"1","arguments":{}}`
	if response := request("/v1/execute", body); response.Code != 200 {
		t.Fatal(response.Code, response.Body.String())
	}
	if response := request("/v1/tool-flags/apply", `{}`); response.Code != 404 {
		t.Fatal("agent can reach flag administration", response.Code)
	}
	p.Flags[0].EmergencyDisabled = true
	if _, err = toolflags.Apply(t.Context(), dir, toolflags.Update{ExpectedRevision: first.Revision, Reason: "reviewed stop", Policy: &p}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if response := request("/v1/execute", body); response.Code != 403 || dispatched.Load() != 1 {
		t.Fatal(response.Code, response.Body.String(), dispatched.Load())
	}
	response := request("/v1/search", `{"query":"echo"}`)
	if response.Code != 200 || strings.Contains(response.Body.String(), `"tool_id":"echo"`) {
		t.Fatal(response.Code, response.Body.String())
	}
	if err = os.Remove(filepath.Join(dir, "tool-flags.json")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if response := request("/v1/execute", body); response.Code != 503 {
		t.Fatal("expired snapshot allowed", response.Code)
	}
}
func TestHTTPToolFlagsKeepExplicitProviderConfiguration(t *testing.T) {
	t.Setenv("TOOL_FLAGS_SERVICE_PROOF", "fixture-service-proof")
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Runtime-Authorization") == "" {
			t.Error("missing original proof")
		}
		_ = json.NewEncoder(w).Encode(orchestrator.ToolFlagDecision{Managed: true, Allowed: false, Revision: "stopped", ExpiresAt: time.Now().Add(time.Second)})
	}))
	defer source.Close()
	config := configFixture(t)
	config.ToolFlags = raw(toolFlagsConfig{Kind: "http", Environment: "development", Endpoint: source.URL, TokenEnv: "TOOL_FLAGS_SERVICE_PROOF", RequiredTools: []string{"echo"}})
	api, err := build(config)
	if err != nil {
		t.Fatal(err)
	}
	defer api.(*orchestrator.Server).Core.Close()
	request := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(`{"tool_id":"echo","version":"1","arguments":{}}`))
	request.Header.Set("Authorization", "Bearer runtime-context-bound-token")
	response := httptest.NewRecorder()
	api.ServeHTTP(response, request)
	if response.Code != 403 {
		t.Fatal(response.Code, response.Body.String())
	}
	// Default refresh is bounded; absence is not interpreted as disabled flags.
	dir := flagsDirectory(t)
	config.ToolFlags = raw(toolFlagsConfig{Kind: "file", Environment: "development", Directory: dir})
	flags, required, err := configuredToolFlags(config)
	if err != nil || len(required) != 0 {
		t.Fatal(err)
	}
	flags.(interface{ Close() }).Close()
}
