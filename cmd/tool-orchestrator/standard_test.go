package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/standard"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func standardsBlock(t *testing.T, url string) json.RawMessage {
	return raw(standard.Config{ValidatorURL: url, ServiceTokenFile: privateFile(t, "standard-token", strings.Repeat("v", 40)), Profiles: map[string]standard.Profile{
		"frontend": {Checks: []string{"eslint"}, Mode: standard.ModeEnforce, Enforce: []standard.Guard{{ToolID: "echo", PathPointer: "/path", ContentPointer: "/content"}}},
	}})
}

// A guarded tool runs only once its content passes the enforced profile; the
// model gets the violations to fix, and the tool never sees rejected content.
func TestEnforcedStandardEndToEnd(t *testing.T) {
	validator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get(standard.TokenHeader) != strings.Repeat("v", 40) {
			w.WriteHeader(401)
			return
		}
		if strings.Contains(string(body), "var ") {
			_, _ = io.WriteString(w, `{"violations":[{"file":"src/a.js","line":1,"check":"eslint","rule":"no-var","severity":"error","message":"Unexpected var, use let or const instead."}]}`)
			return
		}
		_, _ = io.WriteString(w, `{"violations":[]}`)
	}))
	defer validator.Close()
	var executed atomic.Int32
	tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		executed.Add(1)
		_, _ = io.WriteString(w, `{"written":true}`)
	}))
	defer tool.Close()
	c := configFixture(t)
	c.Targets = raw(map[string]adapters.Target{"http": {Kind: "http", URL: tool.URL}})
	c.Standards = standardsBlock(t, validator.URL)
	_, api := startService(t, c)
	status, body := call(t, api.URL, "/v1/execute", `{"tool_id":"echo","version":"1","arguments":{"path":"src/a.js","content":"var a = 1;"}}`, nil)
	if status != 403 || !strings.Contains(body, "no-var") || executed.Load() != 0 {
		t.Fatal(status, body)
	}
	status, body = call(t, api.URL, "/v1/execute", `{"tool_id":"echo","version":"1","arguments":{"path":"src/a.js","content":"const a = 1;"}}`, nil)
	if status != 200 || executed.Load() != 1 {
		t.Fatal(status, body)
	}
	status, body = call(t, api.URL, "/v1/get-standard", `{"profile":"frontend","files":[{"path":"src/a.js","content":"var a = 1;"}]}`, nil)
	if status != 200 || !strings.Contains(body, `"passed":false`) || !strings.Contains(body, `"mode":"enforce"`) {
		t.Fatal(status, body)
	}
}

func TestConfiguredStandardsValidation(t *testing.T) {
	c := configFixture(t)
	if s, e := configuredStandards(c); s != nil || e != nil {
		t.Fatal("enabled without configuration")
	}
	if _, ok := standardTarget(c); ok {
		t.Fatal("target without configuration")
	}
	c.Standards = standardsBlock(t, "http://validator:8080")
	if s, e := configuredStandards(c); s == nil || e != nil {
		t.Fatal(e)
	}
	failures := map[string]func(*orchestrator.ServiceConfig){
		"mode": func(c *orchestrator.ServiceConfig) { c.Mode = "cli-controller" },
		"json": func(c *orchestrator.ServiceConfig) { c.Standards = json.RawMessage(`{"unknown":1}`) },
		"token": func(c *orchestrator.ServiceConfig) {
			c.Standards = raw(standard.Config{ValidatorURL: "http://v", ServiceTokenFile: privateFile(t, "short", "abc")})
		},
		"profile": func(c *orchestrator.ServiceConfig) {
			c.Standards = raw(standard.Config{ValidatorURL: "http://v", ServiceTokenFile: privateFile(t, "ok", strings.Repeat("v", 40))})
		},
	}
	for name, change := range failures {
		bad := configFixture(t)
		bad.Standards = standardsBlock(t, "http://validator:8080")
		change(&bad)
		if _, e := configuredStandards(bad); e == nil {
			t.Fatal(name)
		}
		if _, e := build(bad); e == nil {
			t.Fatal("build accepted", name)
		}
	}
	c.Pulse = &pulse.Config{Enabled: true, AutoTargets: true}
	registry, e := configuredPulse(c)
	if e != nil {
		t.Fatal(e)
	}
	view, _ := registry.Local("")
	found := false
	for _, r := range view.Resources {
		found = found || r.ID == "target:"+orchestrator.StandardTargetAlias
	}
	if !found {
		t.Fatal("no Pulse resource for GetStandard")
	}
}
