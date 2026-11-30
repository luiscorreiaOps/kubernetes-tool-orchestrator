package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func TestConfiguredPulse(t *testing.T) {
	c := configFixture(t)
	if registry, e := configuredPulse(c); registry != nil || e != nil {
		t.Fatal("enabled without configuration", e)
	}
	c.Pulse = &pulse.Config{Enabled: true, AutoTargets: true}
	registry, e := configuredPulse(c)
	if e != nil {
		t.Fatal(e)
	}
	view, _ := registry.Local("")
	if view.Resources[0].ID != "target:http" || view.Resources[0].Kind != pulse.KindHTTP {
		t.Fatal(view.Resources)
	}
	for mode, id := range map[string]string{"cli-controller": "target:cli", "internet-tools": "target:internet"} {
		c.Mode, c.Targets = mode, nil
		registry, e = configuredPulse(c)
		if view, _ = registry.Local(""); e != nil || view.Resources[0].ID != id {
			t.Fatal(mode, view.Resources, e)
		}
	}
	c.Targets = json.RawMessage(`{`)
	if _, e = configuredPulse(c); e == nil {
		t.Fatal("accepted invalid targets")
	}
	c.Targets, c.Outbound = nil, egress.Config{ProxyURL: "ftp://proxy"}
	if _, e = configuredPulse(c); e == nil {
		t.Fatal("accepted invalid outbound policy")
	}
	if pulseBackground(nil) != nil || pulseBackground(registry) == nil {
		t.Fatal("background")
	}
	pulseBackground(registry)(context.Background())
}

func TestBuildWithPulse(t *testing.T) {
	c := configFixture(t)
	c.Pulse = &pulse.Config{Enabled: true, WindowSeconds: 1}
	if _, e := build(c); e == nil {
		t.Fatal("accepted invalid pulse configuration")
	}
	c.Pulse = &pulse.Config{Enabled: true, AutoTargets: true}
	handler, e := build(c)
	if e != nil {
		t.Fatal(e)
	}
	defer handler.(*orchestrator.Server).Core.Close()
	req := httptest.NewRequest("POST", "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	req.Header.Set("Authorization", "Bearer runtime-context-bound-token")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if !strings.Contains(w.Body.String(), "tool_orchestrator_pulse") {
		t.Fatal(w.Body.String())
	}
}
