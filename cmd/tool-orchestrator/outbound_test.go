package main

import (
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"testing"
)

func TestOutboundProfilesAreOptionalInheritedAndExplicitlyOverridden(t *testing.T) {
	config := configFixture(t)
	unchanged := inheritOutbound(config)
	if string(unchanged.Registry) != string(config.Registry) {
		t.Fatal("direct configuration changed")
	}
	fallback := egress.Config{ProxyURL: "https://proxy.example.com"}
	config.Outbound = fallback
	config.Registry = raw(providerConfig{Kind: "kubernetes", Upstream: raw(providerConfig{Kind: "http", Endpoint: "https://registry.example.com"})})
	config.Auth = raw(providerConfig{Kind: "http", Endpoint: "https://identity.example.com", Outbound: egress.Config{CAFile: "operator-selected-ca"}})
	inherited := inheritOutbound(config)
	registry, e := parse(inherited.Registry)
	if e != nil {
		t.Fatal(e)
	}
	upstream, e := parse(registry.Upstream)
	if e != nil || upstream.Outbound.ProxyURL != fallback.ProxyURL {
		t.Fatal("upstream profile lost", e)
	}
	auth, e := parse(inherited.Auth)
	if e != nil || auth.Outbound.CAFile != "operator-selected-ca" || auth.Outbound.ProxyURL != "" {
		t.Fatal("explicit profile overwritten", e)
	}
	if result := providerOutbound(json.RawMessage(`{`), fallback, true); string(result) != "{" {
		t.Fatal("invalid source hidden")
	}
	if result := providerOutbound(nil, fallback, true); len(result) != 0 {
		t.Fatal("absent provider created")
	}
	invalid := configFixture(t)
	invalid.Outbound = egress.Config{ProxyURL: "http://proxy.example"}
	if _, e = build(invalid); e == nil {
		t.Fatal("invalid inherited outbound profile")
	}
	valid := configFixture(t)
	valid.Outbound = fallback
	handler, e := build(valid)
	if e != nil {
		t.Fatal(e)
	}
	handler.(*orchestrator.Server).Core.Close()
}
