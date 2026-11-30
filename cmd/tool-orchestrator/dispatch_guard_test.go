package main

import (
	"encoding/json"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func TestDispatchGuardConfigurationAndInheritedPolicy(t *testing.T) {
	for _, invalid := range []json.RawMessage{json.RawMessage(`{`), raw(providerConfig{Kind: "env"}), raw(providerConfig{Kind: "http", Endpoint: "%"})} {
		config := configFixture(t)
		config.DispatchGuard = invalid
		if _, err := build(config); err == nil {
			t.Fatal("invalid dispatch guard accepted")
		}
	}
	config := configFixture(t)
	config.Outbound = egress.Config{ProxyURL: "https://proxy.example.test"}
	config.DispatchGuard = raw(providerConfig{Kind: "http", Endpoint: "https://policy.example.test", TokenEnv: "DISPATCH_GUARD_TOKEN", RequireWriteApproval: true, RequireDurableAudit: true})
	inherited := inheritOutbound(config)
	parsed, err := parse(inherited.DispatchGuard)
	if err != nil || parsed.Outbound.ProxyURL != config.Outbound.ProxyURL || !parsed.RequireWriteApproval || !parsed.RequireDurableAudit {
		t.Fatal(parsed, err)
	}
	guard, err := configuredDispatchGuard(inherited.DispatchGuard)
	if err != nil || guard == nil {
		t.Fatal(err)
	}
	g := guard.(*adapters.DispatchGuard)
	if !g.RequireWriteApproval || !g.RequireDurableAudit {
		t.Fatal("requirements lost")
	}
	handler, err := build(inherited)
	if err != nil {
		t.Fatal(err)
	}
	handler.(*orchestrator.Server).Core.Close()
}

func TestDispatchGuardRejectsAmbiguousConfigurationBeforeInheritance(t *testing.T) {
	for _, outbound := range []egress.Config{{}, {ProxyURL: "https://proxy.example.test"}} {
		for _, invalid := range []string{
			`{"kind":"http","endpoint":"https://policy.example.test","require_write_approva":true}`,
			`{"kind":"http","kind":"http","endpoint":"https://policy.example.test"}`,
			`{"kind":7}`, `{} {}`,
		} {
			config := configFixture(t)
			config.Outbound = outbound
			config.DispatchGuard = json.RawMessage(invalid)
			if _, err := build(config); err == nil {
				t.Fatal("invalid configuration survived inheritance", invalid)
			}
			if _, err := configuredDispatchGuard(config.DispatchGuard); err == nil {
				t.Fatal("invalid guard configured directly", invalid)
			}
		}
	}
}

func TestAuditRequiredForWrites(t *testing.T) {
	for _, invalid := range []orchestrator.ServiceConfig{{AuditRequiredFor: "reads"}, {AuditRequiredFor: "write"}} {
		config := configFixture(t)
		config.AuditRequired, config.AuditRequiredFor = invalid.AuditRequired, invalid.AuditRequiredFor
		if _, err := build(config); err == nil {
			t.Fatal("invalid audit_required_for accepted", invalid.AuditRequiredFor)
		}
	}
	for _, scope := range []string{"", "all", "write"} {
		config := configFixture(t)
		config.AuditRequired, config.AuditRequiredFor = true, scope
		if _, err := build(config); err != nil {
			t.Fatal(scope, err)
		}
	}
}
