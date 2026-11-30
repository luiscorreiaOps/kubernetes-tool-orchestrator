package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func TestConfiguredOTLPAndAuditSink(t *testing.T) {
	config := configFixture(t)
	if exporter, err := configuredOTLP(config); exporter != nil || err != nil {
		t.Fatal("exporter without configuration", err)
	}
	config.OTLP = &orchestrator.OTLPConfig{Endpoint: "http://collector:4318/v1/traces"}
	if _, err := configuredOTLP(config); err == nil {
		t.Fatal("plain http endpoint accepted without allow_http")
	}
	if _, err := build(config); err == nil {
		t.Fatal("service built with an invalid exporter")
	}
	broken := config
	broken.Outbound = egress.Config{ProxyURL: "ftp://proxy"}
	broken.OTLP = &orchestrator.OTLPConfig{Endpoint: "https://collector.example/v1/traces"}
	if _, err := configuredOTLP(broken); err == nil {
		t.Fatal("invalid outbound policy accepted")
	}
	config.OTLP = &orchestrator.OTLPConfig{Endpoint: "https://collector.example/v1/traces"}
	exporter, err := configuredOTLP(config)
	if err != nil || exporter == nil {
		t.Fatal(err)
	}
	handler, err := build(config)
	if err != nil {
		t.Fatal(err)
	}
	server := handler.(*orchestrator.Server)
	var metrics bytes.Buffer
	server.ExtraMetrics(&metrics)
	if !strings.Contains(metrics.String(), "tool_orchestrator_otlp_spans_total") || server.Background == nil {
		t.Fatal("exporter not wired", metrics.String())
	}
	var out bytes.Buffer
	auditSink(&out, exporter, "prd")(orchestrator.Event{Component: "tool-execution", Outcome: "ok"})
	auditSink(&out, nil, "")(orchestrator.Event{Component: "pulse", Environment: "forged"})
	var exported bytes.Buffer
	exporter.WriteMetrics(&exported)
	// The sink stamps the configured environment and never keeps another.
	if strings.Count(out.String(), "\n") != 2 || strings.Count(out.String(), `"environment":"prd"`) != 1 || strings.Contains(out.String(), "forged") || !strings.Contains(exported.String(), `result="dropped"} 0`) {
		t.Fatal(out.String(), exported.String())
	}
}
