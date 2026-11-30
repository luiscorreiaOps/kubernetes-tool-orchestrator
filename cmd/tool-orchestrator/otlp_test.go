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
	auditSink(&out, exporter, "prd", nil)(orchestrator.Event{Component: "tool-execution", Outcome: "ok"})
	auditSink(&out, nil, "", nil)(orchestrator.Event{Component: "pulse", Environment: "forged"})
	var exported bytes.Buffer
	exporter.WriteMetrics(&exported)
	// The sink stamps the configured environment and never keeps another.
	if strings.Count(out.String(), "\n") != 2 || strings.Count(out.String(), `"environment":"prd"`) != 1 || strings.Contains(out.String(), "forged") || !strings.Contains(exported.String(), `result="dropped"} 0`) {
		t.Fatal(out.String(), exported.String())
	}
}

// The OTLP endpoint can take its host from the environment, for an agent on
// the pod's node (DD_AGENT_HOST from status.hostIP).
func TestOTLPEndpointHostFromEnvironment(t *testing.T) {
	t.Setenv("KTO_TEST_AGENT_HOST", "10.1.2.3")
	t.Setenv("KTO_TEST_EMPTY", "")
	t.Setenv("KTO_TEST_BAD", "10.0.0.1:99")
	base := orchestrator.OTLPConfig{Endpoint: "http://localhost:4318/v1/traces", AllowHTTP: true}
	if got, e := otlpEndpoint(base); e != nil || got != base.Endpoint {
		t.Fatal(got, e)
	}
	withHost := base
	withHost.EndpointHostEnv = "KTO_TEST_AGENT_HOST"
	if got, e := otlpEndpoint(withHost); e != nil || got != "http://10.1.2.3:4318/v1/traces" {
		t.Fatal(got, e)
	}
	noPort := withHost
	noPort.Endpoint = "https://collector/v1/traces"
	if got, _ := otlpEndpoint(noPort); got != "https://10.1.2.3/v1/traces" {
		t.Fatal(got)
	}
	for _, name := range []string{"KTO_TEST_EMPTY", "KTO_TEST_BAD", "lower_case", "KTO_TEST_UNSET_VARIABLE"} {
		bad := withHost
		bad.EndpointHostEnv = name
		if _, e := otlpEndpoint(bad); e == nil {
			t.Fatal(name)
		}
	}
	broken := withHost
	broken.Endpoint = "http://[::1"
	if _, e := otlpEndpoint(broken); e == nil {
		t.Fatal("invalid endpoint accepted")
	}
	c := configFixture(t)
	c.OTLP = &orchestrator.OTLPConfig{Endpoint: "http://localhost:4318/v1/traces", AllowHTTP: true, EndpointHostEnv: "KTO_TEST_EMPTY"}
	if _, e := configuredOTLP(c); e == nil {
		t.Fatal("unset agent host accepted")
	}
	c.OTLP.EndpointHostEnv = "KTO_TEST_AGENT_HOST"
	if x, e := configuredOTLP(c); e != nil || x == nil {
		t.Fatal(e)
	}
}

func TestAuditSinkLevelsAndDatadogFields(t *testing.T) {
	var out bytes.Buffer
	auditSink(&out, nil, "dev", &orchestrator.DatadogLogsConfig{Version: "2"})(orchestrator.Event{Component: "tool-execution", Outcome: "ok", TraceID: strings.Repeat("a", 32)})
	for _, field := range []string{`"level":"INFO"`, `"environment":"dev"`, `"dd.env":"dev"`, `"dd.version":"2"`, `"dd.trace_id":`} {
		if !strings.Contains(out.String(), field) {
			t.Fatal(field, out.String())
		}
	}
}
