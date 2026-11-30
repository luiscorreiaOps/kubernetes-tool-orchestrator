package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type otlpCollector struct {
	mu       sync.Mutex
	payloads []map[string]any
	headers  []http.Header
	status   int
}

func (c *otlpCollector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var payload map[string]any
	_ = json.Unmarshal(body, &payload)
	c.mu.Lock()
	c.payloads, c.headers = append(c.payloads, payload), append(c.headers, r.Header.Clone())
	status := c.status
	c.mu.Unlock()
	w.WriteHeader(status)
}

func spansOf(payload map[string]any) []any {
	resource := payload["resourceSpans"].([]any)[0].(map[string]any)
	return resource["scopeSpans"].([]any)[0].(map[string]any)["spans"].([]any)
}

func TestOTLPExporterSendsBoundedSpans(t *testing.T) {
	collector := &otlpCollector{status: 200}
	server := httptest.NewServer(collector)
	defer server.Close()
	x, err := NewOTLPExporter(OTLPConfig{Endpoint: server.URL, AllowHTTP: true, HeadersFile: "/h"}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	x.readFile = func(string) ([]byte, error) { return []byte("DD-API-KEY: secret-key\n"), nil }
	now := time.Now()
	x.Observe(Event{Component: "tool-execution", Timestamp: now, DurationMS: 120, ToolID: "id-a", Outcome: "ok", TraceID: strings.Repeat("a", 32), SpanID: strings.Repeat("b", 16), ParentSpanID: strings.Repeat("c", 16), Target: "worker", ResultBytes: 42, SessionID: "chat-a"})
	x.Observe(Event{Component: workspaceFilesComponent, Operation: "upload", Timestamp: now, Outcome: "invalid_arguments"})
	x.Observe(Event{Component: "pulse"})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	x.Run(ctx)
	if len(collector.payloads) != 1 || collector.headers[0].Get("DD-API-KEY") != "secret-key" {
		t.Fatal(collector.payloads, collector.headers)
	}
	spans := spansOf(collector.payloads[0])
	first, second := spans[0].(map[string]any), spans[1].(map[string]any)
	if len(spans) != 2 || first["traceId"] != strings.Repeat("a", 32) || first["parentSpanId"] != strings.Repeat("c", 16) || first["name"] != "kto.tool.execute" || first["status"].(map[string]any)["code"] != float64(otlpStatusOK) {
		t.Fatal(first)
	}
	if second["name"] != "kto.workspace.upload" || second["status"].(map[string]any)["code"] != float64(otlpStatusError) || len(second["traceId"].(string)) != 32 || second["parentSpanId"] != nil {
		t.Fatal(second)
	}
	encoded, _ := json.Marshal(first["attributes"])
	if !strings.Contains(string(encoded), `"kto.result_bytes","value":{"intValue":"42"}`) || !strings.Contains(string(encoded), `"kto.session_id"`) {
		t.Fatal(string(encoded))
	}
	var metrics bytes.Buffer
	x.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), `result="exported"} 2`) {
		t.Fatal(metrics.String())
	}
}

func fastOTLPRetries(t *testing.T) {
	t.Helper()
	original := otlpBackoff
	otlpBackoff = []time.Duration{time.Millisecond, time.Millisecond}
	t.Cleanup(func() { otlpBackoff = original })
}

func TestOTLPExporterRetriesTransientFailuresOnly(t *testing.T) {
	fastOTLPRetries(t)
	event := Event{Component: "tool-execution", Timestamp: time.Now(), Outcome: "ok"}
	for _, c := range []struct {
		replies  []int
		attempts int
		exported uint64
	}{
		{[]int{503, 200}, 2, 1},
		{[]int{429, 408, 200}, 3, 1},
		{[]int{502, 502, 502, 200}, 3, 0},
		{[]int{400, 200}, 1, 0},
	} {
		attempts := 0
		x, _ := NewOTLPExporter(OTLPConfig{Endpoint: "https://collector.example"}, &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
			status := c.replies[attempts]
			attempts++
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(""))}, nil
		})})
		x.export([]Event{event})
		if attempts != c.attempts || x.exported.Load() != c.exported || x.failed.Load() != 1-c.exported || x.retries.Load() != uint64(c.attempts-1) {
			t.Fatal(c.replies, attempts, x.exported.Load(), x.failed.Load(), x.retries.Load())
		}
	}
	var metrics strings.Builder
	x, _ := NewOTLPExporter(OTLPConfig{Endpoint: "https://collector.example"}, http.DefaultClient)
	x.retries.Add(2)
	x.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), "tool_orchestrator_otlp_export_retries_total 2\n") {
		t.Fatal(metrics.String())
	}
}

func TestOTLPExporterFailuresAreCountedNotBlocking(t *testing.T) {
	fastOTLPRetries(t)
	collector := &otlpCollector{status: 500}
	server := httptest.NewServer(collector)
	defer server.Close()
	x, _ := NewOTLPExporter(OTLPConfig{Endpoint: server.URL, AllowHTTP: true}, server.Client())
	event := Event{Component: "tool-execution", Timestamp: time.Now(), Outcome: "ok"}
	x.export([]Event{event})
	x.config.HeadersFile = "/h"
	for _, read := range []func(string) ([]byte, error){
		func(string) ([]byte, error) { return nil, errors.New("missing") },
		func(string) ([]byte, error) { return []byte("no separator"), nil },
		func(string) ([]byte, error) { return bytes.Repeat([]byte("x"), maxOTLPHeaderFile+1), nil },
	} {
		x.readFile = read
		x.export([]Event{event})
	}
	x.config.HeadersFile = ""
	x.client = &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, errors.New("offline") })}
	x.export([]Event{event})
	if x.failed.Load() != 5 || x.exported.Load() != 0 {
		t.Fatal(x.failed.Load(), x.exported.Load())
	}
	for range otlpQueue + 3 {
		x.Observe(event)
	}
	if x.dropped.Load() != 3 {
		t.Fatal("full queue blocked or kept spans", x.dropped.Load())
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOTLPExporterBatchesAndPeriodicFlush(t *testing.T) {
	collector := &otlpCollector{status: 200}
	server := httptest.NewServer(collector)
	defer server.Close()
	x, _ := NewOTLPExporter(OTLPConfig{Endpoint: server.URL, AllowHTTP: true}, server.Client())
	for range otlpBatch * 2 {
		x.Observe(Event{Component: "tool-execution", Timestamp: time.Now(), Outcome: "ok"})
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { x.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for x.exported.Load() < otlpBatch*2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	x.Observe(Event{Component: "tool-execution", Timestamp: time.Now(), Outcome: "ok"})
	for x.exported.Load() < otlpBatch*2+1 && time.Now().Before(deadline.Add(otlpInterval)) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if x.exported.Load() != otlpBatch*2+1 {
		t.Fatal("batch or periodic flush missing", x.exported.Load())
	}
	full, stop := context.WithCancel(context.Background())
	stop()
	for range otlpBatch + 1 {
		x.Observe(Event{Component: "tool-execution", Timestamp: time.Now(), Outcome: "ok"})
	}
	x.Run(full)
	if x.exported.Load() != otlpBatch*3+2 {
		t.Fatal("shutdown flush lost spans", x.exported.Load())
	}
}

func TestOTLPConfigValidation(t *testing.T) {
	for _, config := range []OTLPConfig{{Endpoint: "http://collector:4318/v1/traces"}, {Endpoint: "://"}, {Endpoint: "https://user@collector/v1/traces"}, {Endpoint: "https://collector/v1/traces", ServiceName: strings.Repeat("s", 65)}} {
		if _, err := NewOTLPExporter(config, http.DefaultClient); err == nil {
			t.Fatal(config)
		}
	}
	x, err := NewOTLPExporter(OTLPConfig{Endpoint: "https://collector/v1/traces"}, http.DefaultClient)
	if err != nil || x.config.ServiceName != "kto" {
		t.Fatal(err)
	}
}

func TestOTLPResourceCarriesTheEnvironment(t *testing.T) {
	for environment, want := range map[string]string{"": `[{"key":"service.name","value":{"stringValue":"kto"}}]`, "prd": `[{"key":"service.name","value":{"stringValue":"kto"}},{"key":"deployment.environment.name","value":{"stringValue":"prd"}}]`} {
		x, err := NewOTLPExporter(OTLPConfig{Endpoint: "https://collector.example", Environment: environment}, http.DefaultClient)
		if err != nil {
			t.Fatal(err)
		}
		resource, _ := json.Marshal(x.payload(nil)["resourceSpans"].([]any)[0].(map[string]any)["resource"].(map[string]any)["attributes"])
		if string(resource) != want {
			t.Fatal(environment, string(resource))
		}
	}
	if !ValidEnvironment("") || !ValidEnvironment("hml") || !ValidEnvironment("dev-2") || ValidEnvironment("PRD") || ValidEnvironment("prd env") || ValidEnvironment("9x") || ValidEnvironment(strings.Repeat("a", 33)) {
		t.Fatal("environment validation")
	}
}

// GetSchedule and GetStandard events become spans with their own names and
// attributes; a refusal or a check with violations is not a KTO failure.
func TestOTLPSpansForNativeTools(t *testing.T) {
	collector := &otlpCollector{status: 200}
	server := httptest.NewServer(collector)
	defer server.Close()
	x, err := NewOTLPExporter(OTLPConfig{Endpoint: server.URL, AllowHTTP: true}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	x.Observe(Event{Component: scheduleComponent, Operation: "create", Timestamp: now, Outcome: "refused", ScheduleID: "sch"})
	x.Observe(Event{Component: ScheduleDeliveryComponent, Operation: "schedule.due", Timestamp: now, Outcome: "retry", ResourceCount: 3})
	x.Observe(Event{Component: standardComponent, Operation: "enforce", Timestamp: now, Outcome: "violations", Resource: "frontend", ResourceCount: 2})
	x.Observe(Event{Component: standardComponent, Operation: "check", Timestamp: now, Outcome: "unavailable"})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	x.Run(ctx)
	spans := spansOf(collector.payloads[0])
	want := []struct {
		name, attribute string
		status          float64
	}{
		{"kto.get_schedule.create", `"kto.schedule_id","value":{"stringValue":"sch"}`, otlpStatusOK},
		{"kto.get_schedule.delivery", `"kto.occurrence","value":{"intValue":"3"}`, otlpStatusError},
		{"kto.get_standard.enforce", `"kto.violations","value":{"intValue":"2"}`, otlpStatusOK},
		{"kto.get_standard.check", `"kto.violations","value":{"intValue":"0"}`, otlpStatusError},
	}
	for i, w := range want {
		span := spans[i].(map[string]any)
		encoded, _ := json.Marshal(span["attributes"])
		if span["name"] != w.name || span["status"].(map[string]any)["code"] != w.status || !strings.Contains(string(encoded), w.attribute) {
			t.Fatal(i, span["name"], string(encoded))
		}
	}
	encoded, _ := json.Marshal(spans[2].(map[string]any)["attributes"])
	if !strings.Contains(string(encoded), `"kto.profile","value":{"stringValue":"frontend"}`) {
		t.Fatal(string(encoded))
	}
}
