package orchestrator

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// OTLPConfig exports one span per tool execution and workspace transfer to an
// OpenTelemetry collector or agent (OTLP/HTTP JSON, for example a Datadog
// Agent on port 4318). Spans carry the same bounded, masked identifiers as
// audit events; never arguments, results, prompts or credentials.
type OTLPConfig struct {
	Endpoint    string `json:"endpoint"`
	ServiceName string `json:"service_name,omitempty"`
	// HeadersFile optionally holds "Name: value" lines (for example an API key)
	// read on every export so rotation applies without a restart.
	HeadersFile string `json:"headers_file,omitempty"`
	AllowHTTP   bool   `json:"allow_http,omitempty"`
	// EndpointHostEnv names an environment variable whose value replaces the
	// endpoint's host at startup, for an agent on the pod's node (for example
	// DD_AGENT_HOST set from status.hostIP).
	EndpointHostEnv string `json:"endpoint_host_env,omitempty"`
	// Environment is the service environment, exported as the resource
	// attribute deployment.environment.name; set from the service config.
	Environment string `json:"-"`
}

const (
	otlpQueue         = 1024
	otlpBatch         = 64
	otlpInterval      = 2 * time.Second
	otlpTimeout       = 5 * time.Second
	maxOTLPHeaderFile = 4 << 10
	otlpSpanKindInner = 1
	otlpStatusOK      = 1
	otlpStatusError   = 2
)

// OTLPExporter is an Observer that batches spans to an OTLP endpoint. A full
// queue drops spans instead of slowing executions; drops and failed exports
// are counted.
type OTLPExporter struct {
	config   OTLPConfig
	client   *http.Client
	readFile func(string) ([]byte, error)
	queue    chan Event
	exported atomic.Uint64
	dropped  atomic.Uint64
	failed   atomic.Uint64
	retries  atomic.Uint64
}

// otlpBackoff is the wait before each retry of a batch whose export failed
// transiently (no answer, 408, 429 or 5xx). Retries run in the exporter's own
// goroutine and never delay an execution; spans that arrive meanwhile queue
// up to otlpQueue and are dropped (and counted) beyond it.
var otlpBackoff = []time.Duration{250 * time.Millisecond, time.Second}

// NewOTLPExporter validates config; client should apply the egress policy.
func NewOTLPExporter(config OTLPConfig, client *http.Client) (*OTLPExporter, error) {
	u, err := url.Parse(config.Endpoint)
	plainAllowed := u != nil && u.Scheme == "http" && config.AllowHTTP
	if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "https" && !plainAllowed) || len(config.Endpoint) > 2048 {
		return nil, fmt.Errorf("otlp.endpoint must be an https URL (http only with allow_http)")
	}
	if config.ServiceName == "" {
		config.ServiceName = "kto"
	}
	if !ValidText(config.ServiceName, 64) {
		return nil, fmt.Errorf("otlp.service_name must be a short identifier")
	}
	return &OTLPExporter{config: config, client: client, readFile: os.ReadFile, queue: make(chan Event, otlpQueue)}, nil
}

// Observe enqueues execution and transfer events; others are ignored.
// spanComponents are the audit components exported as spans.
var spanComponents = map[string]bool{"tool-execution": true, workspaceFilesComponent: true, scheduleComponent: true, scheduleDeliveryComponent: true, standardComponent: true}

// spanOK are outcomes that are not failures of KTO or of its dependencies: a
// refused request or a check that found violations is a correct answer.
var spanOK = map[string]bool{"ok": true, "passed": true, "violations": true, "refused": true, "delivered": true}

func (x *OTLPExporter) Observe(e Event) {
	if !spanComponents[e.Component] {
		return
	}
	select {
	case x.queue <- e:
	default:
		x.dropped.Add(1)
	}
}

// Run exports batches until ctx ends, then flushes what is queued.
func (x *OTLPExporter) Run(ctx context.Context) {
	ticker := time.NewTicker(otlpInterval)
	defer ticker.Stop()
	batch := make([]Event, 0, otlpBatch)
	flush := func() {
		if len(batch) > 0 {
			x.export(batch)
			batch = batch[:0]
		}
	}
	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case e := <-x.queue:
					batch = append(batch, e)
					if len(batch) == otlpBatch {
						flush()
					}
				default:
					flush()
					return
				}
			}
		case e := <-x.queue:
			batch = append(batch, e)
			if len(batch) == otlpBatch {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (x *OTLPExporter) export(events []Event) {
	body, _ := json.Marshal(x.payload(events))
	for attempt := 0; ; attempt++ {
		retry, ok := x.send(body)
		if ok {
			x.exported.Add(uint64(len(events)))
			return
		}
		if !retry || attempt == len(otlpBackoff) {
			x.failed.Add(uint64(len(events)))
			return
		}
		x.retries.Add(1)
		time.Sleep(otlpBackoff[attempt])
	}
}

// send posts one batch; retry reports whether a failure is transient.
func (x *OTLPExporter) send(body []byte) (retry, ok bool) {
	ctx, cancel := context.WithTimeout(context.Background(), otlpTimeout)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, x.config.Endpoint, bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if err := x.headers(request.Header); err != nil {
		return false, false
	}
	response, err := x.client.Do(request)
	if err != nil {
		return true, false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
	_ = response.Body.Close()
	status := response.StatusCode
	if status >= 200 && status <= 299 {
		return false, true
	}
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500, false
}

func (x *OTLPExporter) headers(header http.Header) error {
	if x.config.HeadersFile == "" {
		return nil
	}
	data, err := x.readFile(x.config.HeadersFile)
	if err != nil || len(data) > maxOTLPHeaderFile {
		return fmt.Errorf("otlp headers file unavailable")
	}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		name, value, ok := strings.Cut(line, ":")
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if !ok || name == "" || value == "" || strings.ContainsAny(name+value, "\r\n") {
			return fmt.Errorf("otlp headers file malformed")
		}
		header.Set(name, value)
	}
	return nil
}

type otlpValue struct {
	StringValue *string `json:"stringValue,omitempty"`
	IntValue    *string `json:"intValue,omitempty"`
}

type otlpAttribute struct {
	Key   string    `json:"key"`
	Value otlpValue `json:"value"`
}

func textAttribute(key, value string) otlpAttribute {
	return otlpAttribute{Key: key, Value: otlpValue{StringValue: &value}}
}

func intAttribute(key string, value int64) otlpAttribute {
	text := strconv.FormatInt(value, 10)
	return otlpAttribute{Key: key, Value: otlpValue{IntValue: &text}}
}

func randomHex(bytes int) string {
	b := make([]byte, bytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (x *OTLPExporter) payload(events []Event) map[string]any {
	spans := make([]map[string]any, 0, len(events))
	for _, e := range events {
		spans = append(spans, span(e))
	}
	return map[string]any{"resourceSpans": []any{map[string]any{
		"resource":   map[string]any{"attributes": x.resource()},
		"scopeSpans": []any{map[string]any{"scope": map[string]string{"name": "kto"}, "spans": spans}},
	}}}
}

func (x *OTLPExporter) resource() []otlpAttribute {
	attributes := []otlpAttribute{textAttribute("service.name", x.config.ServiceName)}
	if x.config.Environment != "" {
		attributes = append(attributes, textAttribute("deployment.environment.name", x.config.Environment))
	}
	return attributes
}

// span converts one event. Events without trace context get fresh IDs so the
// span is still exported, unlinked.
func span(e Event) map[string]any {
	traceID, spanID := e.TraceID, e.SpanID
	if len(traceID) != 32 {
		traceID = randomHex(16)
	}
	if len(spanID) != 16 {
		spanID = randomHex(8)
	}
	end := e.Timestamp
	start := end.Add(-time.Duration(e.DurationMS) * time.Millisecond)
	name := "kto.tool.execute"
	switch e.Component {
	case workspaceFilesComponent:
		name = "kto.workspace." + e.Operation
	case scheduleComponent:
		name = "kto.get_schedule." + e.Operation
	case scheduleDeliveryComponent:
		name = "kto.get_schedule.delivery"
	case standardComponent:
		name = "kto.get_standard." + e.Operation
	}
	attributes := []otlpAttribute{textAttribute("kto.tool_id", e.ToolID), textAttribute("kto.outcome", e.Outcome), textAttribute("kto.invocation_id", e.InvocationID), textAttribute("kto.agent_id", e.AgentID), textAttribute("kto.session_id", e.SessionID)}
	for key, value := range map[string]string{"kto.target": e.Target, "kto.target_kind": e.TargetKind, "kto.error_stage": e.ErrorStage, "kto.error_reason": e.ErrorReason, "kto.version": e.Version, "kto.schedule_id": e.ScheduleID, "kto.profile": e.Resource} {
		if value != "" {
			attributes = append(attributes, textAttribute(key, value))
		}
	}
	if e.ResultBytes > 0 {
		attributes = append(attributes, intAttribute("kto.result_bytes", int64(e.ResultBytes)))
	}
	switch e.Component {
	case standardComponent:
		attributes = append(attributes, intAttribute("kto.violations", int64(e.ResourceCount)))
	case scheduleDeliveryComponent:
		attributes = append(attributes, intAttribute("kto.occurrence", int64(e.ResourceCount)))
	}
	status := otlpStatusOK
	if !spanOK[e.Outcome] {
		status = otlpStatusError
	}
	out := map[string]any{"traceId": traceID, "spanId": spanID, "name": name, "kind": otlpSpanKindInner,
		"startTimeUnixNano": strconv.FormatInt(start.UnixNano(), 10), "endTimeUnixNano": strconv.FormatInt(end.UnixNano(), 10),
		"attributes": attributes, "status": map[string]int{"code": status}}
	if len(e.ParentSpanID) == 16 {
		out["parentSpanId"] = e.ParentSpanID
	}
	return out
}

// WriteMetrics exposes export counters.
func (x *OTLPExporter) WriteMetrics(w io.Writer) {
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_otlp_spans_total counter\ntool_orchestrator_otlp_spans_total{result=\"exported\"} %d\ntool_orchestrator_otlp_spans_total{result=\"dropped\"} %d\ntool_orchestrator_otlp_spans_total{result=\"failed\"} %d\n# TYPE tool_orchestrator_otlp_export_retries_total counter\ntool_orchestrator_otlp_export_retries_total %d\n", x.exported.Load(), x.dropped.Load(), x.failed.Load(), x.retries.Load())
}
