package orchestrator

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestAuditLevels(t *testing.T) {
	for outcome, level := range map[string]string{
		"ok": LevelInfo, "passed": LevelInfo, "delivered": LevelInfo, "pulse_state_changed": LevelInfo, "granted": LevelInfo,
		"refused": LevelWarn, "violations": LevelWarn, "forbidden": LevelWarn, "invalid_arguments": LevelWarn, "rate_limited": LevelWarn, "retry": LevelWarn,
		"internal": LevelError, "unavailable": LevelError, "timeout": LevelError, "missed": LevelError, "execution_failed": LevelError,
	} {
		if AuditLevel(outcome) != level {
			t.Fatal(outcome, AuditLevel(outcome))
		}
	}
}

func TestFormatAuditEventForDatadog(t *testing.T) {
	event := Event{Component: "tool-execution", Outcome: "timeout", TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", SpanID: "00f067aa0ba902b7"}
	plain := FormatAuditEvent(event, "dev", nil)
	raw, _ := json.Marshal(plain)
	if plain.Level != LevelError || plain.Environment != "dev" || strings.Contains(string(raw), "dd.") {
		t.Fatal(string(raw))
	}
	dd := FormatAuditEvent(event, "dev", &DatadogLogsConfig{Version: "1.4.0"})
	// Datadog correlates on the low 64 bits of the trace id, in decimal.
	if dd.DDService != "kto" || dd.DDEnv != "dev" || dd.DDVersion != "1.4.0" || dd.DDTraceID != "11803532876627986230" || dd.DDSpanID != "67667974448284343" {
		t.Fatalf("%+v", dd)
	}
	named := FormatAuditEvent(Event{TraceID: "short", SpanID: "zzzzzzzzzzzzzzzz"}, "", &DatadogLogsConfig{Service: "kto-dev"})
	if named.DDService != "kto-dev" || named.DDTraceID != "" || named.DDSpanID != "" {
		t.Fatalf("%+v", named)
	}
	raw, _ = json.Marshal(dd)
	for _, field := range []string{`"level":"ERROR"`, `"dd.service":"kto"`, `"dd.trace_id":"11803532876627986230"`} {
		if !strings.Contains(string(raw), field) {
			t.Fatal(field, string(raw))
		}
	}
}
