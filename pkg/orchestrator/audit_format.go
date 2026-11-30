package orchestrator

import (
	"strconv"
)

// Audit levels. Log pipelines that keep only leveled lines (for example a
// Datadog Agent filter on INFO|WARN|ERROR) keep every audit event.
const (
	LevelInfo  = "INFO"
	LevelWarn  = "WARN"
	LevelError = "ERROR"
)

// auditWarnings are outcomes where KTO answered correctly but refused or the
// caller erred; auditErrors are failures of KTO or of a dependency.
var (
	auditWarnings = map[string]bool{"refused": true, "violations": true, codeForbidden: true, codeUnauthorized: true, codeInvalidArguments: true,
		codeVersionConflict: true, codeLimitExceeded: true, "not_found": true, "rate_limited": true, "retry": true, "denied": true}
	auditErrors = map[string]bool{"internal": true, codeUnavailable: true, codeTimeout: true, codeOverloaded: true, "execution_failed": true,
		"invalid_schema": true, "missed": true, "rejected": true, "error": true, "failed": true, "dropped": true, "indeterminate": true}
)

// AuditLevel is the log level of an audit event with this outcome.
func AuditLevel(outcome string) string {
	switch {
	case auditErrors[outcome]:
		return LevelError
	case auditWarnings[outcome]:
		return LevelWarn
	}
	return LevelInfo
}

// DatadogLogsConfig adds the fields Datadog uses to correlate audit logs with
// traces (dd.service, dd.env, dd.version, dd.trace_id, dd.span_id).
type DatadogLogsConfig struct {
	Service string `json:"service,omitempty"`
	Version string `json:"version,omitempty"`
}

// datadogID converts the low 64 bits of a W3C hexadecimal trace or span id to
// the unsigned decimal form Datadog correlates on; anything else is empty.
func datadogID(hex string) string {
	if len(hex) != 32 && len(hex) != 16 {
		return ""
	}
	value, e := strconv.ParseUint(hex[len(hex)-16:], 16, 64)
	if e != nil {
		return ""
	}
	return strconv.FormatUint(value, 10)
}

// FormatAuditEvent stamps the environment and the level on an event and, with
// Datadog correlation, its dd.* fields.
func FormatAuditEvent(event Event, environment string, datadog *DatadogLogsConfig) Event {
	event.Environment = environment
	event.Level = AuditLevel(event.Outcome)
	if datadog != nil {
		event.DDService = datadog.Service
		if event.DDService == "" {
			event.DDService = "kto"
		}
		event.DDEnv, event.DDVersion = environment, datadog.Version
		event.DDTraceID, event.DDSpanID = datadogID(event.TraceID), datadogID(event.SpanID)
	}
	return event
}
