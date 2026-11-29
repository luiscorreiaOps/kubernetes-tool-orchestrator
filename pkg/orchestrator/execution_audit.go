package orchestrator

import (
	"context"
	"errors"
	"time"
)

// Audit stages name the step of an execution that failed. Values are fixed so
// reports can group by them; no downstream text ever becomes a stage.
const (
	StageAdmission     = "admission"
	StageAuthorization = "authorization"
	StageValidation    = "validation"
	StageCredential    = "credential"
	StageDispatch      = "dispatch"
	StageDownstream    = "downstream"
	StageProtection    = "protection"
	StageCache         = "cache"
)

// Audit reasons beyond the public error codes. They refine a downstream or
// result failure without carrying any downstream text.
const (
	ReasonDownstreamRejected = "downstream_rejected"
	ReasonResponseTooLarge   = "response_too_large"
	ReasonInvalidResult      = "invalid_result"
	reasonInternal           = "internal"
)

// TargetKindCache marks an execution answered from the result cache.
const TargetKindCache = "cache"

// auditReasons is the closed set of error_reason values.
var auditReasons = map[string]bool{
	"feature_flag_denied": true, "feature_flag_unavailable": true,
	codeTimeout: true, codeOverloaded: true, codeForbidden: true, codeUnauthorized: true, codeVersionConflict: true,
	codeInvalidArguments: true, "invalid_schema": true, codeLimitExceeded: true, codeUnavailable: true,
	"execution_failed": true, ReasonDownstreamRejected: true, ReasonResponseTooLarge: true, ReasonInvalidResult: true, reasonInternal: true,
}

// auditTargetKinds is the closed set of target_kind values an executor may report.
var auditTargetKinds = map[string]bool{"http": true, "mcp": true, "toolorchestrator": true, "cli": true, "internet": true}

// TargetKinds is optionally implemented by an Executor to name the kind of an
// allowlisted target (http, mcp, toolorchestrator, cli or internet) for audit
// events. Unknown or empty kinds are omitted from events.
type TargetKinds interface {
	TargetKind(target string) string
}

// DownstreamError reports a downstream failure with a controlled audit reason.
// The core still answers the caller with its generic execution_failed error.
func DownstreamError(reason, message string) error {
	return &Error{Code: "execution_failed", Message: message, Reason: reason}
}

// AuditReason maps an error to a controlled, bounded reason code. An explicit
// reason wins over the error code; anything unknown becomes "internal".
func AuditReason(err error) string {
	var e *Error
	if !errors.As(err, &e) {
		return reasonInternal
	}
	if auditReasons[e.Reason] {
		return e.Reason
	}
	if auditReasons[e.Code] {
		return e.Code
	}
	return reasonInternal
}

// executionTrace collects payload-free facts about one execution for its
// audit event. Each Execute owns one trace; it is never shared across calls.
type executionTrace struct {
	flagRevision       string
	targetKind, target string
	queue, execution   *time.Duration
	resultBytes        int
	large, cacheHit    bool
	stage              string
	// emit replaces the execution's emitter once audit capacity was reserved
	// for a write (AuditWritesOnly).
	emit func(Event)
}

type traceKey struct{}

func withTrace(ctx context.Context) (context.Context, *executionTrace) {
	trace := &executionTrace{}
	return context.WithValue(ctx, traceKey{}, trace), trace
}

// traceOf returns the execution trace of ctx, or a detached one when the
// caller did not start a trace.
func traceOf(ctx context.Context) *executionTrace {
	if trace, ok := ctx.Value(traceKey{}).(*executionTrace); ok {
		return trace
	}
	return &executionTrace{}
}

// staged records the failing stage of err. The innermost stage wins because
// it is recorded first.
func staged(ctx context.Context, stage string, err error) error {
	if trace := traceOf(ctx); trace.stage == "" {
		trace.stage = stage
	}
	return err
}

// bind records the operator-configured target alias and its kind.
func (t *executionTrace) bind(c *Core, d Definition) {
	t.target = AuditID(d.Target)
	if kinds, ok := c.options.Executor.(TargetKinds); ok {
		if kind := kinds.TargetKind(d.Target); auditTargetKinds[kind] {
			t.targetKind = kind
		}
	}
}

func elapsedSince(started time.Time) *time.Duration {
	elapsed := time.Since(started)
	return &elapsed
}

func milliseconds(d *time.Duration) *int64 {
	if d == nil {
		return nil
	}
	ms := d.Milliseconds()
	return &ms
}

// apply copies the trace into an event. Only sizes, durations, flags and
// controlled codes are copied; arguments and results never are.
func (t *executionTrace) apply(event *Event, output []byte, err error) {
	event.TargetKind, event.Target = t.targetKind, t.target
	event.QueueMS, event.ExecutionMS = milliseconds(t.queue), milliseconds(t.execution)
	event.LargeResult, event.CacheHit = t.large, t.cacheHit
	if t.cacheHit {
		event.TargetKind = TargetKindCache
	}
	if err != nil {
		event.ErrorStage, event.ErrorReason = t.stage, AuditReason(err)
		return
	}
	event.ResultBytes = t.resultBytes
	if !t.large {
		event.ResultBytes = len(output)
	}
}
