package internet

import (
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

type Failure struct {
	Code      string
	Stage     string
	Reason    string
	Retryable bool
}

func (e *Failure) Error() string { return "Internet operation could not complete" }
func (e *Failure) Unwrap() error { return &orchestrator.Error{Code: e.Code, Message: e.Error()} }

func denied(stage, reason string) error {
	return &Failure{Code: "forbidden", Stage: stage, Reason: reason}
}
func unavailable(stage, reason string) error {
	return &Failure{Code: "unavailable", Stage: stage, Reason: reason, Retryable: true}
}

// exceeded reports a bounded-envelope failure. It is distinct from a policy
// denial so callers can tell an oversized document from a forbidden one.
func exceeded(stage, reason string) error {
	return &Failure{Code: "limit_exceeded", Stage: stage, Reason: reason}
}
