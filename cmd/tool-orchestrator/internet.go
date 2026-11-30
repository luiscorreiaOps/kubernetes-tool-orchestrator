package main

import (
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/internet"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"strings"
	"time"
)

func configuredInternet(c orchestrator.ServiceConfig, audit *orchestrator.AuditQueue) (*internet.Executor, error) {
	if c.ResultCache != nil && c.ResultCache.Enabled {
		return nil, fmt.Errorf("Internet workers use their own policy-aware cache; generic result caching must be disabled")
	}
	var config internet.Config
	if json.Unmarshal(c.Internet, &config) != nil {
		return nil, fmt.Errorf("invalid Internet configuration")
	}
	config.Outbound = config.Outbound.Or(c.Outbound)
	policy, e := parse(c.InternetPolicy)
	if e != nil || policy.Kind != "http" {
		return nil, fmt.Errorf("Internet workers require a private HTTP policy and guardrail integration")
	}
	backend, e := remote(policy)
	if e != nil {
		return nil, e
	}
	executor, e := internet.New(config, backend, backend, nil)
	if e != nil {
		return nil, e
	}
	executor.Observe = func(event internet.Event) { audit.Observe(internetAuditEvent(event)) }
	return executor, nil
}

// internetAuditEvent maps a worker event to the audit schema. The tool ID is
// the operation (web_search or web_read); queries, URLs and content are never
// part of the event.
func internetAuditEvent(event internet.Event) orchestrator.Event {
	audited := orchestrator.Event{Component: internetTarget, Timestamp: time.Now().UTC(), InvocationID: event.InvocationID, TenantID: orchestrator.AuditID(event.Subject.TenantID), ActorID: orchestrator.AuditID(event.Subject.ActorID), AgentID: orchestrator.AuditID(event.Subject.AgentID), SessionID: orchestrator.AuditID(event.Subject.SessionID), ToolID: orchestrator.AuditID(event.Operation), Version: orchestrator.AuditID(event.Version), Outcome: internetOutcome(event), DurationMS: event.DurationMS, TargetKind: internetTarget, Target: internetTarget, CacheHit: event.CacheHit}
	if event.Outcome != "success" {
		audited.ErrorStage, audited.ErrorReason = internetErrorStage(event.Stage), internetErrorReason(event)
	}
	return audited
}

const (
	internetTarget         = "internet"
	reasonInvalidArguments = "invalid_arguments"
)

// internetStages maps worker failure stages to the shared audit stages.
var internetStages = map[string]string{
	"admission": orchestrator.StageAdmission, "authorization": orchestrator.StageAuthorization, "policy": orchestrator.StageAuthorization, "guardrail": orchestrator.StageAuthorization,
	"query": orchestrator.StageValidation, "source": orchestrator.StageValidation,
}

// internetReasons refines worker reasons that match a shared audit reason.
// Other failures fall back to the public error code.
var internetReasons = map[string]string{
	"network_timeout": "timeout", "provider_rate_limited": "overloaded", "worker_closed": "unavailable",
	"provider_response_exceeded": orchestrator.ReasonResponseTooLarge, "document_budget_exceeded": orchestrator.ReasonResponseTooLarge,
	"provider_response_invalid": orchestrator.ReasonInvalidResult, "provider_encoding_rejected": orchestrator.ReasonInvalidResult,
	"site_http_error": orchestrator.ReasonDownstreamRejected, "provider_http_error": orchestrator.ReasonDownstreamRejected, "provider_request_invalid": orchestrator.ReasonDownstreamRejected, "provider_access_denied": orchestrator.ReasonDownstreamRejected,
	"read_arguments_denied": reasonInvalidArguments, "reference_invalid": reasonInvalidArguments, "invalid_result_limit": reasonInvalidArguments,
}

// internetErrorStage maps a worker stage; provider, network, proxy, fetch and
// extract failures, and unknown stages, are downstream failures.
func internetErrorStage(stage string) string {
	if mapped, ok := internetStages[stage]; ok {
		return mapped
	}
	return orchestrator.StageDownstream
}

func internetErrorReason(event internet.Event) string {
	if reason, ok := internetReasons[event.Reason]; ok {
		return reason
	}
	return orchestrator.AuditReason(&orchestrator.Error{Code: event.Code})
}

// internetOutcome joins the outcome with its stage and reason when present,
// for example "success" or "failure:fetch:site_http_error".
func internetOutcome(event internet.Event) string {
	parts := []string{event.Outcome}
	for _, part := range []string{event.Stage, event.Reason} {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return strings.Join(parts, ":")
}
