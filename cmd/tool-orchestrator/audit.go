package main

import (
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"time"
)

// cliAuditEvent maps a CLI session event to the audit schema. Identifiers are
// already masked by the adapter; argv, output and credentials are never part
// of the event.
func cliAuditEvent(event adapters.CLIEvent) orchestrator.Event {
	exit := event.ExitCode
	return orchestrator.Event{Component: "cli-session", Timestamp: time.Now().UTC(), InvocationID: event.InvocationID, TenantID: event.TenantID, ActorID: event.UserID, AgentID: event.AgentID, SessionID: event.ChatID, ToolID: event.ToolID, Version: event.Version, Outcome: "cli_result", ExitCode: &exit, DurationMS: event.DurationMS, TargetKind: "cli", Target: event.Target, ErrorStage: event.ErrorStage, ErrorReason: event.ErrorReason}
}
