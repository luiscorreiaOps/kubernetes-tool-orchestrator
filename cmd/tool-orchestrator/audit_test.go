package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestCLIAuditEventCarriesReportFieldsOnly(t *testing.T) {
	event := cliAuditEvent(adapters.CLIEvent{InvocationID: "invocation", ToolID: "tool", Version: "1", TenantID: "tenant", UserID: "user", AgentID: "agent", ChatID: "chat", ExitCode: 3, DurationMS: 9, Target: "cli", ErrorStage: orchestrator.StageDownstream, ErrorReason: "timeout"})
	if event.Component != "cli-session" || event.Outcome != "cli_result" || *event.ExitCode != 3 || event.TargetKind != "cli" || event.Target != "cli" || event.ErrorStage != orchestrator.StageDownstream || event.ErrorReason != "timeout" || event.ActorID != "user" || event.SessionID != "chat" {
		t.Fatalf("%+v", event)
	}
	encoded, _ := json.Marshal(event)
	for _, field := range []string{"argv", "stdout", "stderr", "credential", "queue_ms", "result_bytes"} {
		if strings.Contains(string(encoded), field) {
			t.Fatal("unexpected field", field, string(encoded))
		}
	}
}
