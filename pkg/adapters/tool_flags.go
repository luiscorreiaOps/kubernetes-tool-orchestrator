package adapters

import (
	"context"
	"fmt"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// RemoteToolFlags adapts a trusted control-plane service. Environment belongs
// to service configuration. Only the Core supplies the verified Subject.
type RemoteToolFlags struct {
	Remote      *Remote
	Environment string
}

func (f *RemoteToolFlags) EvaluateTool(ctx context.Context, s orchestrator.Subject, e orchestrator.Entry) (orchestrator.ToolFlagDecision, error) {
	var out orchestrator.ToolFlagDecision
	if f.Remote == nil || !s.Valid() || !orchestrator.ValidEntry(e) || !orchestrator.ValidText(f.Environment, 128) || orchestrator.RuntimeAuthorization(ctx) == "" {
		return out, fmt.Errorf("verified flag context required")
	}
	if err := f.Remote.call(ctx, "/tool-flags/evaluate", map[string]any{"subject": s, "tool_id": e.ID, "tool_version": e.Version, "environment": f.Environment}, &out, ""); err != nil {
		return out, fmt.Errorf("tool flags unavailable")
	}
	return out, nil
}
