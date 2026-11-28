package adapters

import (
	"context"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func (r *Remote) Groups(ctx context.Context, s orchestrator.Subject) ([]orchestrator.ToolGroup, error) {
	if orchestrator.RuntimeAuthorization(ctx) == "" {
		return nil, fmt.Errorf("verified group catalog proof unavailable")
	}
	var out struct {
		Groups []orchestrator.ToolGroup `json:"groups"`
	}
	if e := r.call(ctx, "/groups", map[string]any{"subject": s}, &out, ""); e != nil {
		return nil, fmt.Errorf("scoped groups unavailable")
	}
	return out.Groups, nil
}
