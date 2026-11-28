package adapters

import (
	"context"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"time"
)

func (r *Remote) ResolveTaskPolicy(ctx context.Context, s orchestrator.Subject) (orchestrator.TaskPolicy, error) {
	if orchestrator.RuntimeAuthorization(ctx) == "" {
		return orchestrator.TaskPolicy{}, fmt.Errorf("verified task policy proof unavailable")
	}
	var out struct {
		Allowed       bool     `json:"allowed"`
		AllowedAgents []string `json:"allowed_agents"`
		MaxTasks      int      `json:"max_tasks"`
		MaxDepth      int      `json:"max_depth"`
		MaxCalls      int      `json:"max_calls"`
		Parallelism   int      `json:"parallelism"`
		TimeoutMS     int      `json:"timeout_ms"`
	}
	if e := r.call(ctx, "/task-policy", map[string]any{"subject": s}, &out, ""); e != nil || !out.Allowed || out.TimeoutMS < 1 || out.TimeoutMS > orchestrator.MaxTimeoutSeconds*1000 {
		return orchestrator.TaskPolicy{}, fmt.Errorf("task policy denied")
	}
	return orchestrator.TaskPolicy{AllowedAgents: out.AllowedAgents, MaxTasks: out.MaxTasks, MaxDepth: out.MaxDepth, MaxCalls: out.MaxCalls, Parallelism: out.Parallelism, Timeout: time.Duration(out.TimeoutMS) * time.Millisecond}, nil
}
