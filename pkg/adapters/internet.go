package adapters

import (
	"context"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/internet"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// ResolveInternetPolicy requires the platform to derive the entire delegation
// chain from the verified runtime proof. Model-provided subjects are insufficient.
func (r *Remote) ResolveInternetPolicy(ctx context.Context, s orchestrator.Subject) ([]internet.ScopedPolicy, error) {
	if orchestrator.RuntimeAuthorization(ctx) == "" {
		return nil, fmt.Errorf("verified Internet policy proof unavailable")
	}
	var out struct {
		Chain    []internet.ScopedPolicy `json:"chain"`
		Verified bool                    `json:"verified"`
	}
	if e := r.call(ctx, "/internet-policy", map[string]any{"subject": s, "delegation": orchestrator.DelegationSubjects(ctx)}, &out, ""); e != nil || !out.Verified {
		return nil, fmt.Errorf("Internet policy unavailable")
	}
	return out.Chain, nil
}

func (r *Remote) CheckInternetContent(ctx context.Context, chain []internet.ScopedPolicy, stage, content string) (internet.Decision, error) {
	if orchestrator.RuntimeAuthorization(ctx) == "" {
		return internet.Decision{}, fmt.Errorf("verified Internet guardrail proof unavailable")
	}
	var out internet.Decision
	if e := r.call(ctx, "/internet-guardrail", map[string]any{"chain": chain, "stage": stage, "content": content}, &out, ""); e != nil {
		return internet.Decision{}, fmt.Errorf("Internet guardrail unavailable")
	}
	return out, nil
}
