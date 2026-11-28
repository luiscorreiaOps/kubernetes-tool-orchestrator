package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func executionPolicyInput(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage) map[string]any {
	return map[string]any{"subject": s, "tool_id": d.ID, "tool_version": d.Version, "target_ref": d.Target, "remote_name": d.RemoteName, "effect": d.Effect, "arguments": args, "delegation": orchestrator.DelegationSubjects(ctx)}
}

// Authorize delegates existing application role, resource, and approval checks.
// The service must verify the original runtime proof, not trust Subject alone.
func (r *Remote) Authorize(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage) error {
	if orchestrator.RuntimeAuthorization(ctx) == "" {
		return fmt.Errorf("verified runtime policy proof unavailable")
	}
	var out struct {
		Allowed bool `json:"allowed"`
	}
	if e := r.call(ctx, "/authorize", executionPolicyInput(ctx, s, d, args), &out, ""); e != nil || !out.Allowed {
		return fmt.Errorf("execution policy denied")
	}
	return nil
}

// AuthorizeCache is an independent, explicit public-data eligibility decision.
// Role authorization still runs before a lookup and again before a cache hit.
func (r *Remote) AuthorizeCache(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage) (orchestrator.CacheGrant, error) {
	if orchestrator.RuntimeAuthorization(ctx) == "" {
		return orchestrator.CacheGrant{}, fmt.Errorf("verified runtime cache proof unavailable")
	}
	var out struct {
		Classification        string `json:"classification"`
		AuthorizationRevision string `json:"authorization_revision"`
		TTLMS                 int64  `json:"ttl_ms"`
	}
	if e := r.call(ctx, "/cache-policy", executionPolicyInput(ctx, s, d, args), &out, ""); e != nil || out.TTLMS < 1 || out.TTLMS > 30000 {
		return orchestrator.CacheGrant{}, fmt.Errorf("cache policy unavailable")
	}
	return orchestrator.CacheGrant{Classification: out.Classification, AuthorizationRevision: out.AuthorizationRevision, TTL: time.Duration(out.TTLMS) * time.Millisecond}, nil
}
