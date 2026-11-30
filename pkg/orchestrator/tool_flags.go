package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
	"time"
)

// ToolFlags only restrict availability. The source receives verified identities,
// never arguments, credentials, model selectors, or permission to grant access.
type ToolFlags interface {
	EvaluateTool(context.Context, Subject, Entry) (ToolFlagDecision, error)
}
type ToolFlagDecision struct {
	Managed   bool      `json:"managed"`
	Allowed   bool      `json:"allowed"`
	Revision  string    `json:"revision"`
	ExpiresAt time.Time `json:"expires_at"`
}

const MaxToolFlagTTL = 2 * time.Second

func (c *Core) checkToolFlags(ctx context.Context, s Subject, e Entry) error {
	if c.options.ToolFlags == nil {
		if c.requiredFlags[e.ID] {
			c.flagDenied.Add(1)
			return staged(ctx, StageAuthorization, &Error{Code: codeForbidden, Message: "tool unavailable or forbidden", Reason: "feature_flag_denied"})
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, MaxToolFlagTTL)
	defer cancel()
	chain := DelegationSubjects(ctx)
	if len(chain) == 0 {
		chain = []Subject{s}
	}
	revision := ""
	var earliest time.Time
	for _, owner := range chain {
		decision, err := c.options.ToolFlags.EvaluateTool(ctx, owner, e)
		now := c.flagNow()
		if err != nil || ctx.Err() != nil || !ValidText(decision.Revision, MaxVersionBytes) || !decision.ExpiresAt.After(now) || decision.ExpiresAt.After(now.Add(MaxToolFlagTTL)) || revision != "" && revision != decision.Revision {
			c.flagUnavailable.Add(1)
			return staged(ctx, StageAuthorization, &Error{Code: codeUnavailable, Message: "tool availability unavailable", Reason: "feature_flag_unavailable"})
		}
		if earliest.IsZero() || decision.ExpiresAt.Before(earliest) {
			earliest = decision.ExpiresAt
		}
		revision = decision.Revision
		traceOf(ctx).flagRevision = AuditID(revision)
		if !decision.Allowed || c.requiredFlags[e.ID] && !decision.Managed {
			c.flagDenied.Add(1)
			return staged(ctx, StageAuthorization, &Error{Code: codeForbidden, Message: "tool unavailable or forbidden", Reason: "feature_flag_denied"})
		}
	}
	if !earliest.After(c.flagNow()) {
		c.flagUnavailable.Add(1)
		return staged(ctx, StageAuthorization, &Error{Code: codeUnavailable, Message: "tool availability unavailable", Reason: "feature_flag_unavailable"})
	}
	c.flagAllowed.Add(1)
	return nil
}

// An integration decision is a small closed envelope. In particular a duplicate
// allowed/revision field must not depend on a decoder's last-value behavior.
func (d *ToolFlagDecision) UnmarshalJSON(raw []byte) error {
	if _, err := jsonlimit.Decode(raw, jsonlimit.Limits{Bytes: 4096, Depth: 2, Nodes: 16, Collection: 8, NumberBytes: 128, Exponent: 1024}); err != nil {
		return fmt.Errorf("invalid bounded flag decision")
	}
	type decision ToolFlagDecision
	var parsed decision
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&parsed) != nil {
		return fmt.Errorf("invalid flag decision fields")
	}
	*d = ToolFlagDecision(parsed)
	return nil
}
