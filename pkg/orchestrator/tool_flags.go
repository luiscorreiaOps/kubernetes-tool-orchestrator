package orchestrator

import (
	"context"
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
