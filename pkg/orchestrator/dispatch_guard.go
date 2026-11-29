package orchestrator

import (
	"context"
	"encoding/json"
	"time"
)

// DispatchGuard is an optional final, current authorization of one invocation.
// Unlike Policy.Authorize, it may atomically consume an exact approval and
// commit an audit intent. Preflight never calls it. A cache delivery calls it
// too, so a cached answer cannot bypass the configured gate.
// Implementations are trusted control-plane adapters, never model callbacks.
type DispatchGuard interface {
	AuthorizeDispatch(context.Context, Subject, Definition, json.RawMessage) (time.Time, error)
}

const MaxDispatchGrantTTL = 30 * time.Second

func (c *Core) authorizeDispatch(ctx context.Context, s Subject, d Definition, args json.RawMessage) (time.Time, error) {
	if c.options.DispatchGuard == nil {
		return time.Time{}, nil
	}
	expires, err := c.options.DispatchGuard.AuthorizeDispatch(ctx, s, d, args)
	if err != nil {
		code := codeForbidden
		if Code(err) == codeUnavailable {
			code = codeUnavailable
		}
		return time.Time{}, staged(ctx, StageAuthorization, fail(code, "dispatch authorization unavailable or denied"))
	}
	if expires.IsZero() || !expires.After(time.Now()) || expires.After(time.Now().Add(MaxDispatchGrantTTL)) {
		return time.Time{}, staged(ctx, StageAuthorization, fail(codeForbidden, "dispatch authorization expired or invalid"))
	}
	return expires, nil
}

func checkDispatchDeadline(ctx context.Context, expires time.Time) error {
	if ctx.Err() != nil {
		return staged(ctx, StageDispatch, fail(codeTimeout, executionDeadlineMessage))
	}
	if !expires.IsZero() && !expires.After(time.Now()) {
		return staged(ctx, StageAuthorization, fail(codeForbidden, "dispatch authorization expired"))
	}
	return nil
}
