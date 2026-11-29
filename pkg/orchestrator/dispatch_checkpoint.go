package orchestrator

import (
	"context"
	"encoding/json"
)

type dispatchCheckpointKey struct{}

// ExecuteWithCheckpoint lets a trusted coordinator commit its dispatch state
// immediately before invoking an executor. Model arguments cannot install it.
func (c *Core) ExecuteWithCheckpoint(ctx context.Context, s Subject, call Call, checkpoint func(context.Context) error) (json.RawMessage, error) {
	if checkpoint == nil {
		return nil, fail(codeInvalidArguments, "dispatch checkpoint required")
	}
	return c.Execute(context.WithValue(ctx, dispatchCheckpointKey{}, checkpoint), s, call)
}

// CheckInvocation revalidates current binding, schema, and resource policy.
// It does not resolve credentials or dispatch the tool.
func (c *Core) CheckInvocation(ctx context.Context, s Subject, call Call) error {
	d, _, _, e := c.authorizedDefinition(ctx, s, call)
	if e != nil {
		return e
	}
	if e = c.validateArguments(ctx, s, d, call.Arguments); e != nil {
		return e
	}
	arguments, e := injectArguments(d, call.Arguments)
	if e != nil {
		return e
	}
	return c.authorizeEffect(ctx, s, d, arguments)
}
