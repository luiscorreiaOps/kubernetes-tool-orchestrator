package orchestrator

import (
	"context"
	"crypto/rand"
)

type invocationKey struct{}

// InvocationID is orchestrator-generated correlation, never authentication.
// It is never taken from an inbound request header.
func InvocationID(ctx context.Context) string {
	id, _ := ctx.Value(invocationKey{}).(string)
	return id
}

func withInvocation(ctx context.Context) (context.Context, string) {
	if id := InvocationID(ctx); id != "" {
		return ctx, id
	}
	return newInvocation(ctx)
}

// newInvocation always generates a distinct ID. Batch and task items use it so
// an inherited caller ID never makes separate calls share one correlation ID.
func newInvocation(ctx context.Context) (context.Context, string) {
	id := rand.Text()
	return context.WithValue(ctx, invocationKey{}, id), id
}
