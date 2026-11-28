package orchestrator

import (
	"context"
	"strings"
)

type runtimeAuthorizationKey struct{}

// WithVerifiedRuntimeAuthorization is for a trusted runtime/authentication
// adapter after verification. Context values are not a substitute for verifying
// the bearer at a credential or policy service. Never expose this to a model.
func WithVerifiedRuntimeAuthorization(ctx context.Context, authorization string) (context.Context, error) {
	if !strings.HasPrefix(authorization, "Bearer ") || len(authorization) < 24 || len(authorization) > MaxRuntimeAuthorizationBytes || strings.ContainsAny(authorization, "\r\n\x00") {
		return nil, fail(codeUnauthorized, "verified runtime bearer unavailable")
	}
	return context.WithValue(ctx, runtimeAuthorizationKey{}, authorization), nil
}

// RuntimeAuthorization is for private identity/policy/credential ports only.
// Public tool targets must never receive this value automatically.
func RuntimeAuthorization(ctx context.Context) string {
	authorization, _ := ctx.Value(runtimeAuthorizationKey{}).(string)
	return authorization
}
