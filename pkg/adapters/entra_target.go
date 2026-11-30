package adapters

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/azure/entra"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// validEntraTarget checks azure_entra: an https http or mcp target, a valid
// scope, no SigV4 on the same target and a token header that no resolved
// credential uses.
func validEntraTarget(t Target) error {
	a := t.AzureEntra
	if a == nil {
		return nil
	}
	header := cmp.Or(a.Header, authorizationHeader)
	explicit := false
	for _, name := range t.CredentialHeaders {
		explicit = explicit || http.CanonicalHeaderKey(name) == http.CanonicalHeaderKey(header)
	}
	if t.Kind == targetKindToolOrchestrator || t.AWSSigV4 != nil || !strings.HasPrefix(t.URL, "https://") || !entra.ValidScope(a.Scope) ||
		(header != authorizationHeader && !validCredentialHeaders([]string{header})) || explicit {
		return fmt.Errorf("azure_entra needs an https http or mcp target without aws_sigv4, a scope, and a header not used by credential_headers")
	}
	return nil
}

// entraToken sets the target's Entra token. A resolved tool credential
// already in that header is a conflict, never silently replaced.
func (x *ProxyExecutor) entraToken(ctx context.Context, req *http.Request, a EntraTarget) error {
	header := cmp.Or(a.Header, authorizationHeader)
	if req.Header.Get(header) != "" {
		return &orchestrator.Error{Code: "forbidden", Message: "tool credential and azure_entra use the same header"}
	}
	var token string
	var err error
	if a.OnBehalfOf {
		token, err = x.entra.OnBehalfOf(ctx, strings.TrimPrefix(orchestrator.RuntimeAuthorization(ctx), "Bearer "), a.Scope)
	} else {
		token, err = x.entra.AppToken(ctx, a.Scope)
	}
	switch {
	case a.OnBehalfOf && errors.Is(err, entra.ErrRefused):
		return &orchestrator.Error{Code: "forbidden", Message: "on-behalf-of token exchange refused for this user"}
	case err != nil:
		return orchestrator.DownstreamError("unavailable", "cloud credentials unavailable")
	case header == authorizationHeader:
		req.Header.Set(header, "Bearer "+token)
	default:
		req.Header.Set(header, token)
	}
	return nil
}
