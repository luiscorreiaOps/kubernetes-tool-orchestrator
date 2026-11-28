package adapters

import (
	"context"
	"crypto/subtle"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"net/http"
	"os"
	"strings"
)

type Identity struct {
	TokenEnv string               `json:"token_env"`
	Subject  orchestrator.Subject `json:"subject"`
}

// EnvironmentAuth is a local/service credential provider. It does not validate
// identity-provider tokens. Production supplies Authenticator bound to the real interceptor.
type EnvironmentAuth struct {
	identities []struct {
		token   string
		subject orchestrator.Subject
	}
}

func NewEnvironmentAuth(entries []Identity) (*EnvironmentAuth, error) {
	a := &EnvironmentAuth{}
	if len(entries) > orchestrator.MaxIdentities {
		return nil, fmt.Errorf("identity catalog exceeds envelope")
	}
	seen := map[string]bool{}
	for _, entry := range entries {
		token := os.Getenv(entry.TokenEnv)
		if len(token) < 24 || len(token) > 256 || !entry.Subject.Valid() || seen[token] {
			return nil, fmt.Errorf("invalid authenticated runtime identity")
		}
		seen[token] = true
		a.identities = append(a.identities, struct {
			token   string
			subject orchestrator.Subject
		}{token, entry.Subject})
	}
	if len(a.identities) == 0 {
		return nil, fmt.Errorf("runtime identities required")
	}
	return a, nil
}
func (a *EnvironmentAuth) Authenticate(_ context.Context, r *http.Request) (orchestrator.Subject, error) {
	header := r.Header.Get("Authorization")
	if !strings.HasPrefix(header, "Bearer ") {
		return orchestrator.Subject{}, fmt.Errorf("authentication required")
	}
	token := strings.TrimPrefix(header, "Bearer ")
	for _, entry := range a.identities {
		if subtle.ConstantTimeCompare([]byte(token), []byte(entry.token)) == 1 {
			return entry.subject, nil
		}
	}
	return orchestrator.Subject{}, fmt.Errorf("authentication failed")
}
