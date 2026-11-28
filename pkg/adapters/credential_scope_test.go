package adapters

import (
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"testing"
)

func TestLocalCredentialKeysRejectScopeCollisions(t *testing.T) {
	t.Setenv("COLLISION_FIXTURE", "local-fixture-credential")
	provider := EnvironmentCredentials{Variables: map[string]string{"tenant-a/user/alice/secret": "COLLISION_FIXTURE"}}
	for _, owner := range []orchestrator.Subject{
		{TenantID: "tenant-a/user", ActorID: "alice", AgentID: "agent", SessionID: "chat"},
		{TenantID: "tenant-a", ActorID: "user/alice", AgentID: "agent", SessionID: "chat"}, {},
	} {
		if _, e := provider.ResolveTool(t.Context(), owner, orchestrator.Definition{Entry: orchestrator.Entry{ID: "tool"}, SecretRef: "secret"}); e == nil {
			t.Fatal("ambiguous credential scope accepted")
		}
	}
}
