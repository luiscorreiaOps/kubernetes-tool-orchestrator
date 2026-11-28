package adapters

import (
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"net/http"
	"testing"
)

func TestRemoteToolNameCollisionCannotGrantCLISkill(t *testing.T) {
	k := fakeCLI(func(*http.Request) (int, string, error) {
		t.Fatal("non-CLI tool created a session pod")
		return 0, "", nil
	})
	for _, target := range []string{"http", "mcp", ""} {
		definition := orchestrator.Definition{Target: target, RemoteName: "approved"}
		if _, e := k.Execute(t.Context(), testSubject, definition, json.RawMessage(`{"argv":["echo"]}`), ""); e == nil {
			t.Fatal("remote name collision granted a CLI skill")
		}
	}
}
