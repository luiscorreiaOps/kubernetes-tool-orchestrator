package adapters

import (
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"testing"
)

func TestOutboundProxyConfigurationRejectsInvalidServiceAndToolProfiles(t *testing.T) {
	invalid := egress.Config{ProxyURL: "http://proxy.example"}
	if _, e := NewRemoteWithEgress("https://service.example", "TOKEN_ENV", invalid); e == nil {
		t.Fatal("invalid service outbound profile")
	}
	if _, e := NewProxyExecutorWithEgress(map[string]Target{"worker": {Kind: "http", URL: "https://worker.example"}}, invalid); e == nil {
		t.Fatal("invalid tool outbound profile")
	}
}
