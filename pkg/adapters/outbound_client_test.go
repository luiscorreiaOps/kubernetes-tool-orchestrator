package adapters

import (
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func TestOutboundClientHelper(t *testing.T) {
	client, err := OutboundClient(egress.Config{}, time.Second)
	if err != nil || client.Timeout != time.Second || client.CheckRedirect(nil, nil) == nil {
		t.Fatal(client, err)
	}
	if _, err := OutboundClient(egress.Config{ProxyURL: "ftp://proxy"}, time.Second); err == nil {
		t.Fatal("invalid outbound policy accepted")
	}
}
