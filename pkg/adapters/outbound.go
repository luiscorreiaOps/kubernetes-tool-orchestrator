package adapters

import (
	"net/http"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// OutboundClient is a bounded client whose connections follow the outbound
// (proxy, CA, destination) policy; redirects are never followed.
func OutboundClient(outbound egress.Config, timeout time.Duration) (*http.Client, error) {
	policy, e := egress.New(outbound)
	if e != nil {
		return nil, e
	}
	transport := boundedTransport()
	policy.Apply(transport)
	return &http.Client{Timeout: timeout, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}
