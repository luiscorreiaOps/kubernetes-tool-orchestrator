package pulse

import (
	"testing"
	"time"
)

// Every documented probe cause, credential_token included, survives a peer
// view merged into the cluster view.
func TestPeerProbeCausesSurviveClusterMerge(t *testing.T) {
	r, _, _ := stateRegistry(t)
	failed := time.Unix(300, 0)
	for _, cause := range []string{CauseTimeout, CauseConnection, CauseTLS, CauseProxy, CauseEgressDenied, CauseCredentialFile, CauseCredentialToken, CauseRequest} {
		local, e := r.Local("")
		if e != nil {
			t.Fatal(e)
		}
		peer := View{Resources: []Status{{ID: "model", State: StateOffline, Reason: ReasonConsecutiveFailures, LastFailure: &failed, LastFailureCause: cause}}}
		merged := r.Merge(local, []View{peer})
		found := false
		for _, status := range merged.Resources {
			if status.ID == "model" {
				found = true
				if status.LastFailureCause != cause {
					t.Fatalf("peer cause %q dropped from the cluster view: %q", cause, status.LastFailureCause)
				}
			}
		}
		if !found {
			t.Fatal("resource missing from merged view")
		}
	}
}
