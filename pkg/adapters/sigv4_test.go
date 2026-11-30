package adapters

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func podIdentity(t *testing.T, url string) {
	t.Helper()
	original := awsEnvironment
	awsEnvironment = awssig.Environment{
		Lookup: func(name string) (string, bool) {
			value, ok := map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": url, "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": "/agent-token"}[name]
			return value, ok
		},
		ReadFile: func(string) ([]byte, error) { return []byte("agent-token"), nil },
	}
	t.Cleanup(func() { awsEnvironment = original })
}

func TestSigV4TargetsAreSignedWithWorkloadIdentity(t *testing.T) {
	var fail atomic.Bool
	credentials := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() || r.Header.Get("Authorization") != "agent-token" {
			w.WriteHeader(500)
			return
		}
		_, _ = w.Write([]byte(`{"AccessKeyId":"ASIAPOD","SecretAccessKey":"secret","Token":"session","Expiration":"` + time.Now().Add(time.Minute).UTC().Format(time.RFC3339) + `"}`))
	}))
	defer credentials.Close()
	var signed atomic.Int32
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=ASIAPOD/") || !strings.Contains(auth, "/us-east-1/bedrock-agentcore/aws4_request") || r.Header.Get("X-Amz-Security-Token") != "session" || r.Header.Get("X-User-Token") != "user-jwt" {
			t.Error("request not signed as expected", r.Header)
		}
		signed.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer target.Close()
	podIdentity(t, credentials.URL)
	x, err := NewProxyExecutor(map[string]Target{"gateway": {Kind: targetKindHTTP, URL: target.URL, CredentialHeaders: []string{"X-User-Token"}, AWSSigV4: &SigV4Target{Service: "bedrock-agentcore", Region: "us-east-1"}}})
	if err != nil {
		t.Fatal(err)
	}
	x.client.Transport = target.Client().Transport
	if _, err := x.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "gateway", RemoteName: "tool"}, []byte(`{}`), "user-jwt"); err != nil || signed.Load() != 1 {
		t.Fatal(err, signed.Load())
	}
	fail.Store(true)
	x.signers["us-east-1"] = mustProvider(t, x, credentials.URL)
	if _, err := x.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "gateway", RemoteName: "tool"}, []byte(`{}`), "user-jwt"); orchestrator.Code(err) != "execution_failed" || signed.Load() != 1 {
		t.Fatal("unsigned or failed-credential request sent", err, signed.Load())
	}
}

func mustProvider(t *testing.T, x *ProxyExecutor, url string) *awssig.Provider {
	t.Helper()
	podIdentity(t, url)
	p, err := awssig.FromEnvironment(x.client, "us-east-1", awsEnvironment)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSigV4TargetValidation(t *testing.T) {
	podIdentity(t, "https://credentials.example/v1")
	scope := &SigV4Target{Service: "bedrock-agentcore", Region: "us-east-1"}
	for name, target := range map[string]Target{
		"plain http":      {Kind: targetKindHTTP, URL: "http://gateway.example/mcp", AWSSigV4: scope},
		"forwarding kind": {Kind: targetKindToolOrchestrator, URL: "https://controller.example", AWSSigV4: scope},
		"bad region":      {Kind: targetKindMCP, URL: "https://gateway.example/mcp", AWSSigV4: &SigV4Target{Service: "bedrock-agentcore", Region: "moon"}},
		"no service":      {Kind: targetKindMCP, URL: "https://gateway.example/mcp", AWSSigV4: &SigV4Target{Region: "us-east-1"}},
	} {
		if _, err := NewProxyExecutor(map[string]Target{"t": target}); err == nil {
			t.Fatal(name)
		}
	}
	if _, err := NewProxyExecutor(map[string]Target{"a": {Kind: targetKindMCP, URL: "https://a.example/mcp", AWSSigV4: scope}, "b": {Kind: targetKindHTTP, URL: "https://b.example", AWSSigV4: scope}}); err != nil {
		t.Fatal("two targets in one region", err)
	}
	awsEnvironment = awssig.Environment{Lookup: func(string) (string, bool) { return "", false }, ReadFile: func(string) ([]byte, error) { return nil, errors.New("none") }}
	if _, err := NewProxyExecutor(map[string]Target{"t": {Kind: targetKindMCP, URL: "https://gateway.example/mcp", AWSSigV4: scope}}); err == nil || !strings.Contains(err.Error(), "workload identity") {
		t.Fatal("signed target accepted without workload identity", err)
	}
}
