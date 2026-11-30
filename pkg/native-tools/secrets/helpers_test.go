package secrets

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

const testValue = "sk-live-4b3a2c1d-0e9f-value"

func writeFile(t *testing.T, name, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if e := os.WriteFile(path, []byte(content), mode); e != nil || os.Chmod(path, mode) != nil {
		t.Fatal(e)
	}
	return path
}

func keyFile(t *testing.T) string {
	t.Helper()
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return writeFile(t, "handle.key", base64.StdEncoding.EncodeToString(key)+"\n", 0o600)
}

// backendServer is a TLS server trusted through the outbound CA file it
// returns. It also answers the Pod Identity credential request (GET /creds).
type backendServer struct {
	server   *httptest.Server
	outbound egress.Config
	mu       sync.Mutex
	requests []*http.Request
	bodies   []string
}

func (b *backendServer) record(r *http.Request, body []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.requests = append(b.requests, r.Clone(r.Context()))
	b.bodies = append(b.bodies, string(body))
}

func (b *backendServer) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.requests)
}

func newBackendServer(t *testing.T, handler func(http.ResponseWriter, *http.Request, []byte)) *backendServer {
	t.Helper()
	b := &backendServer{}
	b.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/creds" {
			expires := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
			_, _ = io.WriteString(w, `{"AccessKeyId":"AKIDEXAMPLE","SecretAccessKey":"wJalrXUtnFEMI","Token":"session-token","Expiration":"`+expires+`"}`)
			return
		}
		body, _ := io.ReadAll(r.Body)
		b.record(r, body)
		handler(w, r, body)
	}))
	t.Cleanup(b.server.Close)
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: b.server.Certificate().Raw})
	b.outbound = egress.Config{CAFile: writeFile(t, "ca.pem", string(certificate), 0o600)}
	return b
}

// useAWSIdentity points workload identity at the server's credential path.
func useAWSIdentity(t *testing.T, b *backendServer) { t.Helper(); useAWSIdentityPath(t, b, "/creds") }

func useAWSIdentityPath(t *testing.T, b *backendServer, path string) {
	t.Helper()
	token := writeFile(t, "pod-identity-token", "pod-identity", 0o600)
	old := awsEnvironment
	t.Cleanup(func() { awsEnvironment = old })
	awsEnvironment = awssig.Environment{Lookup: func(name string) (string, bool) {
		value, ok := map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": b.server.URL + path, "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": token}[name]
		return value, ok
	}}
}

func answer(status int, body string) func(http.ResponseWriter, *http.Request, []byte) {
	return func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func secretString(value string) string {
	b, _ := json.Marshal(map[string]string{"SecretString": value})
	return string(b)
}

const (
	secretARNValue = "arn:aws:secretsmanager:us-east-1:123456789012:secret:billing-api-AbCdEf"
	tool           = "billing.lookup"
	target         = "billing"
)

func baseAlias() AliasConfig {
	return AliasConfig{Inject: InjectConfig{Header: "X-Api-Key"}, Targets: []string{target}, Tools: []string{tool}}
}

func smConfig(t *testing.T, b *backendServer) Config {
	t.Helper()
	alias := baseAlias()
	alias.Backend, alias.SecretID = "aws", secretARNValue
	return Config{HandleKeyFile: keyFile(t), Backends: map[string]BackendConfig{"aws": {Kind: KindSecretsManager, Region: "us-east-1", Endpoint: b.server.URL, Outbound: b.outbound}}, Aliases: map[string]AliasConfig{"billing": alias}}
}

func newBroker(t *testing.T, c Config) *Broker {
	t.Helper()
	if e := c.validate(); e != nil {
		t.Fatal(e)
	}
	broker, e := New(c, Options{})
	if e != nil {
		t.Fatal(e)
	}
	return broker
}

func reason(e error) string {
	if e == nil {
		return ""
	}
	if !strings.Contains(e.Error(), "secret handle unavailable") {
		return "unexpected message: " + e.Error()
	}
	return secretErrorReason(e)
}
