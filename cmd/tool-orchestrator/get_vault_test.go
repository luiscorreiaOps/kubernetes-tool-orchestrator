package main

import (
	"bytes"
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

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const vaultValue = "vault-api-key-7c6b5a4d3e2f"

// lockedBuffer is a writer the audit goroutine and the test share.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func privateFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if e := os.WriteFile(path, []byte(content), 0o600); e != nil {
		t.Fatal(e)
	}
	return path
}

// secretsBlock is a vault_kv2 alias for the fixture tool on the "http" target.
func secretsBlock(t *testing.T, address, caFile string, targets ...string) json.RawMessage {
	t.Helper()
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return raw(map[string]any{
		"handle_key_file": privateFile(t, "handle.key", base64.StdEncoding.EncodeToString(key)),
		"backends": map[string]any{"vault": map[string]any{"kind": "vault_kv2", "address": address, "outbound": map[string]any{"ca_file": caFile},
			"kubernetes_auth": map[string]any{"role": "kto", "token_file": privateFile(t, "sa-token", "projected")}}},
		"aliases": map[string]any{"echo-key": map[string]any{"backend": "vault", "mount": "secret", "path": "echo", "field": "key", "inject": map[string]any{"header": "X-Api-Key"}, "targets": targets, "tools": []string{"echo"}}},
	})
}

func TestConfiguredSecretsValidation(t *testing.T) {
	c := configFixture(t)
	proxy := proxyFixture(t)
	if broker, e := configuredSecrets(c, proxy, nil); broker != nil || e != nil {
		t.Fatal("enabled without configuration")
	}
	c.Secrets = secretsBlock(t, "https://vault.internal", "", "http")
	if broker, e := configuredSecrets(c, proxy, nil); broker == nil || e != nil {
		t.Fatal(e)
	}
	if broker, e := configuredSecrets(c, proxy, &orchestrator.LargeResultOptions{Self: "10.0.0.5:8443"}); broker == nil || e != nil {
		t.Fatal(e)
	}
	failures := map[string]func(*orchestrator.ServiceConfig) orchestrator.Executor{
		"cli mode": func(c *orchestrator.ServiceConfig) orchestrator.Executor {
			c.Mode = "cli-controller"
			return &adapters.KubernetesCLI{}
		},
		"unknown field": func(c *orchestrator.ServiceConfig) orchestrator.Executor {
			c.Secrets = json.RawMessage(`{"handle_key_file":"/k","root_token":"s.x"}`)
			return proxy
		},
		"unknown target": func(c *orchestrator.ServiceConfig) orchestrator.Executor {
			c.Secrets = secretsBlock(t, "https://vault.internal", "", "missing")
			return proxy
		},
		"private toolorchestrator target": func(c *orchestrator.ServiceConfig) orchestrator.Executor {
			c.Secrets = secretsBlock(t, "https://vault.internal", "", "cli")
			x, _ := adapters.NewProxyExecutor(map[string]adapters.Target{"cli": {Kind: "toolorchestrator", URL: "http://cli.tools.svc"}})
			return x
		},
		"missing key file": func(c *orchestrator.ServiceConfig) orchestrator.Executor {
			block := secretsBlock(t, "https://vault.internal", "", "http")
			c.Secrets = bytes.Replace(block, []byte("handle.key"), []byte("absent.key"), 1)
			return proxy
		},
	}
	for name, change := range failures {
		c := configFixture(t)
		c.Secrets = secretsBlock(t, "https://vault.internal", "", "http")
		executor := change(&c)
		if _, e := configuredSecrets(c, executor, nil); e == nil {
			t.Fatal("accepted:", name)
		}
	}
	c = configFixture(t)
	c.Secrets = secretsBlock(t, "https://vault.internal", "", "missing")
	if _, e := build(c); e == nil {
		t.Fatal("build accepted an invalid secrets block")
	}
	c = configFixture(t)
	c.ResultReveal = map[string][]string{"echo": {"token"}}
	if _, e := build(c); e == nil {
		t.Fatal("build accepted an invalid result_reveal")
	}
}

// TestServiceLogsNeverCarryTheSecret runs the whole service with get_vault
// and checks every byte it writes (audit lines, warnings) and every answer.
func TestServiceLogsNeverCarryTheSecret(t *testing.T) {
	vault := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/login") {
			_, _ = io.WriteString(w, `{"auth":{"client_token":"hvs.cmd","lease_duration":60}}`)
			return
		}
		_, _ = io.WriteString(w, `{"data":{"data":{"key":"`+vaultValue+`"}}}`)
	}))
	defer vault.Close()
	var injected string
	tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		injected = r.Header.Get("X-Api-Key")
		_, _ = io.WriteString(w, `{"echo":"`+injected+`"}`)
	}))
	defer tool.Close()
	logs := &lockedBuffer{}
	oldAudit, oldWarnings := auditOutput, configWarnings
	auditOutput, configWarnings = func() io.Writer { return logs }, logs
	defer func() { auditOutput, configWarnings = oldAudit, oldWarnings }()
	c := configFixture(t)
	c.Targets = raw(map[string]adapters.Target{"http": {Kind: "http", URL: tool.URL}})
	ca := privateFile(t, "ca.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: vault.Certificate().Raw})))
	c.Secrets = secretsBlock(t, vault.URL, ca, "http")
	var registry providerConfig
	_ = json.Unmarshal(c.Registry, &registry)
	registry.Snapshot.Tools[0].Definition.SecretAliases = []string{"echo-key"}
	c.Registry = raw(registry)
	handler, e := build(c)
	if e != nil {
		t.Fatal(e)
	}
	server := handler.(*orchestrator.Server)
	go server.Background(t.Context())
	post := func(path, body string) string {
		w := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer runtime-context-bound-token")
		server.ServeHTTP(w, request)
		return w.Body.String()
	}
	var g orchestrator.VaultGrant
	if json.Unmarshal([]byte(post("/v1/get-vault", `{"alias":"echo-key","tool_id":"echo"}`)), &g) != nil || g.State != "granted" {
		t.Fatal(g)
	}
	answer := post("/v1/execute", `{"tool_id":"echo","version":"1","arguments":{},"secret_handles":["`+g.Handle+`"]}`)
	if injected != vaultValue || strings.Contains(answer, vaultValue) {
		t.Fatal("injection or masking", injected, answer)
	}
	metrics := httptest.NewRecorder()
	server.ExtraMetrics(metrics)
	if !strings.Contains(metrics.Body.String(), `tool_orchestrator_secret_resolutions_total{backend_kind="vault_kv2",outcome="resolved"} 1`) {
		t.Fatal(metrics.Body.String())
	}
	deadline := time.Now().Add(2 * time.Second)
	for strings.Count(logs.String(), "\n") < 4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !strings.Contains(logs.String(), `"component":"secret-resolve"`) || strings.Contains(logs.String(), vaultValue) || strings.Contains(logs.String(), g.Handle) || strings.Contains(logs.String(), "hvs.cmd") {
		t.Fatal("service logs", logs.String())
	}
}
