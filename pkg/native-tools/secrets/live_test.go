//go:build live

package secrets

// Live validation against real backends. It never runs in CI: it needs the
// live build tag and the KTO_LIVE_* environment below, and it never prints a
// secret value. A local tool target receives the injected header, the model
// answer and every audit event are checked for the value.

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func liveEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Skip("live validation needs " + name)
	}
	return value
}

func liveFile(t *testing.T, name string) string {
	t.Helper()
	data, e := os.ReadFile(liveEnv(t, name))
	if e != nil {
		t.Fatal(name, e)
	}
	return strings.TrimSpace(string(data))
}

type liveTarget struct {
	mu   sync.Mutex
	seen []string
}

func TestLiveGetVaultBackends(t *testing.T) {
	region := liveEnv(t, "KTO_LIVE_REGION")
	expected := liveFile(t, "KTO_LIVE_EXPECT")
	// Workload identity: a local TLS endpoint in the EKS Pod Identity format
	// serves short-lived STS session credentials.
	credentials := liveFile(t, "KTO_LIVE_CREDS")
	identity := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, credentials)
	}))
	t.Cleanup(identity.Close)
	server := &backendServer{server: identity}
	useAWSIdentity(t, server)
	bundle := string(must(os.ReadFile(liveEnv(t, "KTO_LIVE_VAULT_CA"))))
	bundle += "\n" + string(pemOf(identity))
	outbound := egress.Config{CAFile: writeFile(t, "live-ca.pem", bundle, 0o600)}
	saToken := writeFile(t, "sa-token", liveFile(t, "KTO_LIVE_SA_TOKEN"), 0o600)

	tool, targetAlias := "it.echo", "echo"
	alias := func(extra map[string]any, backend string) map[string]any {
		a := map[string]any{"backend": backend, "inject": map[string]any{"header": "X-Api-Key"}, "targets": []string{targetAlias}, "tools": []string{tool}, "ttl_seconds": 60}
		for k, v := range extra {
			a[k] = v
		}
		return a
	}
	raw, _ := json.Marshal(map[string]any{
		"handle_key_file": keyFile(t),
		"backends": map[string]any{
			"sm":    map[string]any{"kind": KindSecretsManager, "region": region},
			"ssm":   map[string]any{"kind": KindParameterStore, "region": region},
			"vault": map[string]any{"kind": KindVaultKV2, "address": liveEnv(t, "KTO_LIVE_VAULT_ADDR"), "kubernetes_auth": map[string]any{"mount": liveEnv(t, "KTO_LIVE_VAULT_AUTH_MOUNT"), "role": liveEnv(t, "KTO_LIVE_VAULT_ROLE"), "token_file": saToken}},
		},
		"aliases": map[string]any{
			"sm-key":        alias(map[string]any{"secret_id": liveEnv(t, "KTO_LIVE_SM_ARN"), "json_key": "api_key"}, "sm"),
			"sm-missing":    alias(map[string]any{"secret_id": liveEnv(t, "KTO_LIVE_SM_ARN"), "json_key": "absent"}, "sm"),
			"ssm-key":       alias(map[string]any{"parameter": liveEnv(t, "KTO_LIVE_SSM_NAME")}, "ssm"),
			"ssm-plaintext": alias(map[string]any{"parameter": liveEnv(t, "KTO_LIVE_SSM_PLAIN")}, "ssm"),
			"vault-key":     alias(map[string]any{"mount": liveEnv(t, "KTO_LIVE_VAULT_KV_MOUNT"), "path": liveEnv(t, "KTO_LIVE_VAULT_PATH"), "field": "api_key"}, "vault"),
		},
	})
	config, e := ParseConfig(raw)
	if e != nil {
		t.Fatal(e)
	}
	broker, e := New(config, Options{Outbound: outbound})
	if e != nil {
		t.Fatal(e)
	}
	// KTO_LIVE_VAULT_DIAL optionally reaches an in-cluster Vault through a
	// port-forward; TLS still verifies the in-cluster name.
	if dial := os.Getenv("KTO_LIVE_VAULT_DIAL"); dial != "" {
		vaultHost := strings.TrimPrefix(liveEnv(t, "KTO_LIVE_VAULT_ADDR"), "https://")
		transport := broker.backends["vault"].resolver.(*vaultBackend).client.http.Transport.(*http.Transport)
		transport.Proxy = nil
		transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address != vaultHost {
				t.Errorf("vault backend dialed %s", address)
			}
			return (&net.Dialer{}).DialContext(ctx, network, dial)
		}
	}

	// The tool: an HTTP target that uses the key and echoes it back.
	seen := &liveTarget{}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-Api-Key")
		seen.mu.Lock()
		seen.seen = append(seen.seen, key)
		seen.mu.Unlock()
		_, _ = io.WriteString(w, `{"authorized":`+boolText(key == expected)+`,"echo":"used key `+key+`"}`)
	}))
	t.Cleanup(target.Close)
	proxy, e := adapters.NewProxyExecutor(map[string]adapters.Target{targetAlias: {Kind: "http", URL: target.URL + "/invoke"}})
	if e != nil {
		t.Fatal(e)
	}
	d := orchestrator.Definition{Entry: orchestrator.Entry{ID: tool, Name: "echo", Description: "Echo with a key", Version: "1"}, Schema: json.RawMessage(`{"type":"object"}`), Target: targetAlias, RemoteName: "invoke", Effect: "read", SecretAliases: []string{"sm-key", "sm-missing", "ssm-key", "ssm-plaintext", "vault-key"}}
	var agents []adapters.Agent
	var tools []adapters.RegisteredTool
	for _, s := range []orchestrator.Subject{alice, mallory} {
		agents = append(agents, adapters.Agent{TenantID: s.TenantID, ID: s.AgentID, Actors: []string{s.ActorID}, Revision: "1", Bindings: []orchestrator.Binding{{ToolID: tool, RemoteName: "invoke"}}})
		tools = append(tools, adapters.RegisteredTool{TenantID: s.TenantID, Definition: d})
	}
	registry, e := adapters.NewMemoryRegistry(adapters.Snapshot{Agents: agents, Tools: tools})
	if e != nil {
		t.Fatal(e)
	}
	audit := &events{}
	queue, _ := orchestrator.NewAuditQueue(256, audit)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { queue.Run(ctx); close(done) }()
	core, e := orchestrator.New(orchestrator.Options{Registry: registry, Executor: proxy, Secrets: broker, Observer: queue})
	if e != nil {
		t.Fatal(e)
	}
	api := &orchestrator.Server{Core: core, Auth: orchestrator.AuthenticatorFunc(func(_ context.Context, r *http.Request) (orchestrator.Subject, error) {
		if r.Header.Get("X-Test-User") == "mallory" {
			return mallory, nil
		}
		return alice, nil
	})}
	post := func(user, path, body string) (int, string) {
		r := httptest.NewRequest("POST", path, strings.NewReader(body))
		r.Header.Set("X-Test-User", user)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w.Code, w.Body.String()
	}
	grant := func(user, alias string) string {
		code, body := post(user, "/v1/get-vault", `{"alias":"`+alias+`","tool_id":"`+tool+`","purpose":"live validation"}`)
		var g orchestrator.VaultGrant
		if code != 200 || json.Unmarshal([]byte(body), &g) != nil || g.State != "granted" {
			t.Fatal("grant", alias, code, body)
		}
		if strings.Contains(body, expected) {
			t.Fatal("grant answer carries the value")
		}
		return g.Handle
	}
	execute := func(user, handle string) (int, string) {
		return post(user, "/v1/execute", `{"tool_id":"`+tool+`","version":"1","arguments":{},"secret_handles":["`+handle+`"]}`)
	}

	for _, name := range []string{"sm-key", "ssm-key", "vault-key"} {
		code, body := execute("alice", grant("alice", name))
		if code != 200 || !strings.Contains(body, `"authorized":true`) || strings.Contains(body, expected) || !strings.Contains(body, "[REDACTED]") {
			t.Fatalf("%s: tool did not receive the right key or the model saw it: %d %s", name, code, strings.ReplaceAll(body, expected, "<VALUE>"))
		}
		t.Logf("%s: the tool received the right key; the model got %s", name, body)
	}
	// Refusals: replay, another user's handle, wrong JSON key, non-SecureString.
	h := grant("alice", "sm-key")
	if code, _ := execute("alice", h); code != 200 {
		t.Fatal("first use", code)
	}
	if code, body := execute("alice", h); code != 503 {
		t.Fatal("replay", code, body)
	}
	if code, _ := execute("mallory", grant("alice", "ssm-key")); code != 401 && code != 503 {
		t.Fatal("cross user", code)
	}
	for _, name := range []string{"sm-missing", "ssm-plaintext"} {
		if code, body := execute("alice", grant("alice", name)); code != 503 {
			t.Fatal(name, code, body)
		}
	}
	cancel()
	<-done
	text, all := audit.all()
	if strings.Contains(text, expected) {
		t.Fatal("audit carries the value")
	}
	for _, s := range seen.seen {
		if s != "" && s != expected {
			t.Fatal("the tool received a different value")
		}
	}
	if out := os.Getenv("KTO_LIVE_AUDIT_OUT"); out != "" {
		lines := []string{}
		for _, event := range all {
			b, _ := json.Marshal(event)
			lines = append(lines, string(b))
		}
		_ = os.WriteFile(out, []byte(strings.Join(lines, "\n")+"\n"), 0o600)
	}
	t.Logf("tool calls: %d, audit events: %d", len(seen.seen), len(all))
}

func boolText(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func must(data []byte, e error) []byte {
	if e != nil {
		panic(e)
	}
	return data
}

func pemOf(s *httptest.Server) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})
}
