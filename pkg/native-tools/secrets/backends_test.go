package secrets

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func resolve(t *testing.T, b *Broker, alias string) (orchestrator.SecretHeader, error) {
	t.Helper()
	return b.Resolve(t.Context(), alias)
}

func TestSecretsManagerRequestShapeAndValue(t *testing.T) {
	server := newBackendServer(t, answer(200, secretString(testValue)))
	useAWSIdentity(t, server)
	c := smConfig(t, server)
	alias := c.Aliases["billing"]
	alias.VersionStage = "AWSPREVIOUS"
	c.Aliases["billing"] = alias
	b := newBroker(t, c)
	header, e := resolve(t, b, "billing")
	if e != nil || header.Name != "X-Api-Key" || string(header.Value) != testValue {
		t.Fatal(header, e)
	}
	request := server.requests[0]
	if request.Method != http.MethodPost || request.URL.Path != "/" || request.Header.Get("X-Amz-Target") != "secretsmanager.GetSecretValue" || request.Header.Get("Content-Type") != "application/x-amz-json-1.1" || request.Header.Get("X-Amz-Security-Token") != "session-token" {
		t.Fatal("request shape", request.Header)
	}
	authorization := request.Header.Get("Authorization")
	if !strings.HasPrefix(authorization, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/") || !strings.Contains(authorization, "/us-east-1/secretsmanager/aws4_request") || !strings.Contains(authorization, "x-amz-target") {
		t.Fatal("signature", authorization)
	}
	if server.bodies[0] != `{"SecretId":"`+secretARNValue+`","VersionStage":"AWSPREVIOUS"}` {
		t.Fatal(server.bodies[0])
	}
}

func TestSecretsManagerVersionIDJSONKeyAndTypes(t *testing.T) {
	var body atomic.Value
	server := newBackendServer(t, func(w http.ResponseWriter, _ *http.Request, _ []byte) { _, _ = io.WriteString(w, body.Load().(string)) })
	useAWSIdentity(t, server)
	c := smConfig(t, server)
	alias := c.Aliases["billing"]
	alias.VersionID, alias.JSONKey = strings.Repeat("a", 36), "api_key"
	c.Aliases["billing"] = alias
	b := newBroker(t, c)
	body.Store(secretString(`{"api_key":"` + testValue + `","other":1}`))
	if header, e := resolve(t, b, "billing"); e != nil || string(header.Value) != testValue || !strings.Contains(server.bodies[0], `"VersionId":"`+strings.Repeat("a", 36)+`"`) {
		t.Fatal(header, e, server.bodies[0])
	}
	for answerBody, want := range map[string]string{
		secretString(`{"other":"x"}`):      "value_type_mismatch",
		secretString(`not json`):           "value_type_mismatch",
		`{"SecretBinary":"AAEC"}`:          "value_type_mismatch",
		`{"SecretString":`:                 "response_invalid",
		secretString(`{"api_key":" x"}`):   "value_invalid",
		secretString(`{"api_key":"a\nb"}`): "value_invalid",
		secretString(`{"api_key":"` + strings.Repeat("x", orchestrator.MaxSecretValueBytes+1) + `"}`): "value_invalid",
	} {
		body.Store(answerBody)
		if _, e := resolve(t, b, "billing"); reason(e) != want {
			t.Fatal(answerBody[:min(len(answerBody), 60)], e)
		}
	}
}

func TestParameterStoreTypesVersionsAndLabels(t *testing.T) {
	var body atomic.Value
	server := newBackendServer(t, func(w http.ResponseWriter, _ *http.Request, _ []byte) { _, _ = io.WriteString(w, body.Load().(string)) })
	useAWSIdentity(t, server)
	alias := baseAlias()
	alias.Backend, alias.Parameter, alias.ParameterVersion = "ssm", "/billing/api-key", 3
	labeled := baseAlias()
	labeled.Backend, labeled.Parameter, labeled.ParameterLabel, labeled.ParameterType = "ssm", "/billing/plain", "prod", "String"
	labeled.Inject = InjectConfig{Header: "Authorization", Format: "bearer"}
	b := newBroker(t, Config{HandleKeyFile: keyFile(t), Backends: map[string]BackendConfig{"ssm": {Kind: KindParameterStore, Region: "us-east-1", Endpoint: server.server.URL + "/", Outbound: server.outbound}}, Aliases: map[string]AliasConfig{"secure": alias, "plain": labeled}})
	body.Store(`{"Parameter":{"Type":"SecureString","Value":"` + testValue + `"}}`)
	if header, e := resolve(t, b, "secure"); e != nil || string(header.Value) != testValue {
		t.Fatal(header, e)
	}
	if server.requests[0].Header.Get("X-Amz-Target") != "AmazonSSM.GetParameter" || !strings.Contains(server.requests[0].Header.Get("Authorization"), "/us-east-1/ssm/aws4_request") || server.bodies[0] != `{"Name":"/billing/api-key:3","WithDecryption":true}` {
		t.Fatal(server.requests[0].Header, server.bodies[0])
	}
	// A String parameter where a SecureString is expected is refused, and
	// the reverse too.
	body.Store(`{"Parameter":{"Type":"String","Value":"` + testValue + `"}}`)
	if _, e := resolve(t, b, "secure"); reason(e) != "value_type_mismatch" {
		t.Fatal(e)
	}
	header, e := resolve(t, b, "plain")
	if e != nil || header.Name != "Authorization" || string(header.Value) != "Bearer "+testValue || server.bodies[2] != `{"Name":"/billing/plain:prod","WithDecryption":true}` {
		t.Fatal(header, e, server.bodies[2])
	}
	body.Store(`{"Parameter":{"Type":"SecureString","Value":"` + testValue + `"}}`)
	if _, e = resolve(t, b, "plain"); reason(e) != "value_type_mismatch" {
		t.Fatal(e)
	}
	body.Store(`{"Parameter":{"Type":"SecureString"}}`)
	if _, e = resolve(t, b, "secure"); reason(e) != "value_type_mismatch" {
		t.Fatal(e)
	}
	body.Store(`{"__type":"ParameterNotFound"`)
	if _, e = resolve(t, b, "secure"); reason(e) != "response_invalid" {
		t.Fatal(e)
	}
	rejecting := newBackendServer(t, answer(400, `{"__type":"ParameterNotFound","message":"`+testValue+`"}`))
	useAWSIdentity(t, rejecting)
	missing := newBroker(t, Config{HandleKeyFile: keyFile(t), Backends: map[string]BackendConfig{"ssm": {Kind: KindParameterStore, Region: "us-east-1", Endpoint: rejecting.server.URL, Outbound: rejecting.outbound}}, Aliases: map[string]AliasConfig{"secure": alias}})
	if _, e = resolve(t, missing, "secure"); reason(e) != "backend_rejected" || strings.Contains(e.Error(), testValue) {
		t.Fatal(e)
	}
	var metrics bytes.Buffer
	b.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), `backend_kind="aws_ssm_parameter_store",outcome="resolved"`) || !strings.Contains(metrics.String(), `outcome="value_type_mismatch"`) {
		t.Fatal(metrics.String())
	}
}

func TestAWSDefaultEndpointAndIdentity(t *testing.T) {
	server := newBackendServer(t, answer(200, "{}"))
	useAWSIdentity(t, server)
	c, _ := newClient(BackendConfig{}, egress.Config{})
	for kind, want := range map[string]string{KindSecretsManager: "https://secretsmanager.eu-west-1.amazonaws.com/", KindParameterStore: "https://ssm.eu-west-1.amazonaws.com/"} {
		a, e := newAWS(BackendConfig{Kind: kind, Region: "eu-west-1"}, c)
		if e != nil || a.endpoint != want {
			t.Fatal(kind, a, e)
		}
	}
	awsEnvironment = awssig.Environment{Lookup: func(string) (string, bool) { return "", false }}
	cfg := smConfig(t, server)
	if _, e := New(cfg, Options{}); e == nil || !strings.Contains(e.Error(), "workload identity") {
		t.Fatal(e)
	}
	// Credentials that cannot be obtained refuse the resolution.
	failing := newBackendServer(t, answer(500, ""))
	useAWSIdentityPath(t, failing, "/no-credentials")
	cfg.Backends["aws"] = BackendConfig{Kind: KindSecretsManager, Region: "us-east-1", Endpoint: failing.server.URL, Outbound: failing.outbound}
	if _, e := resolve(t, newBroker(t, cfg), "billing"); reason(e) != "backend_auth_failed" {
		t.Fatal(e)
	}
	cfg.Backends["aws"] = BackendConfig{Kind: KindSecretsManager, Region: "us-east-1", Outbound: egress.Config{ProxyURL: "ftp://proxy"}}
	if _, e := New(cfg, Options{}); e == nil {
		t.Fatal("invalid outbound accepted")
	}
}

// The vendor's error body is never part of the error, metrics or result.
func TestBackendFailuresAreControlled(t *testing.T) {
	const vendor = "AccessDeniedException: user arn:aws:iam::123:role/x leaked " + testValue
	var hits atomic.Int32
	other := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = io.WriteString(w, secretString(testValue))
	}))
	defer other.Close()
	cases := map[string]struct {
		handler func(http.ResponseWriter, *http.Request, []byte)
		reason  string
	}{
		"rejected with vendor body": {answer(400, vendor), "backend_rejected"},
		"redirect not followed": {func(w http.ResponseWriter, r *http.Request, _ []byte) {
			http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
		}, "backend_rejected"},
		"oversized answer": {answer(200, `{"SecretString":"`+strings.Repeat("x", maxResponseBytes)+`"}`), "response_too_large"},
		"aborted answer": {func(w http.ResponseWriter, _ *http.Request, _ []byte) {
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, `{"SecretString":`)
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}, "backend_unreachable"},
	}
	for name, test := range cases {
		server := newBackendServer(t, test.handler)
		useAWSIdentity(t, server)
		b := newBroker(t, smConfig(t, server))
		_, e := resolve(t, b, "billing")
		var metrics bytes.Buffer
		b.WriteMetrics(&metrics)
		if reason(e) != test.reason || strings.Contains(e.Error(), "AccessDenied") || strings.Contains(e.Error(), testValue) || strings.Contains(metrics.String(), "AccessDenied") || !strings.Contains(metrics.String(), `outcome="`+test.reason+`"`) {
			t.Fatal(name, e, metrics.String())
		}
	}
	if hits.Load() != 0 {
		t.Fatal("redirect followed")
	}
}

func TestTLSVerificationTimeoutAndConcurrency(t *testing.T) {
	release := make(chan struct{})
	server := newBackendServer(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
		_, _ = io.WriteString(w, secretString(testValue))
	})
	useAWSIdentity(t, server)
	// Without the server's CA the certificate is not trusted: unreachable.
	untrusted := smConfig(t, server)
	untrusted.Backends["aws"] = BackendConfig{Kind: KindSecretsManager, Region: "us-east-1", Endpoint: server.server.URL}
	awsBroker, e := New(untrusted, Options{Outbound: egress.Config{Direct: true}})
	if e != nil {
		t.Fatal(e)
	}
	// The workload-identity request crosses the same untrusted TLS: refused.
	if _, e = resolve(t, awsBroker, "billing"); reason(e) != "backend_auth_failed" {
		t.Fatal(e)
	}
	cfg := smConfig(t, server)
	cfg.Backends["aws"] = BackendConfig{Kind: KindSecretsManager, Region: "us-east-1", Endpoint: server.server.URL, Outbound: server.outbound, Concurrency: 1}
	b := newBroker(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, e = b.Resolve(ctx, "billing"); reason(e) != "backend_timeout" {
		t.Fatal(e)
	}
	// The only slot is busy: a second resolution gives up at its deadline.
	done := make(chan error, 1)
	go func() { _, e := b.Resolve(t.Context(), "billing"); done <- e }()
	deadline := time.Now().Add(2 * time.Second)
	for server.count() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	busy, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stop()
	if _, e = b.Resolve(busy, "billing"); reason(e) != "backend_overloaded" {
		t.Fatal(e)
	}
	close(release)
	if e = <-done; e != nil {
		t.Fatal(e)
	}
}

type vaultFixture struct {
	server      *backendServer
	logins      atomic.Int32
	reads       atomic.Int32
	loginStatus atomic.Int32
	lease       atomic.Int64
	readStatus  atomic.Int32
	denyOnce    atomic.Bool
	readBody    atomic.Value
}

func newVaultFixture(t *testing.T) *vaultFixture {
	t.Helper()
	f := &vaultFixture{}
	f.loginStatus.Store(200)
	f.lease.Store(60)
	f.readStatus.Store(200)
	f.readBody.Store(`{"data":{"data":{"api_key":"` + testValue + `"},"metadata":{"version":2}}}`)
	f.server = newBackendServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		if r.Header.Get("X-Vault-Namespace") != "team/a" {
			w.WriteHeader(400)
			return
		}
		if r.URL.Path == "/v1/auth/k8s/login" {
			f.logins.Add(1)
			var login map[string]string
			if json.Unmarshal(body, &login) != nil || login["role"] != "kto" || login["jwt"] != "projected-sa-token" {
				w.WriteHeader(400)
				return
			}
			w.WriteHeader(int(f.loginStatus.Load()))
			_, _ = io.WriteString(w, `{"auth":{"client_token":"hvs.token-`+string(rune('0'+f.logins.Load()))+`","lease_duration":`+jsonInt(f.lease.Load())+`}}`)
			return
		}
		f.reads.Add(1)
		if r.URL.Path != "/v1/secret/data/team/billing" || r.URL.Query().Get("version") != "2" || !strings.HasPrefix(r.Header.Get("X-Vault-Token"), "hvs.token-") {
			w.WriteHeader(404)
			return
		}
		if f.denyOnce.CompareAndSwap(true, false) {
			w.WriteHeader(403)
			return
		}
		w.WriteHeader(int(f.readStatus.Load()))
		_, _ = io.WriteString(w, f.readBody.Load().(string))
	})
	return f
}

func jsonInt(v int64) string { b, _ := json.Marshal(v); return string(b) }

func vaultConfig(t *testing.T, f *vaultFixture, tokenFile string) Config {
	t.Helper()
	alias := baseAlias()
	alias.Backend, alias.Mount, alias.Path, alias.Version, alias.Field = "vault", "secret", "team/billing", 2, "api_key"
	return Config{HandleKeyFile: keyFile(t), Backends: map[string]BackendConfig{"vault": {Kind: KindVaultKV2, Address: f.server.server.URL + "/", Namespace: "team/a", Outbound: f.server.outbound, KubernetesAuth: &KubernetesAuth{Role: "kto", Mount: "k8s", TokenFile: tokenFile}}}, Aliases: map[string]AliasConfig{"billing": alias}}
}

func TestVaultKubernetesLoginTokenReuseExpiryAndRevocation(t *testing.T) {
	f := newVaultFixture(t)
	b := newBroker(t, vaultConfig(t, f, writeFile(t, "token", "projected-sa-token\n", 0o600)))
	vault := b.backends["vault"].resolver.(*vaultBackend)
	now := time.Now()
	vault.now = func() time.Time { return now }
	for range 2 {
		if header, e := resolve(t, b, "billing"); e != nil || string(header.Value) != testValue {
			t.Fatal(header, e)
		}
	}
	if f.logins.Load() != 1 {
		t.Fatal("token not reused", f.logins.Load())
	}
	// At 90% of the lease the token is renewed by logging in again.
	now = now.Add(55 * time.Second)
	if _, e := resolve(t, b, "billing"); e != nil || f.logins.Load() != 2 {
		t.Fatal("no re-login on expiry", e, f.logins.Load())
	}
	// A token revoked before its TTL: one more login, then the read succeeds.
	f.denyOnce.Store(true)
	if _, e := resolve(t, b, "billing"); e != nil || f.logins.Load() != 3 {
		t.Fatal("no re-login after a rejected read", e)
	}
	vault.forget("other-token")
	f.readStatus.Store(403)
	if _, e := resolve(t, b, "billing"); reason(e) != "backend_rejected" || f.logins.Load() != 4 {
		t.Fatal(e, f.logins.Load())
	}
	f.readStatus.Store(200)
	for body, want := range map[string]string{`{"data":`: "response_invalid", `{"data":{"data":{"other":"x"}}}`: "value_type_mismatch", `{"data":{"data":{"api_key":7}}}`: "value_type_mismatch"} {
		f.readBody.Store(body)
		if _, e := resolve(t, b, "billing"); reason(e) != want {
			t.Fatal(body, e)
		}
	}
}

func TestVaultLoginFailures(t *testing.T) {
	f := newVaultFixture(t)
	token := writeFile(t, "token", "projected-sa-token", 0o600)
	// A Vault certificate that is not trusted (no CA configured) is refused.
	untrusted := vaultConfig(t, f, token)
	backend := untrusted.Backends["vault"]
	backend.Outbound = egress.Config{}
	untrusted.Backends["vault"] = backend
	if _, e := resolve(t, newBroker(t, untrusted), "billing"); reason(e) != "backend_unreachable" || f.logins.Load() != 0 {
		t.Fatal("unverified TLS accepted", e)
	}
	for _, test := range []struct {
		name   string
		change func()
		reason string
	}{
		{"login denied", func() { f.loginStatus.Store(403) }, "backend_auth_failed"},
		{"no lease", func() { f.lease.Store(0) }, "backend_auth_failed"},
		{"server is gone", func() { f.server.server.Close() }, "backend_unreachable"},
	} {
		test.change()
		b := newBroker(t, vaultConfig(t, f, token))
		if _, e := resolve(t, b, "billing"); reason(e) != test.reason {
			t.Fatal(test.name, e)
		}
		f.loginStatus.Store(200)
		f.lease.Store(60)
	}
	for name, file := range map[string]string{"missing token": "/nonexistent/token", "empty token": writeFile(t, "empty", "\n", 0o600), "huge token": writeFile(t, "huge", strings.Repeat("x", maxServiceAccountToken+1), 0o600)} {
		b := newBroker(t, vaultConfig(t, f, file))
		if _, e := resolve(t, b, "billing"); reason(e) != "backend_auth_failed" {
			t.Fatal(name, e)
		}
	}
}

func TestVaultDefaultAuthMount(t *testing.T) {
	if v := newVault(BackendConfig{Address: "https://vault.internal/", KubernetesAuth: &KubernetesAuth{Role: "kto", TokenFile: "/t"}}, nil); v.mount != "kubernetes" || v.address != "https://vault.internal" {
		t.Fatal(v.mount, v.address)
	}
}

func TestVaultReadAfterReloginFailure(t *testing.T) {
	f := newVaultFixture(t)
	b := newBroker(t, vaultConfig(t, f, writeFile(t, "token", "projected-sa-token", 0o600)))
	if _, e := resolve(t, b, "billing"); e != nil {
		t.Fatal(e)
	}
	f.denyOnce.Store(true)
	f.loginStatus.Store(500)
	if _, e := resolve(t, b, "billing"); reason(e) != "backend_auth_failed" {
		t.Fatal(e)
	}
}

func TestBrokerGrantRulesAndLimits(t *testing.T) {
	server := newBackendServer(t, answer(200, secretString(testValue)))
	useAWSIdentity(t, server)
	c := smConfig(t, server)
	c.ActorGrantsPerMinute, c.AliasGrantsPerMinute = 4, 8
	b := newBroker(t, c)
	if !b.RequireAudit() {
		t.Fatal("require_audit default")
	}
	for name, test := range map[string]struct {
		change func(*orchestrator.SecretBinding)
		reason string
	}{
		"unknown alias":   {func(x *orchestrator.SecretBinding) { x.Alias = "ghost" }, "alias_unknown"},
		"tool not listed": {func(x *orchestrator.SecretBinding) { x.ToolID = "billing.refund" }, "tool_not_allowed"},
		"cli target":      {func(x *orchestrator.SecretBinding) { x.Target = "cli" }, "target_not_allowed"},
	} {
		x := binding()
		test.change(&x)
		if _, e := b.Grant(t.Context(), x, ""); reason(e) != test.reason {
			t.Fatal(name, e)
		}
	}
	g, e := b.Grant(t.Context(), binding(), "purpose")
	if e != nil {
		t.Fatal(e)
	}
	exact := binding()
	exact.Alias = ""
	if claim, e := b.Redeem(t.Context(), g.Handle, exact); e != nil || claim.Alias != "billing" {
		t.Fatal(claim, e)
	}
	if _, e = b.Resolve(t.Context(), "ghost"); reason(e) != "alias_unknown" {
		t.Fatal(e)
	}
	// One actor: burst of 1 (4/min / 4), then limited; the alias limit is
	// per tenant alias and applies to unknown aliases alike.
	if b.AdmitGrant(boundSubject, "billing") != 0 || b.AdmitGrant(boundSubject, "billing") == 0 {
		t.Fatal("actor limit")
	}
	other := boundSubject
	for i := range 3 {
		other.ActorID = "user-" + string(rune('b'+i))
		if wait := b.AdmitGrant(other, "ghost"); (i < 2) != (wait == 0) {
			t.Fatal("alias limit", i, wait)
		}
	}
}
