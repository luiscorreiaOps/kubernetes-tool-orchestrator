package main

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

const oidcTestIssuer = "https://issuer.test/oauth2/default"

func oidcTestToken(t *testing.T, key *rsa.PrivateKey, subject string) string {
	t.Helper()
	encode := func(value any) string {
		data, _ := json.Marshal(value)
		return base64.RawURLEncoding.EncodeToString(data)
	}
	now := time.Now().Unix()
	input := encode(map[string]any{"alg": "RS256", "kid": "k1"}) + "." + encode(map[string]any{"iss": oidcTestIssuer, "aud": "api://kto", "sub": subject, "sid": "login-session", "chat_session_id": "chat-a", "exp": now + 300, "iat": now})
	digest := crypto.SHA256.New()
	digest.Write([]byte(input))
	signature, e := rsa.SignPKCS1v15(nil, key, crypto.SHA256, digest.Sum(nil))
	if e != nil {
		t.Fatal(e)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func oidcTestProvider(t *testing.T) (*rsa.PrivateKey, providerConfig) {
	t.Helper()
	key, e := rsa.GenerateKey(rand.Reader, 2048)
	if e != nil {
		t.Fatal(e)
	}
	jwks, _ := json.Marshal(map[string]any{"keys": []any{map[string]any{"kty": "RSA", "kid": "k1", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes())}}})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(jwks) }))
	t.Cleanup(server.Close)
	return key, providerConfig{Kind: "oidc", OIDCConfig: adapters.OIDCConfig{Issuer: oidcTestIssuer, Audience: "api://kto", JWKSURL: server.URL + "/v1/keys", Tenant: "tenant-a", AllowHTTPJWKS: true}}
}

func TestOIDCAuthServesVerifiedSubject(t *testing.T) {
	key, provider := oidcTestProvider(t)
	c := configFixture(t)
	c.Auth = raw(provider)
	// A service-wide outbound policy re-encodes provider configuration; the
	// OIDC fields must survive it.
	c.Outbound = egress.Config{BypassHosts: []string{"127.0.0.1"}}
	handler, e := build(c)
	if e != nil {
		t.Fatal(e)
	}
	call := func(subject, agent string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/v1/catalog", nil)
		r.Header.Set("Authorization", "Bearer "+oidcTestToken(t, key, subject))
		r.Header.Set("X-Product-Agent-ID", agent)
		r.Header.Set("X-Chat-Session-ID", "chat-a")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	if w := call("user-a", "product-a"); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"echo"`) {
		t.Fatal(w.Code, w.Body.String())
	}
	// The registry binding lists the actors allowed to use an agent.
	if w := call("user-b", "product-a"); w.Code == http.StatusOK {
		t.Fatal("actor outside the agent binding was served", w.Body.String())
	}
	if w := call("user-a", ""); w.Code != http.StatusUnauthorized {
		t.Fatal("missing agent header accepted", w.Code)
	}
}

func TestOIDCAuthConfigurationRejected(t *testing.T) {
	_, provider := oidcTestProvider(t)
	provider.TenantClaim = "tenant_id"
	c := configFixture(t)
	c.Auth = raw(provider)
	if _, e := build(c); e == nil {
		t.Fatal("accepted both tenant and tenant_claim")
	}
}
