package adapters

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

const (
	testIssuer   = "https://issuer.test/oauth2/default"
	testAudience = "api://kto"
	testRSAKid   = "rsa-1"
	testEC256Kid = "ec-256"
	testEC384Kid = "ec-384"
)

var testOIDCKeys = sync.OnceValue(func() struct {
	rsa   *rsa.PrivateKey
	ec256 *ecdsa.PrivateKey
	ec384 *ecdsa.PrivateKey
} {
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	ec256, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ec384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	return struct {
		rsa   *rsa.PrivateKey
		ec256 *ecdsa.PrivateKey
		ec384 *ecdsa.PrivateKey
	}{rsaKey, ec256, ec384}
})

func b64(data []byte) string { return base64.RawURLEncoding.EncodeToString(data) }

func b64JSON(t *testing.T, value any) string {
	t.Helper()
	data, e := json.Marshal(value)
	if e != nil {
		t.Fatal(e)
	}
	return b64(data)
}

func rsaJWK(kid string, key *rsa.PublicKey) map[string]any {
	return map[string]any{"kty": "RSA", "kid": kid, "use": "sig", "n": b64(key.N.Bytes()), "e": b64(big.NewInt(int64(key.E)).Bytes())}
}

func ecJWK(t *testing.T, kid, crv, alg string, key *ecdsa.PublicKey) map[string]any {
	t.Helper()
	point, e := key.Bytes()
	if e != nil {
		t.Fatal(e)
	}
	size := (len(point) - 1) / 2
	entry := map[string]any{"kty": "EC", "kid": kid, "crv": crv, "x": b64(point[1 : 1+size]), "y": b64(point[1+size:])}
	if alg != "" {
		entry["alg"] = alg
	}
	return entry
}

func testJWKS(t *testing.T) []byte {
	t.Helper()
	keys := testOIDCKeys()
	data, _ := json.Marshal(map[string]any{"keys": []any{
		rsaJWK(testRSAKid, &keys.rsa.PublicKey),
		ecJWK(t, testEC256Kid, curveP256, "ES256", &keys.ec256.PublicKey),
		ecJWK(t, testEC384Kid, curveP384, "", &keys.ec384.PublicKey),
	}})
	return data
}

// signJWS signs header.payload with the fixture key that matches alg.
func signJWS(t *testing.T, alg, header, payload string) string {
	t.Helper()
	keys := testOIDCKeys()
	input := []byte(header + "." + payload)
	spec, known := jwsAlgorithms[alg]
	if !known {
		return header + "." + payload + "." + b64([]byte("signature"))
	}
	hash := spec.hash.New()
	hash.Write(input)
	digest := hash.Sum(nil)
	var signature []byte
	var e error
	switch spec.family {
	case familyRSA:
		signature, e = rsa.SignPKCS1v15(nil, keys.rsa, spec.hash, digest)
	case familyPSS:
		signature, e = rsa.SignPSS(rand.Reader, keys.rsa, spec.hash, digest, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
	default:
		key := map[string]*ecdsa.PrivateKey{curveP256: keys.ec256, curveP384: keys.ec384}[spec.curve]
		r, s, signErr := ecdsa.Sign(rand.Reader, key, digest)
		signature, e = append(r.FillBytes(make([]byte, spec.size)), s.FillBytes(make([]byte, spec.size))...), signErr
	}
	if e != nil {
		t.Fatal(e)
	}
	return header + "." + payload + "." + b64(signature)
}

type oidcFixture struct {
	t      *testing.T
	auth   *OIDCAuth
	now    time.Time
	mu     sync.Mutex
	status int
	body   []byte
	calls  int
}

var testOIDCNow = time.Unix(1_800_000_000, 0)

func newOIDCFixture(t *testing.T, modify func(*OIDCConfig)) *oidcFixture {
	t.Helper()
	f := &oidcFixture{t: t, now: testOIDCNow, status: http.StatusOK, body: testJWKS(t)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.calls++
		w.WriteHeader(f.status)
		_, _ = w.Write(f.body)
	}))
	t.Cleanup(server.Close)
	config := OIDCConfig{Issuer: testIssuer, Audience: testAudience, JWKSURL: server.URL + "/keys", Tenant: "tenant-a", AllowHTTPJWKS: true, Algorithms: []string{"RS256", "RS384", "RS512", "PS256", "ES256", "ES384"}}
	if modify != nil {
		modify(&config)
	}
	auth, e := NewOIDCAuth(config, egress.Config{})
	if e != nil {
		t.Fatal(e)
	}
	clock := func() time.Time { return f.now }
	auth.now, auth.keys.now = clock, clock
	f.auth = auth
	return f
}

func (f *oidcFixture) serve(status int, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status, f.body = status, body
}

func (f *oidcFixture) fetches() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *oidcFixture) claims() map[string]any {
	unix := f.now.Unix()
	return map[string]any{"iss": testIssuer, "aud": testAudience, "sub": "user-1", "sid": "login-session", "email": "user@example.test", "tenant_id": "tenant-claim", "groups": []string{"kto-users", "other"}, "exp": unix + 300, "iat": unix, "nbf": unix}
}

func (f *oidcFixture) token(alg, kid string, claims map[string]any) string {
	return signJWS(f.t, alg, b64JSON(f.t, map[string]any{"alg": alg, "kid": kid, "typ": "JWT"}), b64JSON(f.t, claims))
}

func oidcRequest(authorization string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/v1/tools", nil)
	r.Header.Set("Authorization", authorization)
	r.Header.Set(oidcAgentHeader, "agent-1")
	r.Header.Set(oidcSessionHeader, "chat-1")
	return r
}

func TestOIDCAuthenticateAcceptsEveryAlgorithm(t *testing.T) {
	f := newOIDCFixture(t, nil)
	for alg, kid := range map[string]string{"RS256": testRSAKid, "RS384": testRSAKid, "RS512": testRSAKid, "PS256": testRSAKid, "ES256": testEC256Kid, "ES384": testEC384Kid} {
		subject, e := f.auth.Authenticate(context.Background(), oidcRequest("Bearer "+f.token(alg, kid, f.claims())))
		if e != nil {
			t.Fatal(alg, e)
		}
		if subject.TenantID != "tenant-a" || subject.ActorID != "user-1" || subject.AgentID != "agent-1" || subject.SessionID != "chat-1" || !subject.Valid() {
			t.Fatal(alg, subject)
		}
	}
	if f.fetches() != 1 {
		t.Fatal("keys were not cached", f.fetches())
	}
}

func TestOIDCAuthenticateClaimOptions(t *testing.T) {
	f := newOIDCFixture(t, func(c *OIDCConfig) {
		c.Tenant, c.TenantClaim, c.ActorClaim, c.RequiredGroups, c.Algorithms = "", "tenant_id", "email", []string{"kto-users"}, nil
		c.ClockSkewSeconds, c.JWKSRefreshSeconds = 30, 600
	})
	claims := f.claims()
	claims["aud"] = []string{"other", testAudience}
	claims["exp"] = f.now.Unix() - 20 // within the configured skew
	delete(claims, "nbf")
	delete(claims, "iat")
	subject, e := f.auth.Authenticate(context.Background(), oidcRequest("Bearer "+f.token("RS256", testRSAKid, claims)))
	if e != nil || subject.TenantID != "tenant-claim" || subject.ActorID != "user@example.test" {
		t.Fatal(subject, e)
	}
	if f.auth.skew != 30*time.Second || f.auth.keys.refresh != 600*time.Second || f.auth.groupsClaim != "groups" {
		t.Fatal("configured durations ignored")
	}
}

func TestOIDCDefaults(t *testing.T) {
	auth, e := NewOIDCAuth(OIDCConfig{Issuer: testIssuer, Audience: testAudience, JWKSURL: "https://issuer.test/v1/keys", Tenant: "tenant-a"}, egress.Config{})
	if e != nil {
		t.Fatal(e)
	}
	if auth.actorClaim != "sub" || auth.skew != time.Minute || auth.keys.refresh != 5*time.Minute || !auth.algorithms["RS256"] || len(auth.algorithms) != 1 {
		t.Fatal("unexpected defaults", auth)
	}
}

func TestOIDCConfigRejected(t *testing.T) {
	valid := OIDCConfig{Issuer: testIssuer, Audience: testAudience, JWKSURL: "https://issuer.test/v1/keys", Tenant: "tenant-a"}
	long := strings.Repeat("a", 3000)
	groups := make([]string, oidcMaxGroups+1)
	for i := range groups {
		groups[i] = "g" + string(rune('a'+i%26)) + strings.Repeat("x", i)
	}
	cases := map[string]func(*OIDCConfig){
		"issuer http":          func(c *OIDCConfig) { c.Issuer = "http://issuer.test" },
		"issuer invalid":       func(c *OIDCConfig) { c.Issuer = "%" },
		"issuer userinfo":      func(c *OIDCConfig) { c.Issuer = "https://u@issuer.test" },
		"issuer long":          func(c *OIDCConfig) { c.Issuer = "https://issuer.test/" + long },
		"audience missing":     func(c *OIDCConfig) { c.Audience = "" },
		"audience control":     func(c *OIDCConfig) { c.Audience = "api\x01" },
		"no tenant":            func(c *OIDCConfig) { c.Tenant = "" },
		"both tenants":         func(c *OIDCConfig) { c.TenantClaim = "tenant_id" },
		"tenant long":          func(c *OIDCConfig) { c.Tenant = long },
		"tenant claim invalid": func(c *OIDCConfig) { c.Tenant, c.TenantClaim = "", long },
		"actor claim invalid":  func(c *OIDCConfig) { c.ActorClaim = "a\tb" },
		"groups claim invalid": func(c *OIDCConfig) { c.GroupsClaim = long },
		"skew negative":        func(c *OIDCConfig) { c.ClockSkewSeconds = -1 },
		"skew large":           func(c *OIDCConfig) { c.ClockSkewSeconds = 301 },
		"refresh small":        func(c *OIDCConfig) { c.JWKSRefreshSeconds = 10 },
		"refresh large":        func(c *OIDCConfig) { c.JWKSRefreshSeconds = 86401 },
		"jwks missing":         func(c *OIDCConfig) { c.JWKSURL = "" },
		"jwks invalid":         func(c *OIDCConfig) { c.JWKSURL = "%" },
		"jwks http":            func(c *OIDCConfig) { c.JWKSURL = "http://issuer.test/keys" },
		"jwks scheme":          func(c *OIDCConfig) { c.JWKSURL, c.AllowHTTPJWKS = "ftp://issuer.test/keys", true },
		"jwks fragment":        func(c *OIDCConfig) { c.JWKSURL = "https://issuer.test/keys#x" },
		"jwks userinfo":        func(c *OIDCConfig) { c.JWKSURL = "https://u:p@issuer.test/keys" },
		"jwks long":            func(c *OIDCConfig) { c.JWKSURL = "https://issuer.test/" + long },
		"too many groups":      func(c *OIDCConfig) { c.RequiredGroups = groups },
		"duplicate group":      func(c *OIDCConfig) { c.RequiredGroups = []string{"a", "a"} },
		"empty group":          func(c *OIDCConfig) { c.RequiredGroups = []string{""} },
		"algorithm none":       func(c *OIDCConfig) { c.Algorithms = []string{"none"} },
		"algorithm hmac":       func(c *OIDCConfig) { c.Algorithms = []string{"HS256"} },
		"algorithm repeated":   func(c *OIDCConfig) { c.Algorithms = []string{"RS256", "RS256"} },
		"algorithm list large": func(c *OIDCConfig) {
			c.Algorithms = []string{"RS256", "RS384", "RS512", "PS256", "ES256", "ES384", "RS256"}
		},
		"algorithm unsupported": func(c *OIDCConfig) { c.Algorithms = []string{"EdDSA"} },
	}
	for name, change := range cases {
		config := valid
		change(&config)
		if _, e := NewOIDCAuth(config, egress.Config{}); !errors.Is(e, errOIDCConfig) {
			t.Fatal(name, e)
		}
	}
	if _, e := NewOIDCAuth(valid, egress.Config{BypassHosts: []string{"UPPER"}}); e == nil {
		t.Fatal("accepted invalid outbound configuration")
	}
}

func TestOIDCRejectsRequests(t *testing.T) {
	f := newOIDCFixture(t, func(c *OIDCConfig) { c.RequiredGroups = []string{"kto-users"} })
	good := f.claims()
	with := func(key string, value any) string {
		claims := f.claims()
		if value == nil {
			delete(claims, key)
		} else {
			claims[key] = value
		}
		return f.token("RS256", testRSAKid, claims)
	}
	header := func(fields map[string]any) string { return b64JSON(t, fields) }
	payload := b64JSON(t, good)
	rsHeader := header(map[string]any{"alg": "RS256", "kid": testRSAKid})
	valid := f.token("RS256", testRSAKid, good)
	signatureAt := strings.LastIndex(valid, ".") + 1
	tampered := valid[:signatureAt] + map[bool]string{true: "B", false: "A"}[valid[signatureAt] == 'A'] + valid[signatureAt+1:]
	ecValid := f.token("ES256", testEC256Kid, good)
	cases := map[string]struct {
		token string
		want  error
	}{
		"empty":                {"", errJWTFormat},
		"oversized":            {strings.Repeat("a", jwtMaxBytes) + "..", errJWTFormat},
		"two segments":         {"a.b", errJWTFormat},
		"four segments":        {"a.b.c.d", errJWTFormat},
		"header not base64":    {"!!!.b.c", errJWTFormat},
		"header padded":        {rsHeader + "=." + payload + ".c", errJWTFormat},
		"header array":         {b64([]byte("[]")) + "." + payload + ".c", errJWTFormat},
		"header duplicate key": {b64([]byte(`{"alg":"RS256","alg":"RS256"}`)) + "." + payload + ".c", errJWTFormat},
		"alg none":             {header(map[string]any{"alg": "none", "kid": testRSAKid}) + "." + payload + ".", errJWTAlgorithm},
		"alg HS256":            {signJWS(t, "HS256", header(map[string]any{"alg": "HS256", "kid": testRSAKid}), payload), errJWTAlgorithm},
		"alg missing":          {header(map[string]any{"kid": testRSAKid}) + "." + payload + ".c", errJWTAlgorithm},
		"kid missing":          {signJWS(t, "RS256", header(map[string]any{"alg": "RS256"}), payload), errJWTFormat},
		"crit header":          {signJWS(t, "RS256", header(map[string]any{"alg": "RS256", "kid": testRSAKid, "crit": []string{"x"}}), payload), errJWTFormat},
		"signature empty":      {rsHeader + "." + payload + ".", errJWTFormat},
		"signature invalid":    {rsHeader + "." + payload + ".!!", errJWTFormat},
		"unknown kid":          {f.token("RS256", "missing", good), errJWKSUnknownKey},
		"ec alg rsa key":       {signJWS(t, "ES384", header(map[string]any{"alg": "ES384", "kid": testRSAKid}), payload), errJWTKeyMismatch},
		"rsa alg ec key":       {signJWS(t, "RS256", header(map[string]any{"alg": "RS256", "kid": testEC384Kid}), payload), errJWTKeyMismatch},
		"key alg mismatch":     {signJWS(t, "ES384", header(map[string]any{"alg": "ES384", "kid": testEC256Kid}), payload), errJWTKeyMismatch},
		"curve mismatch":       {signJWS(t, "ES256", header(map[string]any{"alg": "ES256", "kid": testEC384Kid}), payload), errJWTKeyMismatch},
		"rsa bad signature":    {tampered, errJWTSignature},
		"pss bad signature":    {signJWS(t, "RS256", header(map[string]any{"alg": "PS256", "kid": testRSAKid}), payload), errJWTSignature},
		"ec signature length":  {ecValid + "AAAA", errJWTSignature},
		"ec bad signature":     {ecValid[:len(ecValid)-4] + "AAAA", errJWTSignature},
		"claims not base64":    {signJWS(t, "RS256", rsHeader, "!!!"), errJWTFormat},
		"claims not object":    {signJWS(t, "RS256", rsHeader, b64([]byte(`"x"`))), errJWTFormat},
		"issuer wrong":         {with("iss", "https://other.test"), errOIDCIssuer},
		"issuer missing":       {with("iss", nil), errOIDCIssuer},
		"audience wrong":       {with("aud", "api://other"), errOIDCAudience},
		"audience list":        {with("aud", []string{"api://other"}), errOIDCAudience},
		"audience number":      {with("aud", 7), errOIDCAudience},
		"exp missing":          {with("exp", nil), errOIDCClaim},
		"exp string":           {with("exp", "soon"), errOIDCClaim},
		"exp negative":         {with("exp", -1), errOIDCClaim},
		"exp huge":             {with("exp", 1e12), errOIDCClaim},
		"expired":              {with("exp", f.now.Unix()-61), errJWTExpired},
		"nbf future":           {with("nbf", f.now.Unix()+61), errJWTNotYetValid},
		"iat future":           {with("iat", f.now.Unix()+61), errJWTNotYetValid},
		"nbf invalid":          {with("nbf", "now"), errOIDCClaim},
		"groups missing":       {with("groups", nil), errOIDCGroups},
		"groups other":         {with("groups", []string{"other"}), errOIDCGroups},
		"groups string":        {with("groups", "kto-users"), errOIDCGroups},
		"actor missing":        {with("sub", nil), errOIDCClaim},
		"actor number":         {with("sub", 7), errOIDCClaim},
		"actor long":           {with("sub", strings.Repeat("u", 129)), errOIDCClaim},
		"actor control":        {with("sub", "user\x7f"), errOIDCClaim},
	}
	for name, c := range cases {
		if _, e := f.auth.Authenticate(context.Background(), oidcRequest("Bearer "+c.token)); !errors.Is(e, c.want) {
			t.Fatal(name, e)
		}
	}
	for name, change := range map[string]func(*http.Request){
		"agent missing":   func(r *http.Request) { r.Header.Del(oidcAgentHeader) },
		"agent long":      func(r *http.Request) { r.Header.Set(oidcAgentHeader, strings.Repeat("a", 129)) },
		"session missing": func(r *http.Request) { r.Header.Del(oidcSessionHeader) },
		"session control": func(r *http.Request) { r.Header.Set(oidcSessionHeader, "chat\t1") },
		"basic scheme":    func(r *http.Request) { r.Header.Set("Authorization", "Basic "+valid) },
		"no header":       func(r *http.Request) { r.Header.Del("Authorization") },
	} {
		r := oidcRequest("Bearer " + valid)
		change(r)
		if _, e := f.auth.Authenticate(context.Background(), r); e == nil {
			t.Fatal(name)
		}
	}
}

func TestOIDCRejectsAlgorithmOutsideAllowlist(t *testing.T) {
	f := newOIDCFixture(t, func(c *OIDCConfig) { c.Algorithms = []string{"ES256"} })
	if _, e := f.auth.Authenticate(context.Background(), oidcRequest("Bearer "+f.token("RS256", testRSAKid, f.claims()))); !errors.Is(e, errJWTAlgorithm) {
		t.Fatal(e)
	}
	f = newOIDCFixture(t, func(c *OIDCConfig) { c.Tenant, c.TenantClaim = "", "org" })
	if _, e := f.auth.Authenticate(context.Background(), oidcRequest("Bearer "+f.token("RS256", testRSAKid, f.claims()))); !errors.Is(e, errOIDCClaim) {
		t.Fatal("accepted missing tenant claim", e)
	}
}

func TestNumericDateAndSignatureHelpers(t *testing.T) {
	if _, ok := numericDate(json.Number("x")); ok {
		t.Fatal("accepted invalid number")
	}
	if e := verifySignature("RS256", jwk{rsa: &testOIDCKeys().rsa.PublicKey}, []byte("input"), []byte("bad")); !errors.Is(e, errJWTSignature) {
		t.Fatal(e)
	}
	digest := crypto.SHA256.New().Sum(nil)
	if e := verifyECDSA(jwsAlgorithms["ES256"], jwk{curve: curveP256}, digest, nil); !errors.Is(e, errJWTKeyMismatch) {
		t.Fatal(e)
	}
}

func TestOIDCBindsChatToSignedClaim(t *testing.T) {
	f := newOIDCFixture(t, func(config *OIDCConfig) { config.ChatSessionClaim = "context.chat" })
	claims := f.claims()
	claims["context"] = map[string]any{"chat": "chat-1"}
	bearer := "Bearer " + f.token("RS256", testRSAKid, claims)
	if _, err := f.auth.Authenticate(t.Context(), oidcRequest(bearer)); err != nil {
		t.Fatal(err)
	}
	request := oidcRequest(bearer)
	request.Header.Set(oidcSessionHeader, "unrelated-chat")
	if _, err := f.auth.Authenticate(t.Context(), request); !errors.Is(err, errOIDCContextHeader) {
		t.Fatal("accepted a different chat", err)
	}
	claims["context.chat"] = nil
	if _, err := f.auth.Authenticate(t.Context(), oidcRequest("Bearer "+f.token("RS256", testRSAKid, claims))); !errors.Is(err, errOIDCContextHeader) {
		t.Fatal("accepted an invalid signed chat claim", err)
	}
}

// Without chat_session_claim the chat comes from the header (the default, for
// issuers that cannot put a chat in the token), so such tokens keep working.
func TestOIDCChatClaimIsOptIn(t *testing.T) {
	f := newOIDCFixture(t, nil)
	request := oidcRequest("Bearer " + f.token("RS256", testRSAKid, f.claims()))
	request.Header.Set(oidcSessionHeader, "any-chat")
	subject, err := f.auth.Authenticate(t.Context(), request)
	if err != nil || subject.SessionID != "any-chat" {
		t.Fatal(subject, err)
	}
}
