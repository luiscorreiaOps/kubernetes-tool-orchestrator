package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func jwksDocument(keys ...any) []byte {
	data, _ := json.Marshal(map[string]any{"keys": keys})
	return data
}

func TestParseJWKSRejectsAndSkips(t *testing.T) {
	keys := testOIDCKeys()
	good := rsaJWK(testRSAKid, &keys.rsa.PublicKey)
	small := map[string]any{"kty": "RSA", "kid": "small", "n": b64(append([]byte{0x80}, make([]byte, 127)...)), "e": "AQAB"}
	ec := ecJWK(t, testEC256Kid, curveP256, "", &keys.ec256.PublicKey)
	with := func(base map[string]any, key string, value any) map[string]any {
		copied := map[string]any{}
		for k, v := range base {
			copied[k] = v
		}
		copied[key] = value
		return copied
	}
	tooMany := make([]any, jwksMaxKeys+1)
	for i := range tooMany {
		tooMany[i] = with(good, "kid", fmt.Sprint("k", i))
	}
	rejected := map[string][]byte{
		"not json":       []byte("{"),
		"no keys":        jwksDocument(),
		"too many keys":  jwksDocument(tooMany...),
		"missing kid":    jwksDocument(with(good, "kid", "")),
		"duplicate kid":  jwksDocument(good, good),
		"small rsa only": jwksDocument(small),
		"encryption key": jwksDocument(with(good, "use", "enc")),
		"unknown alg":    jwksDocument(with(good, "alg", "HS256")),
		"unknown kty":    jwksDocument(with(good, "kty", "oct")),
		"rsa n invalid":  jwksDocument(with(good, "n", "!!")),
		"rsa e invalid":  jwksDocument(with(good, "e", "!!")),
		"rsa e empty":    jwksDocument(with(good, "e", "")),
		"rsa e long":     jwksDocument(with(good, "e", b64([]byte{1, 0, 0, 0, 1}))),
		"rsa e even":     jwksDocument(with(good, "e", b64([]byte{2}))),
		"rsa e one":      jwksDocument(with(good, "e", b64([]byte{1}))),
		"rsa e huge":     jwksDocument(with(good, "e", b64([]byte{0xff, 0xff, 0xff, 0xff}))),
		"rsa n huge":     jwksDocument(with(good, "n", b64(append([]byte{0x80}, make([]byte, 1024)...)))),
		"ec curve":       jwksDocument(with(ec, "crv", "P-521")),
		"ec x invalid":   jwksDocument(with(ec, "x", "!!")),
		"ec y short":     jwksDocument(with(ec, "y", b64([]byte{1}))),
		"ec off curve":   jwksDocument(with(ec, "y", b64(make([]byte, 32)))),
	}
	for name, body := range rejected {
		if _, e := parseJWKS(body); !errors.Is(e, errJWKSDocument) {
			t.Fatal(name, e)
		}
	}
	parsed, e := parseJWKS(jwksDocument(good, small, ec))
	if e != nil || len(parsed) != 2 || parsed["small"].rsa != nil {
		t.Fatal("usable keys not kept", parsed, e)
	}
}

func TestJWKSFetchFailures(t *testing.T) {
	cases := map[string]http.HandlerFunc{
		"status": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) },
		"redirect": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
		},
		"oversized": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"keys":[],"pad":"` + strings.Repeat("a", jwksMaxBytes) + `"}`))
		},
		"invalid": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"keys":[]}`)) },
	}
	want := map[string]error{"status": errJWKSUnavailable, "redirect": errJWKSUnavailable, "oversized": errJWKSEnvelope, "invalid": errJWKSDocument}
	for name, handler := range cases {
		server := httptest.NewServer(handler)
		cache, _ := newJWKSCache(server.URL, time.Minute, egress.Config{})
		if _, e := cache.fetch(context.Background()); !errors.Is(e, want[name]) {
			t.Fatal(name, e)
		}
		server.Close()
	}
	server := httptest.NewServer(http.NotFoundHandler())
	server.Close()
	cache, _ := newJWKSCache(server.URL, time.Minute, egress.Config{})
	if _, e := cache.fetch(context.Background()); !errors.Is(e, errJWKSUnavailable) {
		t.Fatal("closed server accepted", e)
	}
}

func TestJWKSRefreshBackoffAndStaleness(t *testing.T) {
	f := newOIDCFixture(t, nil)
	ctx := context.Background()
	step := func(offset time.Duration, kid string, fetches int, want error) {
		t.Helper()
		f.now = testOIDCNow.Add(offset)
		if _, e := f.auth.keys.key(ctx, kid); !errors.Is(e, want) {
			t.Fatal(offset, kid, e)
		}
		if got := f.fetches(); got != fetches {
			t.Fatal(offset, kid, "fetches", got, "want", fetches)
		}
	}
	step(0, testRSAKid, 1, nil)
	step(10*time.Second, testRSAKid, 1, nil)
	step(10*time.Second, "rotated", 2, errJWKSUnknownKey)  // forced refresh
	step(20*time.Second, "rotated", 2, errJWKSUnknownKey)  // forced refresh throttled
	step(45*time.Second, "rotated", 3, errJWKSUnknownKey)  // next forced window
	step(5*time.Minute+40*time.Second, testRSAKid, 3, nil) // forced fetch at 45s reset the refresh timer
	step(5*time.Minute+46*time.Second, testRSAKid, 4, nil) // scheduled refresh
	f.serve(http.StatusServiceUnavailable, nil)
	step(10*time.Minute+50*time.Second, testRSAKid, 5, nil)       // failed refresh keeps last good keys
	step(10*time.Minute+55*time.Second, testRSAKid, 5, nil)       // retry backoff
	step(11*time.Minute+21*time.Second, testRSAKid, 6, nil)       // retry after backoff
	step(24*time.Hour+6*time.Minute, testRSAKid, 7, errJWKSStale) // fail closed
	f.serve(http.StatusOK, testJWKS(t))
	step(24*time.Hour+7*time.Minute, testRSAKid, 8, nil)
}

func TestJWKSUnavailableWithoutKeys(t *testing.T) {
	f := newOIDCFixture(t, nil)
	f.serve(http.StatusInternalServerError, nil)
	ctx := context.Background()
	if _, e := f.auth.keys.key(ctx, testRSAKid); !errors.Is(e, errJWKSUnavailable) || f.fetches() != 1 {
		t.Fatal(e, f.fetches())
	}
	if _, e := f.auth.keys.key(ctx, testRSAKid); !errors.Is(e, errJWKSUnavailable) || f.fetches() != 2 {
		t.Fatal("forced retry missing", e, f.fetches())
	}
	if _, e := f.auth.keys.key(ctx, testRSAKid); !errors.Is(e, errJWKSUnavailable) || f.fetches() != 2 {
		t.Fatal("retry not throttled", e, f.fetches())
	}
	f.serve(http.StatusOK, testJWKS(t))
	f.now = f.now.Add(jwksRetryInterval)
	if _, e := f.auth.keys.key(ctx, testRSAKid); e != nil || f.fetches() != 3 {
		t.Fatal("did not recover", e, f.fetches())
	}
}

func TestJWKSFetchSurvivesCancelledRequest(t *testing.T) {
	f := newOIDCFixture(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e := f.auth.keys.key(ctx, testRSAKid); e != nil {
		t.Fatal(e)
	}
}

func TestJWKSForcedRefreshFindsRotatedKey(t *testing.T) {
	f := newOIDCFixture(t, nil)
	ctx := context.Background()
	if _, e := f.auth.keys.key(ctx, testRSAKid); e != nil {
		t.Fatal(e)
	}
	f.serve(http.StatusOK, jwksDocument(rsaJWK("rotated", &testOIDCKeys().rsa.PublicKey)))
	f.now = f.now.Add(time.Second)
	if key, e := f.auth.keys.key(ctx, "rotated"); e != nil || key.rsa == nil || f.fetches() != 2 {
		t.Fatal("rotated key not loaded", e, f.fetches())
	}
	if _, e := f.auth.keys.key(ctx, testRSAKid); !errors.Is(e, errJWKSUnknownKey) {
		t.Fatal("retired key still accepted", e)
	}
}

func TestJWKSUnknownKeyFloodFetchesOncePerWindow(t *testing.T) {
	f := newOIDCFixture(t, nil)
	ctx := context.Background()
	f.now = testOIDCNow
	if _, e := f.auth.keys.key(ctx, testRSAKid); e != nil {
		t.Fatal(e)
	}
	for i := range 500 {
		f.now = testOIDCNow.Add(time.Duration(i) * 50 * time.Millisecond)
		_, _ = f.auth.keys.key(ctx, fmt.Sprintf("forged-%d", i))
	}
	// 25 seconds of forged key IDs: one scheduled fetch plus one forced fetch.
	if got := f.fetches(); got != 2 {
		t.Fatal("invalid tokens triggered JWKS refreshes", got)
	}
}
