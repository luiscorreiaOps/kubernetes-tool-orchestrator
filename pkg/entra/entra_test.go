package entra

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

const testClient = "00000000-0000-0000-0000-000000000001"

type identityPlatform struct {
	mu       sync.Mutex
	forms    []url.Values
	status   int
	body     string
	sequence int
}

func (p *identityPlatform) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = r.ParseForm()
	if r.URL.Path != "/tenant-a/oauth2/v2.0/token" || r.Header.Get("Content-Type") != "application/x-www-form-urlencoded" {
		w.WriteHeader(404)
		return
	}
	p.forms = append(p.forms, r.PostForm)
	p.sequence++
	if p.status != 0 {
		w.WriteHeader(p.status)
		_, _ = io.WriteString(w, p.body)
		return
	}
	_, _ = fmt.Fprintf(w, `{"token_type":"Bearer","expires_in":3600,"access_token":"token-%d"}`, p.sequence)
}

func provider(t *testing.T, platform *identityPlatform) (*Provider, *httptest.Server) {
	t.Helper()
	server := httptest.NewTLSServer(platform)
	t.Cleanup(server.Close)
	values := map[string]string{"AZURE_TENANT_ID": "tenant-a", "AZURE_CLIENT_ID": testClient, "AZURE_FEDERATED_TOKEN_FILE": "/var/run/secrets/azure/tokens/azure-identity-token", "AZURE_AUTHORITY_HOST": server.URL + "/"}
	p, err := FromEnvironment(server.Client(), Environment{
		Lookup:   func(name string) (string, bool) { v, ok := values[name]; return v, ok },
		ReadFile: func(string) ([]byte, error) { return []byte("federated-jwt\n"), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return p, server
}

func TestAppTokenUsesTheFederatedAssertionAndIsCached(t *testing.T) {
	platform := &identityPlatform{}
	p, _ := provider(t, platform)
	first, err := p.AppToken(t.Context(), "resource-a/.default")
	if err != nil || first != "token-1" {
		t.Fatal(first, err)
	}
	if again, _ := p.AppToken(t.Context(), "resource-a/.default"); again != first || len(platform.forms) != 1 {
		t.Fatal("a valid token must be reused", again, len(platform.forms))
	}
	form := platform.forms[0]
	if form.Get("grant_type") != "client_credentials" || form.Get("client_id") != testClient || form.Get("client_assertion") != "federated-jwt" ||
		form.Get("client_assertion_type") != "urn:ietf:params:oauth:client-assertion-type:jwt-bearer" || form.Get("scope") != "resource-a/.default" || form.Has("client_secret") {
		t.Fatal(form)
	}
	p.now = func() time.Time { return time.Now().Add(56 * time.Minute) }
	if renewed, _ := p.AppToken(t.Context(), "resource-a/.default"); renewed != "token-2" {
		t.Fatal("a token close to expiry must be renewed", renewed)
	}
}

func TestOnBehalfOfIsPerUser(t *testing.T) {
	platform := &identityPlatform{}
	p, _ := provider(t, platform)
	alice, err := p.OnBehalfOf(t.Context(), "alice-jwt", "resource-a/user_impersonation")
	if err != nil {
		t.Fatal(err)
	}
	bob, _ := p.OnBehalfOf(t.Context(), "bob-jwt", "resource-a/user_impersonation")
	again, _ := p.OnBehalfOf(t.Context(), "alice-jwt", "resource-a/user_impersonation")
	other, _ := p.OnBehalfOf(t.Context(), "alice-jwt", "resource-b/.default")
	if alice == bob || again != alice || other == alice || len(platform.forms) != 3 {
		t.Fatal("tokens must be cached per user and scope only", alice, bob, again, other)
	}
	form := platform.forms[0]
	if form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:jwt-bearer" || form.Get("requested_token_use") != "on_behalf_of" || form.Get("assertion") != "alice-jwt" || form.Get("client_assertion") != "federated-jwt" {
		t.Fatal(form)
	}
	for _, invalid := range []string{"", "two words", strings.Repeat("x", maxAssertion+1)} {
		if _, err := p.OnBehalfOf(t.Context(), invalid, "resource-a/.default"); !errors.Is(err, ErrRefused) {
			t.Fatal(err)
		}
	}
}

func TestTokenFailures(t *testing.T) {
	for name, c := range map[string]struct {
		status int
		body   string
		want   error
	}{
		"refused":       {400, `{"error":"invalid_grant"}`, ErrRefused},
		"unauthorized":  {401, ``, ErrRefused},
		"unavailable":   {503, ``, nil},
		"not json":      {200, `{`, nil},
		"wrong type":    {200, `{"token_type":"mac","expires_in":3600,"access_token":"x"}`, nil},
		"short life":    {200, `{"token_type":"Bearer","expires_in":10,"access_token":"x"}`, nil},
		"long life":     {200, `{"token_type":"Bearer","expires_in":90000,"access_token":"x"}`, nil},
		"empty token":   {200, `{"token_type":"Bearer","expires_in":3600}`, nil},
		"spaced token":  {200, `{"token_type":"Bearer","expires_in":3600,"access_token":"a b"}`, nil},
		"too large":     {200, strings.Repeat(" ", maxTokenResponse+1), nil},
		"leaky failure": {500, `{"error_description":"secret detail"}`, nil},
	} {
		platform := &identityPlatform{status: c.status, body: c.body}
		p, _ := provider(t, platform)
		_, err := p.AppToken(t.Context(), "resource-a/.default")
		if err == nil || (c.want != nil && !errors.Is(err, c.want)) || (c.want == nil && errors.Is(err, ErrRefused)) || strings.Contains(err.Error(), "secret detail") {
			t.Fatal(name, err)
		}
	}
	p, server := provider(t, &identityPlatform{})
	server.Close()
	if _, err := p.AppToken(t.Context(), "resource-a/.default"); err == nil {
		t.Fatal("unreachable platform")
	}
	for _, read := range []func(string) ([]byte, error){
		func(string) ([]byte, error) { return nil, errors.New("missing") },
		func(string) ([]byte, error) { return []byte(" \n"), nil },
		func(string) ([]byte, error) { return []byte(strings.Repeat("x", maxAssertion+1)), nil },
	} {
		p, _ := provider(t, &identityPlatform{})
		p.read = read
		if _, err := p.AppToken(t.Context(), "resource-a/.default"); err == nil {
			t.Fatal("missing federated token accepted")
		}
	}
}

func TestEnvironment(t *testing.T) {
	valid := map[string]string{"AZURE_TENANT_ID": "tenant-a", "AZURE_CLIENT_ID": testClient, "AZURE_FEDERATED_TOKEN_FILE": "/token"}
	for name, change := range map[string]func(map[string]string){
		"no tenant":       func(v map[string]string) { delete(v, "AZURE_TENANT_ID") },
		"bad client":      func(v map[string]string) { v["AZURE_CLIENT_ID"] = "not-a-guid" },
		"no token file":   func(v map[string]string) { delete(v, "AZURE_FEDERATED_TOKEN_FILE") },
		"http authority":  func(v map[string]string) { v["AZURE_AUTHORITY_HOST"] = "http://login.example/" },
		"query authority": func(v map[string]string) { v["AZURE_AUTHORITY_HOST"] = "https://login.example/?x=1" },
		"path tenant":     func(v map[string]string) { v["AZURE_TENANT_ID"] = "../x" },
	} {
		values := map[string]string{}
		for k, v := range valid {
			values[k] = v
		}
		change(values)
		if _, err := FromEnvironment(http.DefaultClient, Environment{Lookup: func(n string) (string, bool) { v, ok := values[n]; return v, ok }}); err == nil {
			t.Fatal(name)
		}
	}
	for k, v := range valid {
		t.Setenv(k, v)
	}
	p, err := FromEnvironment(http.DefaultClient, Environment{})
	if err != nil || p.endpoint != "https://login.microsoftonline.com/tenant-a/oauth2/v2.0/token" {
		t.Fatal(p, err)
	}
	if !ValidScope("499b84ac-0000-0000-0000-000000000000/.default") || !ValidScope("api://app/read api://app/write") || ValidScope("") || ValidScope("bad scope\n") {
		t.Fatal("scope validation")
	}
}

func TestUserTokenCacheIsBounded(t *testing.T) {
	now := time.Now()
	cache := map[string]token{"expired": {"x", now.Add(-time.Second)}}
	for i := range maxUserTokens - 1 {
		cache[fmt.Sprint(i)] = token{"x", now.Add(time.Duration(i+1) * time.Minute)}
	}
	evict(cache, now)
	if _, ok := cache["expired"]; ok || len(cache) != maxUserTokens-1 {
		t.Fatal("expired entry kept", len(cache))
	}
	cache["late"] = token{"x", now.Add(time.Hour * 24)}
	evict(cache, now)
	if _, ok := cache["0"]; ok || len(cache) != maxUserTokens-1 {
		t.Fatal("the entry expiring first must go when full", len(cache))
	}
	platform := &identityPlatform{}
	p, _ := provider(t, platform)
	for i := range maxUserTokens + 2 {
		if _, err := p.OnBehalfOf(context.Background(), fmt.Sprintf("user-%d", i), "resource-a/.default"); err != nil {
			t.Fatal(err)
		}
	}
	if len(p.users) > maxUserTokens {
		t.Fatal("cache over its bound", len(p.users))
	}
}
