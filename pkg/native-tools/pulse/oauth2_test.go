package pulse

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type tokenEndpoint struct {
	mu       sync.Mutex
	requests []*http.Request
	forms    []string
	status   int
	body     string
}

func (e *tokenEndpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = r.ParseForm()
	e.requests = append(e.requests, r)
	e.forms = append(e.forms, r.PostForm.Encode())
	if e.status != 0 {
		w.WriteHeader(e.status)
		_, _ = w.Write([]byte(e.body))
		return
	}
	_, _ = fmt.Fprintf(w, `{"token_type":"Bearer","expires_in":3600,"access_token":"app-token-%d"}`, len(e.requests))
}

func oauth2Probe(t *testing.T, endpoint *tokenEndpoint) (*Registry, *probeJob, *string, *httptest.Server) {
	t.Helper()
	tokens := httptest.NewTLSServer(endpoint)
	t.Cleanup(tokens.Close)
	var seen string
	var mu sync.Mutex
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = r.Header.Get("Authorization") + "|" + r.Header.Get("user-id")
		mu.Unlock()
	}))
	t.Cleanup(target.Close)
	secret := filepath.Join(t.TempDir(), "client-secret")
	if e := os.WriteFile(secret, []byte("s3cret:&\n"), 0o600); e != nil {
		t.Fatal(e)
	}
	r, job := probeRegistry(t, ProbeConfig{Type: ProbeInference, URL: target.URL, AllowHTTP: true, Body: []byte(`{"messages":[]}`), Headers: map[string]HeaderValue{
		"Authorization": {Prefix: "Bearer ", OAuth2: &OAuth2ClientCredentials{TokenURL: tokens.URL + "/oauth2/v1/token", ClientID: "probe app", ClientSecretFile: secret, Scope: "model.invoke"}},
		"user-id":       {Value: "probe"},
	}}, nil)
	r.prober.client.Transport = tokens.Client().Transport
	return r, job, &seen, tokens
}

func TestOAuth2ProbeHeaderUsesACachedApplicationToken(t *testing.T) {
	endpoint := &tokenEndpoint{}
	r, job, seen, _ := oauth2Probe(t, endpoint)
	if got := runProbe(t, r, job); got != OutcomeOK || *seen != "Bearer app-token-1|probe" {
		t.Fatal(got, *seen)
	}
	if got := runProbe(t, r, job); got != OutcomeOK || len(endpoint.requests) != 1 {
		t.Fatal("a valid token must be reused", got, len(endpoint.requests))
	}
	request := endpoint.requests[0]
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("probe+app:s3cret%3A%26"))
	if request.Method != http.MethodPost || request.URL.Path != "/oauth2/v1/token" || request.Header.Get("Authorization") != want || endpoint.forms[0] != "grant_type=client_credentials&scope=model.invoke" {
		t.Fatal(request.Header, endpoint.forms[0])
	}
	r.prober.tokens.now = func() time.Time { return time.Now().Add(59*time.Minute + 30*time.Second) }
	if got := runProbe(t, r, job); got != OutcomeOK || *seen != "Bearer app-token-2|probe" {
		t.Fatal("a token close to expiry must be renewed", *seen)
	}
}

func TestOAuth2ProbeHeaderFailures(t *testing.T) {
	for name, endpoint := range map[string]*tokenEndpoint{
		"refused":      {status: 401, body: `{"error":"invalid_client"}`},
		"not json":     {status: 200, body: `{`},
		"wrong type":   {status: 200, body: `{"token_type":"mac","expires_in":3600,"access_token":"x"}`},
		"short life":   {status: 200, body: `{"token_type":"Bearer","expires_in":5,"access_token":"x"}`},
		"spaced token": {status: 200, body: `{"token_type":"Bearer","expires_in":3600,"access_token":"a b"}`},
		"no token":     {status: 200, body: `{"token_type":"Bearer","expires_in":3600}`},
		"too large":    {status: 200, body: strings.Repeat(" ", maxOAuth2Response+1)},
	} {
		r, job, _, _ := oauth2Probe(t, endpoint)
		if got := runProbe(t, r, job); got != OutcomeError || r.byID[job.res.id].failureCause != CauseCredentialToken {
			t.Fatal(name, got, r.byID[job.res.id].failureCause)
		}
	}
	r, job, _, tokens := oauth2Probe(t, &tokenEndpoint{})
	tokens.Close()
	if got := runProbe(t, r, job); got != OutcomeError || r.byID[job.res.id].failureCause != CauseCredentialToken {
		t.Fatal("unreachable token endpoint", got)
	}
	r, job, _, _ = oauth2Probe(t, &tokenEndpoint{})
	for _, read := range []func(string) ([]byte, error){
		func(string) ([]byte, error) { return nil, errors.New("missing") },
		func(string) ([]byte, error) { return []byte(" \n"), nil },
		func(string) ([]byte, error) { return []byte("a\x01b"), nil },
	} {
		r.prober.readFile = read
		if got := runProbe(t, r, job); got != OutcomeError || r.byID[job.res.id].failureCause != CauseCredentialFile {
			t.Fatal("unreadable client secret", got, r.byID[job.res.id].failureCause)
		}
	}
	var lister listerFunc = func(context.Context, string, http.Header) ([]string, error) { return []string{"x"}, nil }
	mcp, mcpJob := probeRegistry(t, ProbeConfig{Type: ProbeMCP, URL: secureURL, Headers: map[string]HeaderValue{"Authorization": {OAuth2: &OAuth2ClientCredentials{TokenURL: "https://127.0.0.1:1/token", ClientID: "c", ClientSecretFile: "/secret"}}}}, lister)
	mcp.prober.readFile = func(string) ([]byte, error) { return []byte("s"), nil }
	if got := runProbe(t, mcp, mcpJob); got != OutcomeError || mcp.byID[mcpJob.res.id].failureCause != CauseCredentialToken {
		t.Fatal("mcp probe token failure", got)
	}
}

func TestOAuth2ProbeHeaderValidation(t *testing.T) {
	valid := OAuth2ClientCredentials{TokenURL: "https://idp.example/oauth2/v1/token", ClientID: "c", ClientSecretFile: "/secret"}
	for name, header := range map[string]HeaderValue{
		"also file":   {File: "/x", OAuth2: &valid},
		"http url":    {OAuth2: &OAuth2ClientCredentials{TokenURL: "http://idp.example/token", ClientID: "c", ClientSecretFile: "/s"}},
		"no client":   {OAuth2: &OAuth2ClientCredentials{TokenURL: valid.TokenURL, ClientSecretFile: "/s"}},
		"no secret":   {OAuth2: &OAuth2ClientCredentials{TokenURL: valid.TokenURL, ClientID: "c"}},
		"bad scope":   {OAuth2: &OAuth2ClientCredentials{TokenURL: valid.TokenURL, ClientID: "c", ClientSecretFile: "/s", Scope: "a\nb"}},
		"user in url": {OAuth2: &OAuth2ClientCredentials{TokenURL: "https://u:p@idp.example/token", ClientID: "c", ClientSecretFile: "/s"}},
	} {
		c := &Config{Enabled: true, Resources: []ResourceConfig{{ID: "m", Kind: KindLLM, Probe: &ProbeConfig{Type: ProbeHTTP, URL: secureURL, Headers: map[string]HeaderValue{"Authorization": header}}}}}
		if _, e := New(c, Options{}); e == nil {
			t.Fatal(name)
		}
	}
	c := &Config{Enabled: true, Resources: []ResourceConfig{{ID: "m", Kind: KindLLM, Probe: &ProbeConfig{Type: ProbeHTTP, URL: secureURL, Headers: map[string]HeaderValue{"Authorization": {Prefix: "Bearer ", OAuth2: &valid}}}}}}
	if _, e := New(c, Options{}); e != nil {
		t.Fatal(e)
	}
}
