package awssig

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func answer(status int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
}

func env(values map[string]string, files map[string]string) Environment {
	return Environment{
		Lookup: func(name string) (string, bool) { value, ok := values[name]; return value, ok },
		ReadFile: func(name string) ([]byte, error) {
			data, ok := files[name]
			if !ok {
				return nil, errors.New("missing")
			}
			return []byte(data), nil
		},
	}
}

const stsAnswer = `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>ASIAEXAMPLE</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken><Expiration>%s</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`

func TestWebIdentityExchangesTheProjectedTokenAndCaches(t *testing.T) {
	calls := 0
	expires := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		body, _ := io.ReadAll(r.Body)
		form, _ := url.ParseQuery(string(body))
		if r.URL.String() != "https://sts.us-east-1.amazonaws.com/" || form.Get("Action") != "AssumeRoleWithWebIdentity" || form.Get("WebIdentityToken") != "projected-jwt" || form.Get("RoleArn") != "arn:aws:iam::123456789012:role/kto" || !strings.HasPrefix(form.Get("RoleSessionName"), "kto-") {
			t.Error("unexpected STS request", r.URL, form)
		}
		return answer(200, strings.Replace(stsAnswer, "%s", expires, 1))
	})}
	p, err := FromEnvironment(client, "us-east-1", env(map[string]string{"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/kto", "AWS_WEB_IDENTITY_TOKEN_FILE": "/token"}, map[string]string{"/token": "projected-jwt\n"}))
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		c, err := p.Retrieve(t.Context())
		if err != nil || c.AccessKeyID != "ASIAEXAMPLE" || c.SessionToken != "token" {
			t.Fatal(c, err)
		}
	}
	if calls != 1 {
		t.Fatal("credentials not cached", calls)
	}
	p.now = func() time.Time { return time.Now().Add(56 * time.Minute) }
	if _, err := p.Retrieve(t.Context()); err != nil || calls != 2 {
		t.Fatal("credentials not renewed before expiry", calls, err)
	}
}

func TestPodIdentityUsesTheAgentToken(t *testing.T) {
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "169.254.170.23" || r.Header.Get("Authorization") != "agent-token" {
			t.Error("unexpected Pod Identity request", r.URL, r.Header)
		}
		return answer(200, `{"AccessKeyId":"ASIAPOD","SecretAccessKey":"s","Token":"t","Expiration":"`+time.Now().Add(time.Hour).UTC().Format(time.RFC3339)+`"}`)
	})}
	p, err := FromEnvironment(client, "us-east-1", env(map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://169.254.170.23/v1/credentials", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": "/agent"}, map[string]string{"/agent": "agent-token"}))
	if err != nil {
		t.Fatal(err)
	}
	if c, err := p.Retrieve(t.Context()); err != nil || c.AccessKeyID != "ASIAPOD" {
		t.Fatal(c, err)
	}
}

func TestEnvironmentRejectsMissingOrUnsafeIdentity(t *testing.T) {
	client := &http.Client{}
	for name, values := range map[string]map[string]string{
		"none":             {},
		"static keys only": {"AWS_ACCESS_KEY_ID": "AKIA", "AWS_SECRET_ACCESS_KEY": "s"},
		"bad role":         {"AWS_ROLE_ARN": "role/kto", "AWS_WEB_IDENTITY_TOKEN_FILE": "/t"},
		"empty token file": {"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/kto", "AWS_WEB_IDENTITY_TOKEN_FILE": ""},
		"remote http":      {"AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://attacker.example/creds", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": "/t"},
		"no agent token":   {"AWS_CONTAINER_CREDENTIALS_FULL_URI": "https://creds.example/v1"},
		"bad url":          {"AWS_CONTAINER_CREDENTIALS_FULL_URI": "://", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": "/t"},
	} {
		if _, err := FromEnvironment(client, "us-east-1", env(values, nil)); err == nil {
			t.Fatal(name)
		}
	}
	if _, err := FromEnvironment(client, "nowhere", env(map[string]string{"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/kto", "AWS_WEB_IDENTITY_TOKEN_FILE": "/t"}, nil)); err == nil {
		t.Fatal("invalid region accepted")
	}
	if p, err := FromEnvironment(client, "us-east-1", Environment{Lookup: func(string) (string, bool) { return "", false }}); err == nil || p != nil {
		t.Fatal("defaults to the real environment without identity")
	}
}

func TestRetrieveFailures(t *testing.T) {
	cases := map[string]roundTrip{
		"transport": func(*http.Request) (*http.Response, error) { return nil, errors.New("offline") },
		"status":    func(*http.Request) (*http.Response, error) { return answer(403, "denied") },
		"oversized": func(*http.Request) (*http.Response, error) {
			return answer(200, strings.Repeat("x", maxIdentityAnswer+1))
		},
		"garbage": func(*http.Request) (*http.Response, error) { return answer(200, "<not") },
		"expired": func(*http.Request) (*http.Response, error) {
			return answer(200, strings.Replace(stsAnswer, "%s", time.Now().Add(-time.Minute).UTC().Format(time.RFC3339), 1))
		},
		"no token": func(*http.Request) (*http.Response, error) {
			return answer(200, strings.Replace(strings.Replace(stsAnswer, "%s", time.Now().Add(time.Hour).UTC().Format(time.RFC3339), 1), "<SessionToken>token</SessionToken>", "", 1))
		},
	}
	for name, transport := range cases {
		p, err := FromEnvironment(&http.Client{Transport: transport}, "us-east-1", env(map[string]string{"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/kto", "AWS_WEB_IDENTITY_TOKEN_FILE": "/t"}, map[string]string{"/t": "jwt"}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Retrieve(context.Background()); err == nil {
			t.Fatal(name)
		}
	}
	for name, files := range map[string]map[string]string{"missing": {}, "empty": {"/t": " \n"}, "multi-line": {"/t": "a\nb"}, "huge": {"/t": strings.Repeat("x", maxIdentityToken+1)}} {
		for _, values := range []map[string]string{
			{"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/kto", "AWS_WEB_IDENTITY_TOKEN_FILE": "/t"},
			{"AWS_CONTAINER_CREDENTIALS_FULL_URI": "https://creds.example/v1", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": "/t"},
		} {
			p, _ := FromEnvironment(&http.Client{}, "us-east-1", env(values, files))
			if _, err := p.Retrieve(context.Background()); err == nil {
				t.Fatal(name)
			}
		}
	}
	podFailure, _ := FromEnvironment(&http.Client{Transport: cases["status"]}, "us-east-1", env(map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": "https://creds.example/v1", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": "/t"}, map[string]string{"/t": "x"}))
	if _, err := podFailure.Retrieve(context.Background()); err == nil {
		t.Fatal("rejected Pod Identity answer accepted")
	}
}

func TestEnvironmentReadsTheProjectedTokenFile(t *testing.T) {
	file := t.TempDir() + "/token"
	if err := os.WriteFile(file, []byte("file-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "WebIdentityToken=file-jwt") {
			t.Error("token file not read", string(body))
		}
		return answer(200, strings.Replace(stsAnswer, "%s", time.Now().Add(time.Hour).UTC().Format(time.RFC3339), 1))
	})}
	values := map[string]string{"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/kto", "AWS_WEB_IDENTITY_TOKEN_FILE": file}
	p, err := FromEnvironment(client, "us-east-1", Environment{Lookup: func(name string) (string, bool) { value, ok := values[name]; return value, ok }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Retrieve(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestEnvironmentDefaultsToTheProcessEnvironment(t *testing.T) {
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://not-the-agent.example/creds")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/t")
	if _, err := FromEnvironment(&http.Client{}, "us-east-1", Environment{}); err == nil {
		t.Fatal("unsafe container credential URL from the process environment accepted")
	}
}
