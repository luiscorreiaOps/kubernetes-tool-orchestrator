package adapters

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRemotePoliciesRequireRuntimeProofAndCurrentDecisions(t *testing.T) {
	t.Setenv("POLICY_TEST_TOKEN", "control-plane-service-token")
	allowed, ttl := true, int64(1000)
	server := policyServer(t, &allowed, &ttl)
	defer server.Close()
	provider, e := NewRemote(server.URL, "POLICY_TEST_TOKEN")
	if e != nil {
		t.Fatal(e)
	}
	d := testSnapshot().Tools[0].Definition
	if e = provider.Authorize(t.Context(), testSubject, d, json.RawMessage(`{}`)); e == nil {
		t.Fatal("missing runtime proof accepted")
	}
	if _, e = provider.AuthorizeCache(t.Context(), testSubject, d, json.RawMessage(`{}`)); e == nil {
		t.Fatal("missing cache proof accepted")
	}
	ctx := credentialContext(t)
	if e = provider.Authorize(ctx, testSubject, d, json.RawMessage(`{}`)); e != nil {
		t.Fatal(e)
	}
	grant, e := provider.AuthorizeCache(ctx, testSubject, d, json.RawMessage(`{}`))
	if e != nil || grant.Classification != "public" {
		t.Fatal(grant, e)
	}
	allowed = false
	if e = provider.Authorize(ctx, testSubject, d, json.RawMessage(`{}`)); e == nil {
		t.Fatal("explicit denial ignored")
	}
	for _, ttl = range []int64{0, 30001, 9223372036854775807} {
		if _, e = provider.AuthorizeCache(ctx, testSubject, d, json.RawMessage(`{}`)); e == nil {
			t.Fatal("invalid cache lifetime accepted")
		}
	}
}

// policyServer answers authorization and cache decisions from the current
// values of allowed and ttl.
func policyServer(t *testing.T, allowed *bool, ttl *int64) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Runtime-Authorization") != "Bearer verified-runtime-credential-fixture" {
			t.Error("runtime proof was not forwarded")
		}
		var in map[string]json.RawMessage
		if json.NewDecoder(r.Body).Decode(&in) != nil || string(in["tool_id"]) != `"echo-id"` {
			t.Error("policy lacked exact tool context")
		}
		if r.URL.Path == "/authorize" {
			_ = json.NewEncoder(w).Encode(map[string]bool{"allowed": *allowed})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"classification": "public", "authorization_revision": "1", "ttl_ms": *ttl})
	}))
}

func TestPrivateIntegrationResponseCannotHideOversizedOrUnreadableData(t *testing.T) {
	t.Setenv("PORT_TEST_TOKEN", "private-service-token")
	provider, e := NewRemote("http://integration.test", "PORT_TEST_TOKEN")
	if e != nil {
		t.Fatal(e)
	}
	for _, body := range []io.ReadCloser{io.NopCloser(errorReader{}), io.NopCloser(strings.NewReader(`{}` + strings.Repeat(" ", 256<<10)))} {
		provider.Client = &http.Client{Transport: roundTripper(func(*http.Request) (*http.Response, error) { return &http.Response{StatusCode: 200, Body: body}, nil })}
		var out any
		if e = provider.call(context.Background(), "/", nil, &out, ""); e == nil {
			t.Fatal("invalid response accepted")
		}
	}
}
