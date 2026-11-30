package adapters

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/azure/entra"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func azureIdentity(t *testing.T, authority string) {
	t.Helper()
	original := entraEnvironment
	values := map[string]string{"AZURE_TENANT_ID": "tenant-a", "AZURE_CLIENT_ID": "00000000-0000-0000-0000-000000000001", "AZURE_FEDERATED_TOKEN_FILE": "/federated", "AZURE_AUTHORITY_HOST": authority}
	entraEnvironment = entra.Environment{
		Lookup:   func(name string) (string, bool) { v, ok := values[name]; return v, ok },
		ReadFile: func(string) ([]byte, error) { return []byte("federated-jwt"), nil },
	}
	t.Cleanup(func() { entraEnvironment = original })
}

func TestEntraTargetsGetAppAndOnBehalfOfTokens(t *testing.T) {
	var refuse atomic.Bool
	platform := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if refuse.Load() {
			w.WriteHeader(400)
			return
		}
		if r.PostForm.Get("requested_token_use") == "on_behalf_of" {
			_, _ = fmt.Fprintf(w, `{"token_type":"Bearer","expires_in":3600,"access_token":"obo-%s"}`, url.PathEscape(r.PostForm.Get("assertion")))
			return
		}
		_, _ = w.Write([]byte(`{"token_type":"Bearer","expires_in":3600,"access_token":"app-token"}`))
	}))
	defer platform.Close()
	var seen atomic.Value
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.Store(r.Header.Get("Authorization") + "|" + r.Header.Get("X-Azure-Token") + "|" + r.Header.Get("X-User-Token"))
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer target.Close()
	azureIdentity(t, platform.URL)
	x, err := NewProxyExecutor(map[string]Target{
		"app":  {Kind: targetKindHTTP, URL: target.URL, AzureEntra: &EntraTarget{Scope: "resource-a/.default"}},
		"user": {Kind: targetKindHTTP, URL: target.URL, CredentialHeaders: []string{"X-User-Token"}, AzureEntra: &EntraTarget{Scope: "resource-a/.default", OnBehalfOf: true, Header: "X-Azure-Token"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	x.client.Transport = target.Client().Transport
	ctx, _ := orchestrator.WithVerifiedRuntimeAuthorization(context.Background(), "Bearer alice-entra-access-token")
	call := func(name, credential string) error {
		_, err := x.Execute(ctx, testSubject, orchestrator.Definition{Target: name, RemoteName: "tool"}, []byte(`{}`), credential)
		return err
	}
	if err = call("app", ""); err != nil || seen.Load() != "Bearer app-token||" {
		t.Fatal(err, seen.Load())
	}
	if err = call("user", "tool-secret"); err != nil || seen.Load() != "|obo-alice-entra-access-token|tool-secret" {
		t.Fatal(err, seen.Load())
	}
	if err = call("app", "tool-secret"); orchestrator.Code(err) != "forbidden" {
		t.Fatal("a credential in the token header must not be replaced", err)
	}
	refuse.Store(true)
	fresh, _ := orchestrator.WithVerifiedRuntimeAuthorization(context.Background(), "Bearer bob-entra-access-token")
	if _, err = x.Execute(fresh, testSubject, orchestrator.Definition{Target: "user", RemoteName: "tool"}, []byte(`{}`), ""); orchestrator.Code(err) != "forbidden" || !strings.Contains(err.Error(), "refused") {
		t.Fatal("a refused exchange is the user's, not the target's failure", err)
	}
	x.entra, _ = entra.FromEnvironment(x.client, entraEnvironment)
	if err = call("app", ""); orchestrator.Code(err) != "execution_failed" {
		t.Fatal("a refused app token is unavailability", err)
	}
}

func TestEntraTargetValidation(t *testing.T) {
	azureIdentity(t, "https://login.example/")
	scope := &EntraTarget{Scope: "resource-a/.default"}
	for name, target := range map[string]Target{
		"plain http":    {Kind: targetKindHTTP, URL: "http://api.example", AzureEntra: scope},
		"forwarding":    {Kind: targetKindToolOrchestrator, URL: "https://controller.example", AzureEntra: scope},
		"with sigv4":    {Kind: targetKindHTTP, URL: "https://api.example", AzureEntra: scope, AWSSigV4: &SigV4Target{Service: "s", Region: "us-east-1"}},
		"bad scope":     {Kind: targetKindHTTP, URL: "https://api.example", AzureEntra: &EntraTarget{Scope: "a\nb"}},
		"bad header":    {Kind: targetKindHTTP, URL: "https://api.example", AzureEntra: &EntraTarget{Scope: "r/.default", Header: "X-Tenant-ID"}},
		"shared header": {Kind: targetKindHTTP, URL: "https://api.example", CredentialHeaders: []string{"authorization"}, AzureEntra: scope},
		"shared custom": {Kind: targetKindMCP, URL: "https://api.example/mcp", CredentialHeaders: []string{"X-Token"}, AzureEntra: &EntraTarget{Scope: "r/.default", Header: "x-token"}},
	} {
		if _, err := NewProxyExecutor(map[string]Target{"t": target}); err == nil {
			t.Fatal(name)
		}
	}
	if _, err := NewProxyExecutor(map[string]Target{"a": {Kind: targetKindMCP, URL: "https://a.example/mcp", AzureEntra: scope}, "b": {Kind: targetKindHTTP, URL: "https://b.example", AzureEntra: scope}}); err != nil {
		t.Fatal(err)
	}
	entraEnvironment = entra.Environment{Lookup: func(string) (string, bool) { return "", false }}
	if _, err := NewProxyExecutor(map[string]Target{"t": {Kind: targetKindHTTP, URL: "https://api.example", AzureEntra: scope}}); err == nil || !strings.Contains(err.Error(), "Azure workload identity") {
		t.Fatal(err)
	}
}
