package main

import (
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"testing"
)

func TestPrivateProviderCredentialSourceSelection(t *testing.T) {
	if _, err := remote(providerConfig{Endpoint: "http://identity.test", TokenEnv: "ENV", TokenFile: "/token"}); err == nil {
		t.Fatal("ambiguous provider credential sources accepted")
	}
	provider, err := remote(providerConfig{Endpoint: "http://identity.test", TokenFile: "/mounted/token"})
	if err != nil || provider.TokenEnv != "" || provider.TokenFile != "/mounted/token" {
		t.Fatal("mounted provider credential was not configured", provider, err)
	}
}

func TestConfiguredInvocationCredentialProvider(t *testing.T) {
	config := providerConfig{Kind: "http_invocation", Endpoint: "%", TokenFile: "/private/token"}
	if _, err := configuredCredentials(raw(config)); err == nil {
		t.Fatal("invalid invocation provider URL accepted")
	}
	config.Endpoint = "https://provider.test"
	provider, err := configuredCredentials(raw(config))
	if _, ok := provider.(orchestrator.InvocationCredentials); err != nil || !ok {
		t.Fatal(provider, err)
	}
}
