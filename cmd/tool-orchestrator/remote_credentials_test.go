package main

import "testing"

func TestPrivateProviderCredentialSourceSelection(t *testing.T) {
	if _, err := remote(providerConfig{Endpoint: "http://identity.test", TokenEnv: "ENV", TokenFile: "/token"}); err == nil {
		t.Fatal("ambiguous provider credential sources accepted")
	}
	provider, err := remote(providerConfig{Endpoint: "http://identity.test", TokenFile: "/mounted/token"})
	if err != nil || provider.TokenEnv != "" || provider.TokenFile != "/mounted/token" {
		t.Fatal("mounted provider credential was not configured", provider, err)
	}
}
