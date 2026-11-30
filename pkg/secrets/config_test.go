package secrets

import (
	"encoding/json"
	"strings"
	"testing"
)

func validConfig() Config {
	sm := baseAlias()
	sm.Backend, sm.SecretID, sm.VersionStage, sm.JSONKey, sm.TTLSeconds = "aws", secretARNValue, "AWSCURRENT", "api_key", 30
	ssm := baseAlias()
	ssm.Backend, ssm.Parameter, ssm.ParameterVersion = "ssm", "/billing/api-key", 3
	ssmARN := baseAlias()
	ssmARN.Backend, ssmARN.Parameter, ssmARN.ParameterLabel, ssmARN.ParameterType = "ssm", "arn:aws:ssm:us-east-1:123456789012:parameter/billing/api-key", "prod", "String"
	vault := baseAlias()
	vault.Backend, vault.Mount, vault.Path, vault.Version, vault.Field = "vault", "secret", "team/billing", 2, "api_key"
	vault.Inject = InjectConfig{Header: "Authorization", Format: "bearer"}
	return Config{HandleKeyFile: "/var/run/kto/handle.key", Backends: map[string]BackendConfig{
		"aws":   {Kind: KindSecretsManager, Region: "us-east-1"},
		"ssm":   {Kind: KindParameterStore, Region: "us-east-1", Endpoint: "https://vpce-1.ssm.us-east-1.vpce.amazonaws.com", Concurrency: 2, TimeoutSeconds: 3},
		"vault": {Kind: KindVaultKV2, Address: "https://vault.internal:8200", Namespace: "team/a", KubernetesAuth: &KubernetesAuth{Role: "kto", TokenFile: "/var/run/secrets/vault/token", Mount: "k8s"}},
	}, Aliases: map[string]AliasConfig{"billing": sm, "billing.ssm": ssm, "billing-arn": ssmARN, "billing_vault": vault}}
}

func TestParseConfigAcceptsEachBackend(t *testing.T) {
	raw, _ := json.Marshal(validConfig())
	c, e := ParseConfig(raw)
	if e != nil || len(c.Aliases) != 4 || !c.RequiresAudit() {
		t.Fatal(e)
	}
	off := false
	c.RequireAudit = &off
	if c.RequiresAudit() {
		t.Fatal("require_audit false ignored")
	}
}

func TestParseConfigRejectsUnknownAndTrailingFields(t *testing.T) {
	for _, raw := range []string{`{"handle_key_file":"/k","static_token":"root"}`, `{"handle_key_file":"/k","aliases":{"a":{"url":"https://x"}}}`, `{} {}`, `{`} {
		if _, e := ParseConfig(json.RawMessage(raw)); e == nil {
			t.Fatal("accepted", raw)
		}
	}
}

func TestConfigValidationRejects(t *testing.T) {
	alias := func(name string, change func(*AliasConfig)) func(*Config) {
		return func(c *Config) {
			a := c.Aliases[name]
			change(&a)
			c.Aliases[name] = a
		}
	}
	backend := func(name string, change func(*BackendConfig)) func(*Config) {
		return func(c *Config) {
			b := c.Backends[name]
			change(&b)
			c.Backends[name] = b
		}
	}
	cases := map[string]func(*Config){
		"relative key file":    func(c *Config) { c.HandleKeyFile = "handle.key" },
		"consumed handles":     func(c *Config) { c.ConsumedHandles = MaxConsumedHandles + 1 },
		"grant rate":           func(c *Config) { c.ActorGrantsPerMinute = 601 },
		"no aliases":           func(c *Config) { c.Aliases = nil },
		"backend name":         func(c *Config) { c.Backends["Bad Name"] = BackendConfig{Kind: KindSecretsManager, Region: "us-east-1"} },
		"backend concurrency":  backend("aws", func(b *BackendConfig) { b.Concurrency = 17 }),
		"backend timeout":      backend("aws", func(b *BackendConfig) { b.TimeoutSeconds = 31 }),
		"backend kind":         backend("aws", func(b *BackendConfig) { b.Kind = "gcp_secret_manager" }),
		"aws region":           backend("aws", func(b *BackendConfig) { b.Region = "moon" }),
		"aws plaintext":        backend("aws", func(b *BackendConfig) { b.Endpoint = "http://secretsmanager.us-east-1.amazonaws.com" }),
		"aws endpoint path":    backend("aws", func(b *BackendConfig) { b.Endpoint = "https://proxy.example/redirect?to=x" }),
		"aws with vault field": backend("aws", func(b *BackendConfig) { b.Address = "https://vault" }),
		"vault plaintext":      backend("vault", func(b *BackendConfig) { b.Address = "http://vault.internal" }),
		"vault credentials":    backend("vault", func(b *BackendConfig) { b.Address = "https://user:pass@vault.internal" }),
		"vault no auth":        backend("vault", func(b *BackendConfig) { b.KubernetesAuth = nil }),
		"vault role":           backend("vault", func(b *BackendConfig) { b.KubernetesAuth = &KubernetesAuth{Role: "", TokenFile: "/t"} }),
		"vault token file":     backend("vault", func(b *BackendConfig) { b.KubernetesAuth = &KubernetesAuth{Role: "kto", TokenFile: "token"} }),
		"vault auth mount": backend("vault", func(b *BackendConfig) {
			b.KubernetesAuth = &KubernetesAuth{Role: "kto", TokenFile: "/t", Mount: "../root"}
		}),
		"vault namespace":      backend("vault", func(b *BackendConfig) { b.Namespace = "a/../b" }),
		"vault with region":    backend("vault", func(b *BackendConfig) { b.Region = "us-east-1" }),
		"alias name":           func(c *Config) { c.Aliases["Billing"] = c.Aliases["billing"] },
		"alias backend":        alias("billing", func(a *AliasConfig) { a.Backend = "missing" }),
		"header reserved":      alias("billing", func(a *AliasConfig) { a.Inject.Header = "Host" }),
		"header hop-by-hop":    alias("billing", func(a *AliasConfig) { a.Inject.Header = "connection" }),
		"header length":        alias("billing", func(a *AliasConfig) { a.Inject.Header = "Content-Length" }),
		"header kto":           alias("billing", func(a *AliasConfig) { a.Inject.Header = "X-KTO-Forwarded-Read" }),
		"header syntax":        alias("billing", func(a *AliasConfig) { a.Inject.Header = "X Api Key" }),
		"format":               alias("billing", func(a *AliasConfig) { a.Inject.Format = "basic" }),
		"no targets":           alias("billing", func(a *AliasConfig) { a.Targets = nil }),
		"duplicate tools":      alias("billing", func(a *AliasConfig) { a.Tools = []string{tool, tool} }),
		"ttl low":              alias("billing", func(a *AliasConfig) { a.TTLSeconds = 9 }),
		"ttl high":             alias("billing", func(a *AliasConfig) { a.TTLSeconds = 301 }),
		"sm not arn":           alias("billing", func(a *AliasConfig) { a.SecretID = "billing-api" }),
		"sm other region":      alias("billing", func(a *AliasConfig) { a.SecretID = strings.Replace(secretARNValue, "us-east-1", "eu-west-1", 1) }),
		"sm stage and id":      alias("billing", func(a *AliasConfig) { a.VersionID = strings.Repeat("a", 32) }),
		"sm stage syntax":      alias("billing", func(a *AliasConfig) { a.VersionStage = "a b" }),
		"sm version id":        alias("billing", func(a *AliasConfig) { a.VersionStage, a.VersionID = "", "short" }),
		"sm json key":          alias("billing", func(a *AliasConfig) { a.JSONKey = "a b" }),
		"sm with ssm field":    alias("billing", func(a *AliasConfig) { a.Parameter = "/x" }),
		"ssm traversal name":   alias("billing.ssm", func(a *AliasConfig) { a.Parameter = "/a//b" }),
		"ssm other arn":        alias("billing.ssm", func(a *AliasConfig) { a.Parameter = "arn:aws:ssm:eu-west-1:123456789012:parameter/x" }),
		"ssm foreign arn":      alias("billing.ssm", func(a *AliasConfig) { a.Parameter = "arn:aws:s3:::bucket" }),
		"ssm version label":    alias("billing.ssm", func(a *AliasConfig) { a.ParameterLabel = "prod" }),
		"ssm negative version": alias("billing.ssm", func(a *AliasConfig) { a.ParameterVersion = -1 }),
		"ssm label syntax":     alias("billing-arn", func(a *AliasConfig) { a.ParameterLabel = "1prod" }),
		"ssm type":             alias("billing-arn", func(a *AliasConfig) { a.ParameterType = "StringList" }),
		"ssm with vault field": alias("billing.ssm", func(a *AliasConfig) { a.Field = "x" }),
		"vault traversal":      alias("billing_vault", func(a *AliasConfig) { a.Path = "team/../admin" }),
		"vault no field":       alias("billing_vault", func(a *AliasConfig) { a.Field = "" }),
		"vault version":        alias("billing_vault", func(a *AliasConfig) { a.Version = -1 }),
		"vault long path":      alias("billing_vault", func(a *AliasConfig) { a.Path = strings.Repeat("a/", 200) + "a" }),
		"vault with sm field":  alias("billing_vault", func(a *AliasConfig) { a.SecretID = secretARNValue }),
	}
	for name, change := range cases {
		c := validConfig()
		change(&c)
		if e := c.validate(); e == nil {
			t.Fatal("accepted:", name)
		}
	}
}
