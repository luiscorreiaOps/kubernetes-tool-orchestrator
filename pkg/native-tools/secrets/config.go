// Package secrets is the trusted side of tool_orchestrator_get_vault: an
// operator catalog of secret aliases, sealed single-use handles, and read-only
// adapters for AWS Secrets Manager, AWS Systems Manager Parameter Store and
// HashiCorp Vault KV v2. It never returns a value to a model: a value is only
// resolved at dispatch and handed to the core as one request header.
//
// There is no write, rotate, delete, list or enumerate operation, and no
// fallback from one backend to another.
package secrets

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// Backend kinds. Each is a separate adapter; an alias names exactly one.
const (
	KindSecretsManager = "aws_secrets_manager"
	KindParameterStore = "aws_ssm_parameter_store"
	KindVaultKV2       = "vault_kv2"
)

// Limits of the operator catalog.
const (
	MaxBackends        = 16
	MaxAliases         = 64
	MaxAliasTargets    = 16
	MaxAliasTools      = 64
	MinTTLSeconds      = 10
	MaxTTLSeconds      = 300
	DefaultTTLSeconds  = 60
	MaxConsumedHandles = 1 << 20
	// DefaultConsumedHandles bounds the in-memory set of redeemed handles.
	DefaultConsumedHandles = 1 << 16
	maxGrantsPerMinute     = 600
	defaultActorGrants     = 30
	defaultAliasGrants     = 120
	maxBackendConcurrency  = 16
	defaultConcurrency     = 4
	maxBackendTimeout      = 30
	defaultBackendTimeout  = 5
)

// Config is the "secrets" block of the service configuration. Aliases,
// sources and injection are defined only here: an agent can never supply a
// URL, ARN, path, parameter name or header.
type Config struct {
	// HandleKeyFile holds the 32-byte handle sealing key, base64 or hex
	// encoded, in a private regular file (for example a mounted Secret).
	HandleKeyFile string `json:"handle_key_file"`
	// RequireAudit (default true) refuses grants and redemptions whose audit
	// events cannot be reserved in the audit queue.
	RequireAudit *bool `json:"require_audit,omitempty"`
	// ConsumedHandles bounds the redeemed-handle set (default 65536).
	ConsumedHandles int `json:"consumed_handles,omitempty"`
	// ActorGrantsPerMinute and AliasGrantsPerMinute limit get_vault grants
	// per tenant actor and per tenant alias on each replica.
	ActorGrantsPerMinute int                      `json:"actor_grants_per_minute,omitempty"`
	AliasGrantsPerMinute int                      `json:"alias_grants_per_minute,omitempty"`
	Backends             map[string]BackendConfig `json:"backends"`
	Aliases              map[string]AliasConfig   `json:"aliases"`
}

// BackendConfig is one secret source. Region/endpoint (AWS) or
// address/namespace (Vault) are fixed here, never per call.
type BackendConfig struct {
	Kind string `json:"kind"`
	// Region and the optional https Endpoint (for example a VPC endpoint)
	// select the AWS service endpoint.
	Region   string `json:"region,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
	// Address and Namespace select the Vault server.
	Address        string          `json:"address,omitempty"`
	Namespace      string          `json:"namespace,omitempty"`
	KubernetesAuth *KubernetesAuth `json:"kubernetes_auth,omitempty"`
	// Concurrency bounds simultaneous requests to this backend (1-16, default 4).
	Concurrency int `json:"concurrency,omitempty"`
	// TimeoutSeconds bounds one resolution (1-30, default 5).
	TimeoutSeconds int `json:"timeout_seconds,omitempty"`
	// Outbound overrides the service outbound policy for this backend.
	Outbound egress.Config `json:"outbound,omitempty"`
}

// KubernetesAuth logs in to Vault with the pod's projected service-account
// token. There is no static token option.
type KubernetesAuth struct {
	Mount     string `json:"mount,omitempty"`
	Role      string `json:"role"`
	TokenFile string `json:"token_file"`
}

// AliasConfig is one secret alias: its fixed source, how the value is
// injected, and which tools and targets may use it.
type AliasConfig struct {
	Backend string `json:"backend"`
	// AWS Secrets Manager: a full secret ARN, an optional version stage or ID,
	// and an optional top-level JSON key of the SecretString.
	SecretID     string `json:"secret_id,omitempty"`
	VersionStage string `json:"version_stage,omitempty"`
	VersionID    string `json:"version_id,omitempty"`
	JSONKey      string `json:"json_key,omitempty"`
	// AWS Parameter Store: a parameter name or ARN, an optional version or
	// label, and the expected type (SecureString by default).
	Parameter        string `json:"parameter,omitempty"`
	ParameterVersion int    `json:"parameter_version,omitempty"`
	ParameterLabel   string `json:"parameter_label,omitempty"`
	ParameterType    string `json:"parameter_type,omitempty"`
	// Vault KV v2: mount, path, optional version (0 is the latest) and field.
	Mount   string       `json:"mount,omitempty"`
	Path    string       `json:"path,omitempty"`
	Version int          `json:"version,omitempty"`
	Field   string       `json:"field,omitempty"`
	Inject  InjectConfig `json:"inject"`
	// Targets are target aliases (http or mcp) that may receive the value and
	// Tools the tool IDs whose calls may carry a handle for it.
	Targets    []string `json:"targets"`
	Tools      []string `json:"tools"`
	TTLSeconds int      `json:"ttl_seconds,omitempty"`
}

// InjectConfig names the request header that carries the value and its
// format: "raw" (default) or "bearer" ("Bearer <value>").
type InjectConfig struct {
	Header string `json:"header"`
	Format string `json:"format,omitempty"`
}

var (
	name             = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,62}$`)
	headerName       = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9-]{0,63}$`)
	secretARN        = regexp.MustCompile(`^arn:aws[a-z-]*:secretsmanager:([a-z]{2}(-[a-z0-9]+){1,3}-[0-9]):[0-9]{12}:secret:[A-Za-z0-9/_+=.@-]{1,512}$`)
	versionStage     = regexp.MustCompile(`^[A-Za-z0-9_+=.@-]{1,256}$`)
	versionID        = regexp.MustCompile(`^[A-Za-z0-9-]{32,64}$`)
	jsonKey          = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
	parameterARN     = regexp.MustCompile(`^arn:aws[a-z-]*:ssm:([a-z]{2}(-[a-z0-9]+){1,3}-[0-9]):[0-9]{12}:parameter/[A-Za-z0-9_./-]+$`)
	parameterName    = regexp.MustCompile(`^/?[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*$`)
	parameterLabel   = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,99}$`)
	vaultSegment     = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}$`)
	vaultRole        = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
	vaultField       = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
	forbiddenHeaders = map[string]bool{"Host": true, "Content-Length": true, "Content-Type": true, "Transfer-Encoding": true, "Connection": true, "Keep-Alive": true, "Proxy-Authorization": true, "Proxy-Authenticate": true, "Proxy-Connection": true, "Te": true, "Trailer": true, "Upgrade": true, "Cookie": true, "Set-Cookie": true, "Accept": true, "Expect": true, "Forwarded": true}
)

// ParseConfig decodes the secrets block strictly: an unknown field, a
// trailing document or any invalid setting fails startup.
func ParseConfig(raw json.RawMessage) (Config, error) {
	var c Config
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if e := decoder.Decode(&c); e != nil {
		return Config{}, fmt.Errorf("secrets: %w", e)
	}
	if decoder.More() {
		return Config{}, fmt.Errorf("secrets: trailing data")
	}
	return c, c.validate()
}

// RequiresAudit reports the effective require_audit setting.
func (c Config) RequiresAudit() bool { return c.RequireAudit == nil || *c.RequireAudit }

func (c Config) validate() error {
	if !path.IsAbs(c.HandleKeyFile) {
		return fmt.Errorf("secrets.handle_key_file must be an absolute path")
	}
	if c.ConsumedHandles < 0 || c.ConsumedHandles > MaxConsumedHandles {
		return fmt.Errorf("secrets.consumed_handles must be 0..%d", MaxConsumedHandles)
	}
	if c.ActorGrantsPerMinute < 0 || c.ActorGrantsPerMinute > maxGrantsPerMinute || c.AliasGrantsPerMinute < 0 || c.AliasGrantsPerMinute > maxGrantsPerMinute {
		return fmt.Errorf("secrets grant rates must be 0..%d per minute", maxGrantsPerMinute)
	}
	if len(c.Backends) == 0 || len(c.Backends) > MaxBackends || len(c.Aliases) == 0 || len(c.Aliases) > MaxAliases {
		return fmt.Errorf("secrets needs 1..%d backends and 1..%d aliases", MaxBackends, MaxAliases)
	}
	for id, backend := range c.Backends {
		if e := backend.validate(id); e != nil {
			return e
		}
	}
	for id, alias := range c.Aliases {
		backend, ok := c.Backends[alias.Backend]
		if !name.MatchString(id) || !ok {
			return fmt.Errorf("secrets.aliases[%q]: invalid alias name or unknown backend", id)
		}
		if e := alias.validate(backend); e != nil {
			return fmt.Errorf("secrets.aliases[%q]: %w", id, e)
		}
	}
	return nil
}

func validLimits(b BackendConfig) bool {
	return b.Concurrency >= 0 && b.Concurrency <= maxBackendConcurrency && b.TimeoutSeconds >= 0 && b.TimeoutSeconds <= maxBackendTimeout
}

// httpsBase reports whether raw is an https URL without credentials, query,
// fragment or path (other than "/").
func httpsBase(raw string) bool {
	u, e := url.Parse(raw)
	return e == nil && len(raw) <= 2048 && u.Scheme == "https" && u.Host != "" && u.User == nil && u.RawQuery == "" && u.Fragment == "" && (u.Path == "" || u.Path == "/")
}

func (b BackendConfig) validate(id string) error {
	if !name.MatchString(id) || !validLimits(b) {
		return fmt.Errorf("secrets.backends[%q]: invalid name, concurrency (1-16) or timeout_seconds (1-30)", id)
	}
	switch b.Kind {
	case KindSecretsManager, KindParameterStore:
		if !awssig.ValidScope("ssm", b.Region) || (b.Endpoint != "" && !httpsBase(b.Endpoint)) || b.Address != "" || b.Namespace != "" || b.KubernetesAuth != nil {
			return fmt.Errorf("secrets.backends[%q]: AWS backends need a region and an optional https endpoint only", id)
		}
	case KindVaultKV2:
		auth := b.KubernetesAuth
		if !httpsBase(b.Address) || b.Region != "" || b.Endpoint != "" || (b.Namespace != "" && !validVaultPath(b.Namespace)) || auth == nil || !vaultRole.MatchString(auth.Role) || !path.IsAbs(auth.TokenFile) || (auth.Mount != "" && !validVaultPath(auth.Mount)) {
			return fmt.Errorf("secrets.backends[%q]: vault_kv2 needs an https address, optional namespace and kubernetes_auth with role and absolute token_file", id)
		}
	default:
		return fmt.Errorf("secrets.backends[%q]: kind must be %s, %s or %s", id, KindSecretsManager, KindParameterStore, KindVaultKV2)
	}
	return nil
}

// validVaultPath accepts slash-separated segments without "." or "..".
func validVaultPath(value string) bool {
	if len(value) > 256 {
		return false
	}
	for _, segment := range strings.Split(value, "/") {
		if !vaultSegment.MatchString(segment) || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

func validIDs(ids []string, limit int) bool {
	if len(ids) == 0 || len(ids) > limit {
		return false
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if !orchestrator.ValidText(id, orchestrator.MaxIdentifierBytes) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

func (a AliasConfig) validate(b BackendConfig) error {
	canonical := http.CanonicalHeaderKey(a.Inject.Header)
	if !headerName.MatchString(a.Inject.Header) || forbiddenHeaders[canonical] || strings.HasPrefix(canonical, "X-Kto-") || (a.Inject.Format != "" && a.Inject.Format != "raw" && a.Inject.Format != "bearer") {
		return fmt.Errorf("inject needs a non-reserved header name and format raw or bearer")
	}
	if !validIDs(a.Targets, MaxAliasTargets) || !validIDs(a.Tools, MaxAliasTools) {
		return fmt.Errorf("targets (1-%d) and tools (1-%d) must be distinct identifiers", MaxAliasTargets, MaxAliasTools)
	}
	if a.TTLSeconds != 0 && (a.TTLSeconds < MinTTLSeconds || a.TTLSeconds > MaxTTLSeconds) {
		return fmt.Errorf("ttl_seconds must be %d..%d", MinTTLSeconds, MaxTTLSeconds)
	}
	switch b.Kind {
	case KindSecretsManager:
		return a.validateSecretsManager(b)
	case KindParameterStore:
		return a.validateParameter(b)
	default:
		return a.validateVault()
	}
}

func (a AliasConfig) validateSecretsManager(b BackendConfig) error {
	match := secretARN.FindStringSubmatch(a.SecretID)
	if match == nil || match[1] != b.Region || (a.VersionStage != "" && a.VersionID != "") || (a.VersionStage != "" && !versionStage.MatchString(a.VersionStage)) || (a.VersionID != "" && !versionID.MatchString(a.VersionID)) || (a.JSONKey != "" && !jsonKey.MatchString(a.JSONKey)) {
		return fmt.Errorf("aws_secrets_manager needs a secret ARN in the backend region and at most one of version_stage or version_id")
	}
	if a.Parameter != "" || a.ParameterVersion != 0 || a.ParameterLabel != "" || a.ParameterType != "" || a.Mount != "" || a.Path != "" || a.Version != 0 || a.Field != "" {
		return fmt.Errorf("fields of another backend kind are not allowed")
	}
	return nil
}

func (a AliasConfig) validateParameter(b BackendConfig) error {
	arn := parameterARN.FindStringSubmatch(a.Parameter)
	valid := len(a.Parameter) <= 2048 && (arn != nil && arn[1] == b.Region) || (arn == nil && !strings.HasPrefix(a.Parameter, "arn:") && len(a.Parameter) <= 1011 && parameterName.MatchString(a.Parameter))
	if !valid || a.ParameterVersion < 0 || (a.ParameterVersion != 0 && a.ParameterLabel != "") || (a.ParameterLabel != "" && !parameterLabel.MatchString(a.ParameterLabel)) || (a.ParameterType != "" && a.ParameterType != "SecureString" && a.ParameterType != "String") {
		return fmt.Errorf("aws_ssm_parameter_store needs a parameter name or ARN in the backend region, at most one of parameter_version or parameter_label, and parameter_type SecureString or String")
	}
	if a.SecretID != "" || a.VersionStage != "" || a.VersionID != "" || a.JSONKey != "" || a.Mount != "" || a.Path != "" || a.Version != 0 || a.Field != "" {
		return fmt.Errorf("fields of another backend kind are not allowed")
	}
	return nil
}

func (a AliasConfig) validateVault() error {
	if !validVaultPath(a.Mount) || !validVaultPath(a.Path) || a.Version < 0 || !vaultField.MatchString(a.Field) {
		return fmt.Errorf("vault_kv2 needs mount, path, field and a version >= 0")
	}
	if a.SecretID != "" || a.VersionStage != "" || a.VersionID != "" || a.JSONKey != "" || a.Parameter != "" || a.ParameterVersion != 0 || a.ParameterLabel != "" || a.ParameterType != "" {
		return fmt.Errorf("fields of another backend kind are not allowed")
	}
	return nil
}
