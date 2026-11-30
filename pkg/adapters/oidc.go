package adapters

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// OIDCConfig selects a native OIDC/JWT authenticator. Field tags use omitempty
// because the bootstrap re-encodes provider configuration when it inherits the
// service-wide outbound policy.
type OIDCConfig struct {
	Issuer             string   `json:"issuer,omitempty"`
	Audience           string   `json:"audience,omitempty"`
	JWKSURL            string   `json:"jwks_url,omitempty"`
	Tenant             string   `json:"tenant,omitempty"`
	TenantClaim        string   `json:"tenant_claim,omitempty"`
	ActorClaim         string   `json:"actor_claim,omitempty"`
	Algorithms         []string `json:"algorithms,omitempty"`
	ClockSkewSeconds   int      `json:"clock_skew_seconds,omitempty"`
	JWKSRefreshSeconds int      `json:"jwks_refresh_seconds,omitempty"`
	AllowHTTPJWKS      bool     `json:"allow_http_jwks,omitempty"`
	RequiredGroups     []string `json:"required_groups,omitempty"`
	GroupsClaim        string   `json:"groups_claim,omitempty"`
	ChatSessionClaim   string   `json:"chat_session_claim,omitempty"`
}

const (
	oidcAgentHeader         = "X-Product-Agent-ID"
	oidcSessionHeader       = "X-Chat-Session-ID"
	oidcMaxURLBytes         = 2048
	oidcMaxAudienceBytes    = 1024
	oidcMaxClaimNameBytes   = 64
	oidcMaxGroups           = 32
	oidcMaxGroupBytes       = 256
	oidcDefaultSkewSeconds  = 60
	oidcMaxSkewSeconds      = 300
	oidcDefaultRefreshSecs  = 300
	oidcMinRefreshSecs      = 60
	oidcMaxRefreshSecs      = 86400
	oidcDefaultActorClaim   = "sub"
	oidcDefaultGroupsClaim  = "groups"
	oidcDefaultAlgorithm    = "RS256"
	oidcMaxAlgorithmEntries = 6
)

var (
	errOIDCConfig        = errors.New("invalid oidc configuration")
	errOIDCBearer        = errors.New("bearer token required")
	errOIDCIssuer        = errors.New("token issuer mismatch")
	errOIDCAudience      = errors.New("token audience mismatch")
	errOIDCClaim         = errors.New("required identity claim missing or invalid")
	errOIDCGroups        = errors.New("required group missing")
	errOIDCContextHeader = errors.New("agent and chat session headers required")
)

// OIDCAuth verifies identity-provider access tokens locally against the
// issuer's JWKS. The registry authorizes the requested agent for the
// authenticated actor; with chat_session_claim the token also binds the chat.
type OIDCAuth struct {
	issuer           string
	audience         string
	tenant           string
	tenantClaim      string
	actorClaim       string
	groupsClaim      string
	chatSessionClaim string
	requiredGroups   []string
	algorithms       map[string]bool
	skew             time.Duration
	keys             *jwksCache
	now              func() time.Time
}

// NewOIDCAuth validates the configuration and prepares a lazily loaded JWKS
// cache. No network call happens until the first request.
func NewOIDCAuth(config OIDCConfig, outbound egress.Config) (*OIDCAuth, error) {
	if e := validateOIDCConfig(config); e != nil {
		return nil, e
	}
	algorithms, e := oidcAlgorithms(config.Algorithms)
	if e != nil {
		return nil, e
	}
	cache, e := newJWKSCache(config.JWKSURL, oidcRefresh(config.JWKSRefreshSeconds), outbound)
	if e != nil {
		return nil, e
	}
	skew := cmpDefault(config.ClockSkewSeconds, oidcDefaultSkewSeconds)
	return &OIDCAuth{
		issuer: config.Issuer, audience: config.Audience, tenant: config.Tenant, tenantClaim: config.TenantClaim,
		actorClaim: cmpDefault(config.ActorClaim, oidcDefaultActorClaim), groupsClaim: cmpDefault(config.GroupsClaim, oidcDefaultGroupsClaim),
		chatSessionClaim: config.ChatSessionClaim,
		requiredGroups:   slices.Clone(config.RequiredGroups), algorithms: algorithms,
		skew: time.Duration(skew) * time.Second, keys: cache, now: time.Now,
	}, nil
}

func cmpDefault[T comparable](value, fallback T) T {
	var zero T
	if value == zero {
		return fallback
	}
	return value
}

func oidcRefresh(seconds int) time.Duration {
	return time.Duration(cmpDefault(seconds, oidcDefaultRefreshSecs)) * time.Second
}

func validateOIDCConfig(c OIDCConfig) error {
	issuer, e := url.Parse(c.Issuer)
	checks := []bool{
		e == nil && issuer.Scheme == "https" && issuer.Host != "" && issuer.User == nil && issuer.Fragment == "" && len(c.Issuer) <= oidcMaxURLBytes,
		validOIDCText(c.Audience, oidcMaxAudienceBytes),
		(c.Tenant == "") != (c.TenantClaim == ""),
		c.Tenant == "" || validOIDCText(c.Tenant, orchestrator.MaxIdentifierBytes),
		c.TenantClaim == "" || validOIDCText(c.TenantClaim, oidcMaxClaimNameBytes),
		c.ActorClaim == "" || validOIDCText(c.ActorClaim, oidcMaxClaimNameBytes),
		c.GroupsClaim == "" || validOIDCText(c.GroupsClaim, oidcMaxClaimNameBytes),
		c.ClockSkewSeconds >= 0 && c.ClockSkewSeconds <= oidcMaxSkewSeconds,
		c.JWKSRefreshSeconds == 0 || (c.JWKSRefreshSeconds >= oidcMinRefreshSecs && c.JWKSRefreshSeconds <= oidcMaxRefreshSecs),
		validJWKSURL(c.JWKSURL, c.AllowHTTPJWKS),
		c.ChatSessionClaim == "" || validOIDCText(c.ChatSessionClaim, oidcMaxClaimNameBytes),
		validRequiredGroups(c.RequiredGroups),
	}
	if slices.Contains(checks, false) {
		return errOIDCConfig
	}
	return nil
}

func validJWKSURL(raw string, allowHTTP bool) bool {
	u, e := url.Parse(raw)
	if e != nil || len(raw) > oidcMaxURLBytes || u.Host == "" || u.User != nil || u.Fragment != "" {
		return false
	}
	return u.Scheme == "https" || (allowHTTP && u.Scheme == "http")
}

func validRequiredGroups(groups []string) bool {
	if len(groups) > oidcMaxGroups {
		return false
	}
	seen := map[string]bool{}
	for _, group := range groups {
		if !validOIDCText(group, oidcMaxGroupBytes) || seen[group] {
			return false
		}
		seen[group] = true
	}
	return true
}

func oidcAlgorithms(names []string) (map[string]bool, error) {
	if len(names) == 0 {
		names = []string{oidcDefaultAlgorithm}
	}
	if len(names) > oidcMaxAlgorithmEntries {
		return nil, errOIDCConfig
	}
	allowed := map[string]bool{}
	for _, name := range names {
		if _, supported := jwsAlgorithms[name]; !supported || allowed[name] {
			return nil, fmt.Errorf("%w: unsupported or repeated algorithm", errOIDCConfig)
		}
		allowed[name] = true
	}
	return allowed, nil
}

// validOIDCText bounds identity text and rejects control characters.
func validOIDCText(value string, limit int) bool {
	return orchestrator.ValidText(value, limit) && !strings.ContainsFunc(value, unicode.IsControl)
}

// Authenticate verifies the bearer and builds the subject. The server keeps the
// verified Authorization header for downstream identity-bound calls.
func (a *OIDCAuth) Authenticate(ctx context.Context, r *http.Request) (orchestrator.Subject, error) {
	agent, session := r.Header.Get(oidcAgentHeader), r.Header.Get(oidcSessionHeader)
	if !validOIDCText(agent, orchestrator.MaxIdentifierBytes) || !validOIDCText(session, orchestrator.MaxIdentifierBytes) {
		return orchestrator.Subject{}, errOIDCContextHeader
	}
	token, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !found {
		return orchestrator.Subject{}, errOIDCBearer
	}
	claims, e := a.verify(ctx, token)
	if e != nil {
		return orchestrator.Subject{}, e
	}
	subject, e := a.subject(claims)
	if e != nil {
		return orchestrator.Subject{}, e
	}
	// With chat_session_claim set, the issuer vouches for the chat: the
	// header must equal the signed claim. Without it, the chat comes from the
	// header and isolation between chats relies on the actor's own access.
	if a.chatSessionClaim != "" {
		if verified, _ := oidcClaim(claims, a.chatSessionClaim).(string); verified != session {
			return orchestrator.Subject{}, errOIDCContextHeader
		}
	}
	subject.AgentID, subject.SessionID = agent, session
	return subject, nil
}

func (a *OIDCAuth) subject(claims map[string]any) (orchestrator.Subject, error) {
	if claims["iss"] != a.issuer {
		return orchestrator.Subject{}, errOIDCIssuer
	}
	if !audienceContains(claims["aud"], a.audience) {
		return orchestrator.Subject{}, errOIDCAudience
	}
	if e := checkTimes(claims, a.now(), a.skew); e != nil {
		return orchestrator.Subject{}, e
	}
	if !a.hasRequiredGroups(oidcClaim(claims, a.groupsClaim)) {
		return orchestrator.Subject{}, errOIDCGroups
	}
	tenant := a.tenant
	if a.tenantClaim != "" {
		tenant, _ = oidcClaim(claims, a.tenantClaim).(string)
	}
	actor, _ := oidcClaim(claims, a.actorClaim).(string)
	if !validOIDCText(tenant, orchestrator.MaxIdentifierBytes) || !validOIDCText(actor, orchestrator.MaxIdentifierBytes) {
		return orchestrator.Subject{}, errOIDCClaim
	}
	return orchestrator.Subject{TenantID: tenant, ActorID: actor}, nil
}

// oidcClaim prefers an exact claim name before traversing a configured dotted
// path. A present literal value, including null, never falls back to a nested
// claim with different authorization semantics.
func oidcClaim(claims map[string]any, path string) any {
	if value, ok := claims[path]; ok {
		return value
	}
	var value any = claims
	for _, key := range strings.Split(path, ".") {
		object, ok := value.(map[string]any)
		if !ok {
			return nil
		}
		value = object[key]
	}
	return value
}

func audienceContains(value any, audience string) bool {
	switch v := value.(type) {
	case string:
		return v == audience
	case []any:
		return slices.Contains(v, any(audience))
	default:
		return false
	}
}

func (a *OIDCAuth) hasRequiredGroups(value any) bool {
	if len(a.requiredGroups) == 0 {
		return true
	}
	groups, _ := value.([]any)
	for _, required := range a.requiredGroups {
		if !slices.Contains(groups, any(required)) {
			return false
		}
	}
	return true
}
