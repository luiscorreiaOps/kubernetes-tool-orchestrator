// Package entra obtains Microsoft Entra ID access tokens for a target without
// a stored client secret. The pod's federated service-account token (Azure
// Workload Identity) is the client assertion. Two grants are supported: the
// application's own token (client credentials) and a token for the verified
// user (on-behalf-of), exchanged from the user's own Entra access token.
package entra

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	defaultAuthority = "https://login.microsoftonline.com/"
	maxTokenResponse = 64 << 10
	maxAssertion     = 16 << 10
	// refreshBefore renews a cached token this long before it expires.
	refreshBefore = 5 * time.Minute
	// maxUserTokens bounds the on-behalf-of cache (one entry per user token
	// and scope); the entries closest to expiry are dropped first.
	maxUserTokens = 1024
)

// ErrRefused is an exchange the identity platform refused for this user or
// assertion (for example consent, conditional access or an expired user
// token), as opposed to the platform being unavailable.
var ErrRefused = errors.New("token exchange refused")

var (
	tenantID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.-]{0,127}$`)
	clientID = regexp.MustCompile(`^[0-9a-fA-F-]{36}$`)
	scopes   = regexp.MustCompile(`^[A-Za-z0-9._:/~-]+( [A-Za-z0-9._:/~-]+){0,7}$`)
)

// ValidScope reports whether scope is one to eight space-separated scope
// values, such as "<resource>/.default".
func ValidScope(scope string) bool { return len(scope) <= 1024 && scopes.MatchString(scope) }

// Environment reads the variables Azure Workload Identity injects.
type Environment struct {
	Lookup   func(string) (string, bool)
	ReadFile func(string) ([]byte, error)
}

// Provider issues and caches tokens for one tenant and client.
type Provider struct {
	client    *http.Client
	endpoint  string
	clientID  string
	tokenFile string
	read      func(string) ([]byte, error)
	now       func() time.Time

	mu    sync.Mutex
	app   map[string]token
	users map[string]token
}

type token struct {
	value   string
	expires time.Time
}

// FromEnvironment reads AZURE_TENANT_ID, AZURE_CLIENT_ID,
// AZURE_FEDERATED_TOKEN_FILE and the optional AZURE_AUTHORITY_HOST (https).
// No client secret or certificate is ever read.
func FromEnvironment(client *http.Client, env Environment) (*Provider, error) {
	if env.Lookup == nil {
		env.Lookup = os.LookupEnv
	}
	if env.ReadFile == nil {
		env.ReadFile = os.ReadFile
	}
	tenant, _ := env.Lookup("AZURE_TENANT_ID")
	id, _ := env.Lookup("AZURE_CLIENT_ID")
	file, _ := env.Lookup("AZURE_FEDERATED_TOKEN_FILE")
	authority, ok := env.Lookup("AZURE_AUTHORITY_HOST")
	if !ok || authority == "" {
		authority = defaultAuthority
	}
	u, err := url.Parse(authority)
	if !tenantID.MatchString(tenant) || !clientID.MatchString(id) || file == "" || err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("no Azure workload identity: set AZURE_TENANT_ID, AZURE_CLIENT_ID and AZURE_FEDERATED_TOKEN_FILE for this service account")
	}
	endpoint := strings.TrimSuffix(authority, "/") + "/" + tenant + "/oauth2/v2.0/token"
	return &Provider{client: client, endpoint: endpoint, clientID: id, tokenFile: file, read: env.ReadFile, now: time.Now, app: map[string]token{}, users: map[string]token{}}, nil
}

// AppToken returns the application's own token for scope.
func (p *Provider) AppToken(ctx context.Context, scope string) (string, error) {
	return p.cached(ctx, p.app, scope, url.Values{"grant_type": {"client_credentials"}, "scope": {scope}})
}

// OnBehalfOf exchanges the user's Entra access token (issued to this client)
// for a token of scope that acts as that user. Tokens are cached per user
// token and scope, never shared between users.
func (p *Provider) OnBehalfOf(ctx context.Context, userToken, scope string) (string, error) {
	if userToken == "" || len(userToken) > maxAssertion || strings.ContainsAny(userToken, " \r\n") {
		return "", ErrRefused
	}
	digest := sha256.Sum256([]byte(scope + "\n" + userToken))
	form := url.Values{"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"}, "requested_token_use": {"on_behalf_of"}, "assertion": {userToken}, "scope": {scope}}
	return p.cached(ctx, p.users, hex.EncodeToString(digest[:]), form)
}

func (p *Provider) cached(ctx context.Context, cache map[string]token, key string, form url.Values) (string, error) {
	p.mu.Lock()
	if t, ok := cache[key]; ok && p.now().Add(refreshBefore).Before(t.expires) {
		p.mu.Unlock()
		return t.value, nil
	}
	p.mu.Unlock()
	t, err := p.request(ctx, form)
	if err != nil {
		return "", err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(cache) >= maxUserTokens {
		evict(cache, p.now())
	}
	cache[key] = t
	return t.value, nil
}

// evict drops expired entries and, if still full, the one expiring first.
func evict(cache map[string]token, now time.Time) {
	soonest := ""
	for key, t := range cache {
		if !now.Before(t.expires) {
			delete(cache, key)
		} else if soonest == "" || t.expires.Before(cache[soonest].expires) {
			soonest = key
		}
	}
	if len(cache) >= maxUserTokens {
		delete(cache, soonest)
	}
}

func (p *Provider) request(ctx context.Context, form url.Values) (token, error) {
	assertion, err := p.read(p.tokenFile)
	federated := strings.TrimSpace(string(assertion))
	if err != nil || federated == "" || len(federated) > maxAssertion {
		return token{}, fmt.Errorf("federated service-account token unavailable")
	}
	form.Set("client_id", p.clientID)
	form.Set("client_assertion_type", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
	form.Set("client_assertion", federated)
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, strings.NewReader(form.Encode()))
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.Header.Set("Accept", "application/json")
	response, err := p.client.Do(request)
	if err != nil {
		return token{}, fmt.Errorf("identity platform unavailable")
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxTokenResponse+1))
	switch {
	case err != nil || len(body) > maxTokenResponse:
		return token{}, fmt.Errorf("identity platform answer invalid")
	case response.StatusCode == http.StatusBadRequest || response.StatusCode == http.StatusUnauthorized:
		return token{}, ErrRefused
	case response.StatusCode != http.StatusOK:
		return token{}, fmt.Errorf("identity platform unavailable")
	}
	var answer struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if json.Unmarshal(body, &answer) != nil || answer.AccessToken == "" || len(answer.AccessToken) > maxAssertion || strings.ContainsAny(answer.AccessToken, " \r\n") || !strings.EqualFold(answer.TokenType, "Bearer") || answer.ExpiresIn < 60 || answer.ExpiresIn > 86400 {
		return token{}, fmt.Errorf("identity platform answer invalid")
	}
	return token{value: answer.AccessToken, expires: p.now().Add(time.Duration(answer.ExpiresIn) * time.Second)}, nil
}
