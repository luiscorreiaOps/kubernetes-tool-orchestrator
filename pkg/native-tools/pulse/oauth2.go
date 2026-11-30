package pulse

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// OAuth2ClientCredentials obtains a probe header from an OAuth 2.0 token
// endpoint with the client credentials grant, for a resource that accepts an
// application token (for example a model gateway behind an identity
// provider). The client secret is read from a mounted file on each token
// request; tokens are cached until a minute before they expire.
type OAuth2ClientCredentials struct {
	TokenURL         string `json:"token_url"`
	ClientID         string `json:"client_id"`
	ClientSecretFile string `json:"client_secret_file"`
	Scope            string `json:"scope,omitempty"`
}

const (
	maxOAuth2Response = 64 << 10
	maxOAuth2Token    = 16 << 10
	oauth2Refresh     = time.Minute
)

var errOAuth2Token = errors.New("probe token unavailable")

func validOAuth2(o *OAuth2ClientCredentials) bool {
	u, e := url.Parse(o.TokenURL)
	return e == nil && u.Scheme == "https" && u.Host != "" && u.User == nil && u.Fragment == "" && len(o.TokenURL) <= 2048 &&
		o.ClientID != "" && len(o.ClientID) <= 256 && !hasControl(o.ClientID) && o.ClientSecretFile != "" &&
		len(o.Scope) <= 512 && !hasControl(o.Scope)
}

type oauth2Token struct {
	value   string
	expires time.Time
}

// oauth2Tokens caches one token per client configuration.
type oauth2Tokens struct {
	mu     sync.Mutex
	tokens map[OAuth2ClientCredentials]oauth2Token
	now    func() time.Time
}

func (p *prober) oauth2(ctx context.Context, o OAuth2ClientCredentials) (string, error) {
	p.tokens.mu.Lock()
	if t, ok := p.tokens.tokens[o]; ok && p.tokens.now().Add(oauth2Refresh).Before(t.expires) {
		p.tokens.mu.Unlock()
		return t.value, nil
	}
	p.tokens.mu.Unlock()
	secret, e := p.readFile(o.ClientSecretFile)
	value := strings.TrimSpace(string(secret))
	clear(secret)
	if e != nil || value == "" || len(secret) > maxHeaderFileBytes || hasControl(value) {
		return "", errHeaderFile
	}
	form := url.Values{"grant_type": {"client_credentials"}}
	if o.Scope != "" {
		form.Set("scope", o.Scope)
	}
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, o.TokenURL, strings.NewReader(form.Encode()))
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", ProbeUserAgent)
	// RFC 6749 section 2.3.1: form-encode the id and secret, then Basic.
	request.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(url.QueryEscape(o.ClientID)+":"+url.QueryEscape(value))))
	response, e := p.client.Do(request)
	if e != nil {
		return "", errOAuth2Token
	}
	defer func() { _ = response.Body.Close() }()
	body, e := io.ReadAll(io.LimitReader(response.Body, maxOAuth2Response+1))
	var answer struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if e != nil || len(body) > maxOAuth2Response || response.StatusCode != http.StatusOK || json.Unmarshal(body, &answer) != nil ||
		answer.AccessToken == "" || len(answer.AccessToken) > maxOAuth2Token || hasControl(answer.AccessToken) || strings.Contains(answer.AccessToken, " ") ||
		!strings.EqualFold(answer.TokenType, "Bearer") || answer.ExpiresIn < 60 || answer.ExpiresIn > 86400 {
		return "", errOAuth2Token
	}
	t := oauth2Token{answer.AccessToken, p.tokens.now().Add(time.Duration(answer.ExpiresIn) * time.Second)}
	p.tokens.mu.Lock()
	p.tokens.tokens[o] = t
	p.tokens.mu.Unlock()
	return t.value, nil
}
