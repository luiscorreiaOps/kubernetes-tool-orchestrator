package awssig

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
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
	// refreshBefore renews credentials this long before they expire.
	refreshBefore     = 5 * time.Minute
	maxIdentityToken  = 16 << 10
	maxIdentityAnswer = 64 << 10
	sessionDuration   = "3600"
)

var roleARN = regexp.MustCompile(`^arn:aws[a-z-]*:iam::[0-9]{12}:role/[A-Za-z0-9+=,.@_/-]{1,512}$`)

// Pod Identity agent addresses; any other container credential URL must be https.
var podIdentityHosts = map[string]bool{"169.254.170.23": true, "[fd00:ec2::23]": true}

// Provider returns cached temporary credentials, renewing them before expiry.
// Concurrent callers share one renewal.
type Provider struct {
	fetch  func(context.Context) (Credentials, error)
	now    func() time.Time
	mu     sync.Mutex
	cached Credentials
}

// Retrieve returns credentials valid for at least refreshBefore.
func (p *Provider) Retrieve(ctx context.Context) (Credentials, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cached.AccessKeyID != "" && p.now().Add(refreshBefore).Before(p.cached.Expires) {
		return p.cached, nil
	}
	c, err := p.fetch(ctx)
	if err != nil {
		return Credentials{}, err
	}
	if c.AccessKeyID == "" || c.SecretAccessKey == "" || c.SessionToken == "" || !p.now().Before(c.Expires) {
		return Credentials{}, fmt.Errorf("workload identity returned unusable credentials")
	}
	p.cached = c
	return c, nil
}

// Environment reads the variables Kubernetes injects for workload identity.
type Environment struct {
	Lookup   func(string) (string, bool)
	ReadFile func(string) ([]byte, error)
}

// FromEnvironment selects EKS Pod Identity (AWS_CONTAINER_CREDENTIALS_FULL_URI
// with AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE) or IRSA (AWS_ROLE_ARN with
// AWS_WEB_IDENTITY_TOKEN_FILE). Static access keys are never used.
func FromEnvironment(client *http.Client, region string, env Environment) (*Provider, error) {
	if env.Lookup == nil {
		env.Lookup = os.LookupEnv
	}
	if env.ReadFile == nil {
		env.ReadFile = os.ReadFile
	}
	if uri, ok := env.Lookup("AWS_CONTAINER_CREDENTIALS_FULL_URI"); ok {
		tokenFile, _ := env.Lookup("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE")
		return containerProvider(client, uri, tokenFile, env.ReadFile)
	}
	role, hasRole := env.Lookup("AWS_ROLE_ARN")
	tokenFile, hasToken := env.Lookup("AWS_WEB_IDENTITY_TOKEN_FILE")
	if !hasRole || !hasToken {
		return nil, fmt.Errorf("no workload identity: set up EKS Pod Identity or IRSA for this service account")
	}
	return webIdentityProvider(client, region, role, tokenFile, env.ReadFile)
}

func readToken(read func(string) ([]byte, error), file string) (string, error) {
	data, err := read(file)
	token := strings.TrimSpace(string(data))
	if err != nil || token == "" || len(data) > maxIdentityToken || strings.ContainsAny(token, "\r\n") {
		return "", fmt.Errorf("workload identity token unavailable")
	}
	return token, nil
}

func containerProvider(client *http.Client, uri, tokenFile string, read func(string) ([]byte, error)) (*Provider, error) {
	u, err := url.Parse(uri)
	agent := u != nil && u.Scheme == "http" && podIdentityHosts[u.Host]
	if err != nil || u.User != nil || (u.Scheme != "https" && !agent) || tokenFile == "" {
		return nil, fmt.Errorf("container credential URL must be the Pod Identity agent or https, with a token file")
	}
	fetch := func(ctx context.Context) (Credentials, error) {
		token, err := readToken(read, tokenFile)
		if err != nil {
			return Credentials{}, err
		}
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
		request.Header.Set("Authorization", token)
		var answer struct {
			AccessKeyID     string    `json:"AccessKeyId"`
			SecretAccessKey string    `json:"SecretAccessKey"`
			Token           string    `json:"Token"`
			Expiration      time.Time `json:"Expiration"`
		}
		if err := call(client, request, func(body []byte) error { return json.Unmarshal(body, &answer) }); err != nil {
			return Credentials{}, err
		}
		return Credentials{AccessKeyID: answer.AccessKeyID, SecretAccessKey: answer.SecretAccessKey, SessionToken: answer.Token, Expires: answer.Expiration}, nil
	}
	return &Provider{fetch: fetch, now: time.Now}, nil
}

func webIdentityProvider(client *http.Client, region, role, tokenFile string, read func(string) ([]byte, error)) (*Provider, error) {
	if !roleARN.MatchString(role) || !regionName.MatchString(region) || tokenFile == "" {
		return nil, fmt.Errorf("IRSA needs a valid AWS_ROLE_ARN, region and AWS_WEB_IDENTITY_TOKEN_FILE")
	}
	endpoint := "https://sts." + region + ".amazonaws.com/"
	fetch := func(ctx context.Context) (Credentials, error) {
		token, err := readToken(read, tokenFile)
		if err != nil {
			return Credentials{}, err
		}
		session := make([]byte, 8)
		_, _ = rand.Read(session)
		form := url.Values{"Action": {"AssumeRoleWithWebIdentity"}, "Version": {"2011-06-15"}, "RoleArn": {role}, "RoleSessionName": {"kto-" + hex.EncodeToString(session)}, "WebIdentityToken": {token}, "DurationSeconds": {sessionDuration}}
		request, _ := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		var answer struct {
			Credentials struct {
				AccessKeyID     string    `xml:"AccessKeyId"`
				SecretAccessKey string    `xml:"SecretAccessKey"`
				SessionToken    string    `xml:"SessionToken"`
				Expiration      time.Time `xml:"Expiration"`
			} `xml:"AssumeRoleWithWebIdentityResult>Credentials"`
		}
		if err := call(client, request, func(body []byte) error { return xml.Unmarshal(body, &answer) }); err != nil {
			return Credentials{}, err
		}
		c := answer.Credentials
		return Credentials{AccessKeyID: c.AccessKeyID, SecretAccessKey: c.SecretAccessKey, SessionToken: c.SessionToken, Expires: c.Expiration}, nil
	}
	return &Provider{fetch: fetch, now: time.Now}, nil
}

// call performs one bounded identity request; errors never carry the answer.
func call(client *http.Client, request *http.Request, decode func([]byte) error) error {
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("workload identity endpoint unavailable")
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxIdentityAnswer+1))
	if err != nil || response.StatusCode != http.StatusOK || len(body) > maxIdentityAnswer || decode(body) != nil {
		return fmt.Errorf("workload identity request rejected (status %d)", response.StatusCode)
	}
	return nil
}
