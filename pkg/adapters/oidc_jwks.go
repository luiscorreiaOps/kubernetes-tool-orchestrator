package adapters

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"io"
	"math"
	"math/big"
	"net/http"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

const (
	curveP256 = "P-256"
	curveP384 = "P-384"

	jwksMaxBytes       = 64 << 10
	jwksMaxKeys        = 32
	jwksTimeout        = 3 * time.Second
	jwksRetryInterval  = 30 * time.Second
	jwksForcedInterval = 30 * time.Second
	jwksMaxStale       = 24 * time.Hour
	rsaMinBits         = 2048
	rsaMaxBits         = 8192
	rsaMaxExponentSize = 4
)

var (
	errJWKSUnavailable = errors.New("signing keys unavailable")
	errJWKSEnvelope    = errors.New("signing key set exceeds envelope")
	errJWKSDocument    = errors.New("invalid signing key set")
	errJWKSStale       = errors.New("signing keys stale")
	errJWKSUnknownKey  = errors.New("unknown signing key")
)

type jwk struct {
	alg   string
	curve string
	rsa   *rsa.PublicKey
	ec    *ecdsa.PublicKey
}

type rawJWK struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

// jwksCache keeps the last good key set. A scheduled refresh runs when keys are
// older than the refresh interval; an unknown key ID forces at most one fetch
// per jwksForcedInterval. Failed fetches retry after jwksRetryInterval and keep
// the last good keys until they are older than jwksMaxStale, then fail closed.
type jwksCache struct {
	url     string
	client  *http.Client
	refresh time.Duration
	now     func() time.Time

	mu          sync.Mutex
	keys        map[string]jwk
	fetchedAt   time.Time
	attemptedAt time.Time
	forcedAt    time.Time
}

func newJWKSCache(url string, refresh time.Duration, outbound egress.Config) (*jwksCache, error) {
	policy, e := egress.New(outbound)
	if e != nil {
		return nil, e
	}
	transport := boundedTransport()
	policy.Apply(transport)
	client := &http.Client{Timeout: jwksTimeout, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &jwksCache{url: url, client: client, refresh: refresh, now: time.Now}, nil
}

func (c *jwksCache) key(ctx context.Context, kid string) (jwk, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	refreshed := c.refreshDue(now)
	if refreshed {
		c.load(ctx, now)
	}
	if key, found := c.keys[kid]; found {
		return c.fresh(key, now)
	}
	if !refreshed && now.Sub(c.forcedAt) >= jwksForcedInterval {
		c.forcedAt = now
		c.load(ctx, now)
		if key, found := c.keys[kid]; found {
			return c.fresh(key, now)
		}
	}
	if c.keys == nil {
		return jwk{}, errJWKSUnavailable
	}
	return jwk{}, errJWKSUnknownKey
}

func (c *jwksCache) refreshDue(now time.Time) bool {
	if now.Sub(c.attemptedAt) < jwksRetryInterval {
		return false
	}
	return c.keys == nil || now.Sub(c.fetchedAt) >= c.refresh
}

func (c *jwksCache) fresh(key jwk, now time.Time) (jwk, error) {
	if now.Sub(c.fetchedAt) > jwksMaxStale {
		return jwk{}, errJWKSStale
	}
	return key, nil
}

func (c *jwksCache) load(ctx context.Context, now time.Time) {
	c.attemptedAt = now
	keys, e := c.fetch(ctx)
	if e != nil {
		return
	}
	c.keys, c.fetchedAt = keys, now
}

func (c *jwksCache) fetch(ctx context.Context) (map[string]jwk, error) {
	// A cancelled client request must not abort a fetch that sets the backoff.
	request, _ := http.NewRequestWithContext(context.WithoutCancel(ctx), http.MethodGet, c.url, nil)
	request.Header.Set("Accept", "application/json")
	response, e := c.client.Do(request)
	if e != nil {
		return nil, errJWKSUnavailable
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, errJWKSUnavailable
	}
	body, e := io.ReadAll(io.LimitReader(response.Body, jwksMaxBytes+1))
	if e != nil || len(body) > jwksMaxBytes {
		return nil, errJWKSEnvelope
	}
	return parseJWKS(body)
}

// parseJWKS skips keys that cannot verify signatures (encryption keys, unknown
// types, short RSA moduli) and rejects a set without any usable key.
func parseJWKS(body []byte) (map[string]jwk, error) {
	var document struct {
		Keys []rawJWK `json:"keys"`
	}
	if json.Unmarshal(body, &document) != nil || len(document.Keys) > jwksMaxKeys {
		return nil, errJWKSDocument
	}
	keys, seen := map[string]jwk{}, map[string]bool{}
	for _, raw := range document.Keys {
		if !validOIDCText(raw.Kid, jwtMaxKeyIDBytes) || seen[raw.Kid] {
			return nil, errJWKSDocument
		}
		seen[raw.Kid] = true
		if key, usable := raw.parse(); usable {
			keys[raw.Kid] = key
		}
	}
	if len(keys) == 0 {
		return nil, errJWKSDocument
	}
	return keys, nil
}

func (r rawJWK) parse() (jwk, bool) {
	if _, known := jwsAlgorithms[r.Alg]; (r.Use != "" && r.Use != "sig") || (r.Alg != "" && !known) {
		return jwk{}, false
	}
	switch r.Kty {
	case "RSA":
		key, ok := parseRSAKey(r.N, r.E)
		return jwk{alg: r.Alg, rsa: key}, ok
	case "EC":
		key, ok := parseECKey(r.Crv, r.X, r.Y)
		return jwk{alg: r.Alg, curve: r.Crv, ec: key}, ok
	default:
		return jwk{}, false
	}
}

func parseRSAKey(n, e string) (*rsa.PublicKey, bool) {
	modulus, nErr := jwtEncoding.DecodeString(n)
	exponent, eErr := jwtEncoding.DecodeString(e)
	if nErr != nil || eErr != nil || len(exponent) == 0 || len(exponent) > rsaMaxExponentSize {
		return nil, false
	}
	value := new(big.Int).SetBytes(exponent).Int64()
	key := &rsa.PublicKey{N: new(big.Int).SetBytes(modulus), E: int(value)}
	if bits := key.N.BitLen(); bits < rsaMinBits || bits > rsaMaxBits || value < 3 || value%2 == 0 || value > math.MaxInt32 {
		return nil, false
	}
	return key, true
}

var jwkCurves = map[string]struct {
	curve elliptic.Curve
	size  int
}{curveP256: {elliptic.P256(), 32}, curveP384: {elliptic.P384(), 48}}

func parseECKey(crv, x, y string) (*ecdsa.PublicKey, bool) {
	spec, known := jwkCurves[crv]
	xBytes, xErr := jwtEncoding.DecodeString(x)
	yBytes, yErr := jwtEncoding.DecodeString(y)
	if !known || xErr != nil || yErr != nil || len(xBytes) != spec.size || len(yBytes) != spec.size {
		return nil, false
	}
	key, e := ecdsa.ParseUncompressedPublicKey(spec.curve, append(append([]byte{4}, xBytes...), yBytes...))
	return key, e == nil
}
