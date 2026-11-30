package adapters

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/rsa"
	_ "crypto/sha256" // registers SHA-256 for crypto.Hash.New
	_ "crypto/sha512" // registers SHA-384 and SHA-512 for crypto.Hash.New
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"strings"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
)

const (
	jwtMaxBytes      = 8 << 10
	jwtMaxKeyIDBytes = 256
	// jwtMaxNumericDate rejects absurd NumericDate values before conversion.
	jwtMaxNumericDate = 1e11
)

const (
	familyRSA = iota
	familyPSS
	familyEC
)

type jwsAlgorithm struct {
	hash   crypto.Hash
	family int
	curve  string
	size   int
}

// jwsAlgorithms is the closed set of accepted signature algorithms. "none" and
// every HMAC algorithm are intentionally absent.
var jwsAlgorithms = map[string]jwsAlgorithm{
	"RS256": {hash: crypto.SHA256, family: familyRSA},
	"RS384": {hash: crypto.SHA384, family: familyRSA},
	"RS512": {hash: crypto.SHA512, family: familyRSA},
	"PS256": {hash: crypto.SHA256, family: familyPSS},
	"ES256": {hash: crypto.SHA256, family: familyEC, curve: curveP256, size: 32},
	"ES384": {hash: crypto.SHA384, family: familyEC, curve: curveP384, size: 48},
}

var (
	jwtEncoding = base64.RawURLEncoding.Strict()

	jwtHeaderLimits = jsonlimit.Limits{Bytes: 1024, Depth: 2, Nodes: 32, Collection: 16, NumberBytes: 32, Exponent: 0}
	jwtClaimsLimits = jsonlimit.Limits{Bytes: jwtMaxBytes, Depth: 4, Nodes: 2048, Collection: 1024, NumberBytes: 32, Exponent: 20}

	errJWTFormat      = errors.New("malformed bearer token")
	errJWTAlgorithm   = errors.New("token algorithm not allowed")
	errJWTKeyMismatch = errors.New("signing key does not match token algorithm")
	errJWTSignature   = errors.New("token signature invalid")
	errJWTExpired     = errors.New("token expired")
	errJWTNotYetValid = errors.New("token not yet valid")
)

// verify checks structure, algorithm, key and signature, then returns the
// bounded claims. Claim semantics are checked by the caller.
func (a *OIDCAuth) verify(ctx context.Context, token string) (map[string]any, error) {
	if len(token) == 0 || len(token) > jwtMaxBytes || strings.Count(token, ".") != 2 {
		return nil, errJWTFormat
	}
	parts := strings.Split(token, ".")
	header, e := decodeJWTObject(parts[0], jwtHeaderLimits)
	if e != nil {
		return nil, e
	}
	alg, kid, e := a.headerFields(header)
	if e != nil {
		return nil, e
	}
	signature, e := jwtEncoding.DecodeString(parts[2])
	if e != nil || len(signature) == 0 {
		return nil, errJWTFormat
	}
	key, e := a.keys.key(ctx, kid)
	if e != nil {
		return nil, e
	}
	if e := verifySignature(alg, key, []byte(parts[0]+"."+parts[1]), signature); e != nil {
		return nil, e
	}
	return decodeJWTObject(parts[1], jwtClaimsLimits)
}

func (a *OIDCAuth) headerFields(header map[string]any) (string, string, error) {
	alg, _ := header["alg"].(string)
	if !a.algorithms[alg] {
		return "", "", errJWTAlgorithm
	}
	kid, _ := header["kid"].(string)
	if _, critical := header["crit"]; critical || !validOIDCText(kid, jwtMaxKeyIDBytes) {
		return "", "", errJWTFormat
	}
	return alg, kid, nil
}

func decodeJWTObject(segment string, limits jsonlimit.Limits) (map[string]any, error) {
	raw, e := jwtEncoding.DecodeString(segment)
	if e != nil {
		return nil, errJWTFormat
	}
	value, e := jsonlimit.Decode(raw, limits)
	object, isObject := value.(map[string]any)
	if e != nil || !isObject {
		return nil, errJWTFormat
	}
	return object, nil
}

func verifySignature(alg string, key jwk, input, signature []byte) error {
	spec := jwsAlgorithms[alg]
	if key.alg != "" && key.alg != alg {
		return errJWTKeyMismatch
	}
	hash := spec.hash.New()
	hash.Write(input)
	digest := hash.Sum(nil)
	switch spec.family {
	case familyRSA, familyPSS:
		return verifyRSA(spec, key, digest, signature)
	default:
		return verifyECDSA(spec, key, digest, signature)
	}
}

func verifyRSA(spec jwsAlgorithm, key jwk, digest, signature []byte) error {
	if key.rsa == nil {
		return errJWTKeyMismatch
	}
	var e error
	if spec.family == familyPSS {
		e = rsa.VerifyPSS(key.rsa, spec.hash, digest, signature, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
	} else {
		e = rsa.VerifyPKCS1v15(key.rsa, spec.hash, digest, signature)
	}
	if e != nil {
		return errJWTSignature
	}
	return nil
}

func verifyECDSA(spec jwsAlgorithm, key jwk, digest, signature []byte) error {
	if key.ec == nil || key.curve != spec.curve {
		return errJWTKeyMismatch
	}
	if len(signature) != 2*spec.size {
		return errJWTSignature
	}
	r := new(big.Int).SetBytes(signature[:spec.size])
	s := new(big.Int).SetBytes(signature[spec.size:])
	if !ecdsa.Verify(key.ec, digest, r, s) {
		return errJWTSignature
	}
	return nil
}

// checkTimes requires exp and validates optional nbf and iat with clock skew.
func checkTimes(claims map[string]any, now time.Time, skew time.Duration) error {
	expires, ok := numericDate(claims["exp"])
	if !ok {
		return errOIDCClaim
	}
	if now.After(expires.Add(skew)) {
		return errJWTExpired
	}
	for _, name := range [...]string{"nbf", "iat"} {
		value, present := claims[name]
		if !present {
			continue
		}
		moment, ok := numericDate(value)
		if !ok {
			return errOIDCClaim
		}
		if moment.After(now.Add(skew)) {
			return errJWTNotYetValid
		}
	}
	return nil
}

func numericDate(value any) (time.Time, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return time.Time{}, false
	}
	seconds, e := number.Float64()
	if e != nil || seconds < 0 || seconds > jwtMaxNumericDate {
		return time.Time{}, false
	}
	return time.Unix(int64(seconds), 0), true
}
