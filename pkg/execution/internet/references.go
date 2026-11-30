package internet

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"
)

const MaxReferenceBytes = 4096

type sourceReference struct {
	URL     string `json:"url"`
	Policy  string `json:"policy"`
	Expires int64  `json:"expires"`
}

func digestPolicy(fingerprint []byte) string {
	digest := sha256.Sum256(fingerprint)
	return base64.RawURLEncoding.EncodeToString(digest[:])
}

func signReference(key []byte, raw string, fingerprint []byte, now time.Time) string {
	body, _ := json.Marshal(sourceReference{raw, digestPolicy(fingerprint), now.Add(5 * time.Minute).Unix()})
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	return base64.RawURLEncoding.EncodeToString(body) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func verifyReference(key []byte, reference string, fingerprint []byte, now time.Time) (string, error) {
	if len(reference) > MaxReferenceBytes {
		return "", denied(stageSource, reasonReferenceInvalid)
	}
	parts := strings.Split(reference, ".")
	if len(parts) != 2 {
		return "", denied(stageSource, reasonReferenceInvalid)
	}
	body, e := base64.RawURLEncoding.DecodeString(parts[0])
	if e != nil {
		return "", denied(stageSource, reasonReferenceInvalid)
	}
	signature, e := base64.RawURLEncoding.DecodeString(parts[1])
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	if e != nil || !hmac.Equal(signature, mac.Sum(nil)) {
		return "", denied(stageSource, reasonReferenceInvalid)
	}
	var source sourceReference
	if json.Unmarshal(body, &source) != nil || source.Policy != digestPolicy(fingerprint) || source.Expires <= now.Unix() || source.Expires > now.Add(5*time.Minute).Unix() {
		return "", denied(stageSource, "reference_expired_or_scope_changed")
	}
	return source.URL, nil
}

// Failure reason of an invalid reference.
const (
	reasonReferenceInvalid = "reference_invalid"
)
