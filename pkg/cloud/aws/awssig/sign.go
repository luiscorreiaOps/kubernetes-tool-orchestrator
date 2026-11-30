// Package awssig signs HTTP requests with AWS Signature Version 4 and obtains
// short-lived credentials from the pod's workload identity (IRSA web identity
// or EKS Pod Identity). It has no AWS SDK dependency and never reads static
// access keys.
package awssig

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	algorithm    = "AWS4-HMAC-SHA256"
	amzDate      = "20060102T150405Z"
	shortDate    = "20060102"
	dateHeader   = "X-Amz-Date"
	tokenHeader  = "X-Amz-Security-Token"
	signedPrefix = "x-amz-"
)

var (
	serviceName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	regionName  = regexp.MustCompile(`^[a-z]{2}(-[a-z0-9]+){1,3}-[0-9]$`)
)

// ValidScope reports whether service and region are well-formed names.
func ValidScope(service, region string) bool {
	return serviceName.MatchString(service) && regionName.MatchString(region)
}

// Credentials are temporary AWS credentials.
type Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	Expires         time.Time
}

// Sign adds X-Amz-Date, X-Amz-Security-Token (when present) and the
// Authorization header to r for body. It signs host, content-type and every
// x-amz-* header; other headers (for example verified context headers) are
// sent unsigned.
func Sign(r *http.Request, body []byte, c Credentials, region, service string, now time.Time) error {
	if !ValidScope(service, region) || c.AccessKeyID == "" || c.SecretAccessKey == "" {
		return fmt.Errorf("invalid signing scope or credentials")
	}
	stamp := now.UTC()
	r.Header.Set(dateHeader, stamp.Format(amzDate))
	if c.SessionToken != "" {
		r.Header.Set(tokenHeader, c.SessionToken)
	}
	names, canonicalHeaders := canonicalHeaders(r)
	payload := sha256.Sum256(body)
	canonical := strings.Join([]string{r.Method, canonicalURI(r.URL), canonicalQuery(r.URL), canonicalHeaders, names, hex.EncodeToString(payload[:])}, "\n")
	scope := stamp.Format(shortDate) + "/" + region + "/" + service + "/aws4_request"
	digest := sha256.Sum256([]byte(canonical))
	toSign := algorithm + "\n" + stamp.Format(amzDate) + "\n" + scope + "\n" + hex.EncodeToString(digest[:])
	key := hmacSHA256([]byte("AWS4"+c.SecretAccessKey), stamp.Format(shortDate))
	for _, part := range []string{region, service, "aws4_request"} {
		key = hmacSHA256(key, part)
	}
	signature := hex.EncodeToString(hmacSHA256(key, toSign))
	r.Header.Set("Authorization", algorithm+" Credential="+c.AccessKeyID+"/"+scope+", SignedHeaders="+names+", Signature="+signature)
	return nil
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

func canonicalHeaders(r *http.Request) (string, string) {
	values := map[string]string{"host": r.Host}
	if values["host"] == "" {
		values["host"] = r.URL.Host
	}
	for name, list := range r.Header {
		lower := strings.ToLower(name)
		if lower == "content-type" || strings.HasPrefix(lower, signedPrefix) {
			trimmed := make([]string, len(list))
			for i, value := range list {
				trimmed[i] = strings.Join(strings.Fields(value), " ")
			}
			values[lower] = strings.Join(trimmed, ",")
		}
	}
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		b.WriteString(name + ":" + values[name] + "\n")
	}
	return strings.Join(names, ";"), b.String()
}

func canonicalURI(u *url.URL) string {
	path := u.EscapedPath()
	if path == "" {
		return "/"
	}
	segments := strings.Split(path, "/")
	for i, segment := range segments {
		// EscapedPath always returns a valid escaping, so this cannot fail.
		unescaped, _ := url.PathUnescape(segment)
		segments[i] = escape(unescaped)
	}
	return strings.Join(segments, "/")
}

func canonicalQuery(u *url.URL) string {
	query := u.Query()
	keys := make([]string, 0, len(query))
	for key := range query {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var parts []string
	for _, key := range keys {
		values := append([]string(nil), query[key]...)
		sort.Strings(values)
		for _, value := range values {
			parts = append(parts, escape(key)+"="+escape(value))
		}
	}
	return strings.Join(parts, "&")
}

// escape is RFC 3986 percent-encoding: unreserved characters stay literal.
func escape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if ('A' <= c && c <= 'Z') || ('a' <= c && c <= 'z') || ('0' <= c && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
			continue
		}
		fmt.Fprintf(&b, "%%%02X", c)
	}
	return b.String()
}
