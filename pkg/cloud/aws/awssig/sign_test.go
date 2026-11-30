package awssig

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

var example = Credentials{AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"}

// AWS Signature Version 4 test suite, "get-vanilla" and "post-vanilla".
func TestSignMatchesTheOfficialTestSuite(t *testing.T) {
	now := time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC)
	for method, want := range map[string]string{
		http.MethodGet:  "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
		http.MethodPost: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b",
	} {
		r, _ := http.NewRequest(method, "https://example.amazonaws.com/", nil)
		if err := Sign(r, nil, example, "us-east-1", "service", now); err != nil {
			t.Fatal(err)
		}
		if got := r.Header.Get("Authorization"); got != want {
			t.Fatalf("%s\n got: %s\nwant: %s", method, got, want)
		}
		if r.Header.Get("X-Amz-Date") != "20150830T123600Z" {
			t.Fatal(r.Header)
		}
	}
}

func TestSignCoversTokenContentTypeQueryAndPath(t *testing.T) {
	r, _ := http.NewRequest(http.MethodPost, "https://gateway.example.amazonaws.com/a b/%7E?z=2&a=1&a=0", strings.NewReader("{}"))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Tenant-ID", "unsigned context")
	r.Header.Set("X-Amz-Meta", "  spaced   value ")
	session := example
	session.SessionToken = "session-token"
	if err := Sign(r, []byte("{}"), session, "us-east-1", "bedrock-agentcore", time.Unix(0, 0)); err != nil {
		t.Fatal(err)
	}
	auth := r.Header.Get("Authorization")
	if !strings.Contains(auth, "SignedHeaders=content-type;host;x-amz-date;x-amz-meta;x-amz-security-token,") || r.Header.Get("X-Amz-Security-Token") != "session-token" || strings.Contains(auth, "x-tenant-id") {
		t.Fatal(auth)
	}
	for _, check := range []struct{ raw, want string }{{"/a b/~", "/a%20b/~"}, {"", "/"}, {"/%zz", "/%25zz"}} {
		r.URL.RawPath, r.URL.Path = "", check.raw
		if check.raw == "/%zz" {
			r.URL.RawPath = check.raw
		}
		if got := canonicalURI(r.URL); got != check.want {
			t.Fatal(check.raw, got)
		}
	}
	if got := canonicalQuery(r.URL); got != "a=0&a=1&z=2" {
		t.Fatal(got)
	}
}

func TestSignRejectsInvalidScopeAndCredentials(t *testing.T) {
	r, _ := http.NewRequest(http.MethodGet, "https://x.amazonaws.com/", nil)
	for _, c := range []struct {
		service, region string
		creds           Credentials
	}{
		{"Service!", "us-east-1", example}, {"svc", "moon", example}, {"svc", "us-east-1", Credentials{}},
	} {
		if Sign(r, nil, c.creds, c.region, c.service, time.Now()) == nil {
			t.Fatal(c)
		}
	}
	r.Host = ""
	if err := Sign(r, nil, example, "eu-west-1", "svc", time.Now()); err != nil {
		t.Fatal(err)
	}
	r.Host = "override.example"
	if err := Sign(r, nil, example, "eu-west-1", "svc", time.Now()); err != nil || !strings.Contains(r.Header.Get("Authorization"), "SignedHeaders=host;x-amz-date") {
		t.Fatal(err)
	}
}
