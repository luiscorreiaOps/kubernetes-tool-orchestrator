package storage

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
)

type staticCredentials struct {
	credentials awssig.Credentials
	err         error
}

func (s staticCredentials) Retrieve(context.Context) (awssig.Credentials, error) {
	return s.credentials, s.err
}

var testCredentials = staticCredentials{credentials: awssig.Credentials{AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "secret", SessionToken: "session"}}

func TestS3ObjectSignsRequestsToTheBucket(t *testing.T) {
	store, err := NewS3Object(S3Config{Bucket: "kto-snapshots", Region: "us-east-1", Prefix: "workspaces/dev"}, testCredentials)
	if err != nil {
		t.Fatal(err)
	}
	stored := map[string]string{}
	store.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "kto-snapshots.s3.us-east-1.amazonaws.com" || !strings.HasPrefix(r.URL.Path, "/workspaces/dev/") || r.Header.Get("X-Amz-Security-Token") != "session" ||
			!strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/") || !strings.Contains(r.Header.Get("Authorization"), "/us-east-1/s3/aws4_request") ||
			!strings.Contains(r.Header.Get("Authorization"), "x-amz-content-sha256") || len(r.Header.Get("X-Amz-Content-Sha256")) != 64 {
			t.Error("unsigned or misdirected request", r.URL, r.Header)
		}
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			stored[r.URL.Path] = string(body)
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
		default:
			body, ok := stored[r.URL.Path]
			if !ok {
				return &http.Response{StatusCode: 404, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
			}
			return &http.Response{StatusCode: 200, ContentLength: int64(len(body)), Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
		}
	})
	if err = store.Put(t.Context(), "ws-1.enc", []byte("sealed")); err != nil {
		t.Fatal(err)
	}
	if body, err := store.Get(t.Context(), "ws-1.enc"); err != nil || string(body) != "sealed" {
		t.Fatal(string(body), err)
	}
	if _, err = store.Get(t.Context(), "ws-2.enc"); !errors.Is(err, ErrObjectNotFound) {
		t.Fatal("missing object", err)
	}
	if _, err = store.Get(t.Context(), "../escape"); err == nil {
		t.Fatal("invalid key accepted")
	}
}

func TestS3ObjectFailures(t *testing.T) {
	for name, config := range map[string]S3Config{
		"dotted bucket": {Bucket: "a.b.c", Region: "us-east-1", Prefix: "p"},
		"bad region":    {Bucket: "bucket", Region: "nowhere", Prefix: "p"},
		"bad prefix":    {Bucket: "bucket", Region: "us-east-1", Prefix: "../p"},
		"empty prefix":  {Bucket: "bucket", Region: "us-east-1"},
	} {
		if _, err := NewS3Object(config, testCredentials); err == nil {
			t.Fatal(name)
		}
	}
	valid := S3Config{Bucket: "bucket", Region: "us-east-1", Prefix: "p"}
	if _, err := NewS3Object(valid, nil); err == nil {
		t.Fatal("missing identity accepted")
	}
	if _, err := NewObject(ObjectConfig{Provider: "s3", Scope: "p", AllowedHosts: []string{"h"}}, nil); err == nil {
		t.Fatal("capability store without a source")
	}
	for name, credentials := range map[string]CredentialSource{
		"identity down": staticCredentials{err: errors.New("sts down")},
		"no secret":     staticCredentials{credentials: awssig.Credentials{AccessKeyID: "AKID"}},
	} {
		store, err := NewS3Object(valid, credentials)
		if err != nil {
			t.Fatal(err)
		}
		if err = store.Put(t.Context(), "ws-1.enc", []byte("x")); err == nil {
			t.Fatal(name)
		}
	}
	store, _ := NewS3Object(valid, testCredentials)
	store.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) { return nil, errors.New("network") })
	if _, err := store.Get(t.Context(), "ws-1.enc"); err == nil || strings.Contains(err.Error(), "network") {
		t.Fatal(err)
	}
}
