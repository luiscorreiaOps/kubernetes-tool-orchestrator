package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// S3Config writes objects straight to one S3 bucket with the pod's workload
// identity (IRSA or EKS Pod Identity), signing each request with SigV4. It
// needs no capability service: the IAM role of the service account is the
// whole grant and should allow only s3:GetObject and s3:PutObject on
// Prefix/*, plus s3:ListBucket on that prefix so a missing object reads as
// 404 instead of 403. Retention is the bucket's lifecycle policy.
type S3Config struct {
	Bucket   string
	Region   string
	Prefix   string
	Outbound egress.Config
}

// CredentialSource returns current temporary AWS credentials.
type CredentialSource interface {
	Retrieve(context.Context) (awssig.Credentials, error)
}

type s3Direct struct {
	credentials CredentialSource
	region      string
	base        string
}

// Virtual-hosted bucket names without dots, so the TLS certificate of the
// regional endpoint always matches.
var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

// s3Prefix is one to four lowercase path segments; it is used unescaped.
var s3Prefix = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}(/[a-z0-9][a-z0-9-]{0,62}){0,3}$`)

// s3Endpoint returns the bucket's regional HTTPS host.
func s3Endpoint(bucket, region string) string { return bucket + ".s3." + region + ".amazonaws.com" }

// NewS3Object returns an Object that signs requests to the bucket itself.
func NewS3Object(config S3Config, credentials CredentialSource) (*Object, error) {
	if credentials == nil || !bucketName.MatchString(config.Bucket) || !s3Prefix.MatchString(config.Prefix) || !awssig.ValidScope("s3", config.Region) {
		return nil, fmt.Errorf("invalid S3 bucket, region or workload identity")
	}
	host := s3Endpoint(config.Bucket, config.Region)
	direct := &s3Direct{credentials: credentials, region: config.Region, base: "https://" + host + "/" + config.Prefix + "/"}
	return newObject(ObjectConfig{Provider: "s3", Scope: config.Prefix, AllowedHosts: []string{host}, Outbound: config.Outbound}, nil, direct)
}

func (s *Object) directRequest(ctx context.Context, key, method string, body []byte) (*http.Response, error) {
	credentials, e := s.direct.credentials.Retrieve(ctx)
	if e != nil {
		return nil, fmt.Errorf("object storage identity unavailable")
	}
	request, _ := http.NewRequestWithContext(ctx, method, s.direct.base+key, nil)
	if body != nil {
		request.Body = io.NopCloser(bytes.NewReader(body))
		request.ContentLength = int64(len(body))
		request.Header.Set("Content-Type", "application/octet-stream")
	}
	payload := sha256.Sum256(body)
	request.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(payload[:]))
	request.Header.Set("Accept-Encoding", "identity")
	if e = awssig.Sign(request, body, credentials, s.direct.region, "s3", time.Now()); e != nil {
		return nil, fmt.Errorf("object request not signed")
	}
	response, e := s.client.Do(request)
	if e != nil {
		return nil, fmt.Errorf("object storage unavailable")
	}
	return response, nil
}
