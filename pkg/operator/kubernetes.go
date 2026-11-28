package operator

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const (
	ResourceGroup   = "tool-orchestrator.dev"
	ResourceVersion = "v1alpha1"
	maxPageBytes    = 1 << 20
	pageSize        = 32
	maxPages        = (orchestrator.MaxToolsPerTenant+pageSize-1)/pageSize + 1
)

type KubernetesSource struct {
	Namespace string
	API       string
	Client    *http.Client
	Token     func() (string, error)
}

var readServiceAccountFile = os.ReadFile

func NewInClusterSource(namespace string) (*KubernetesSource, error) {
	if !namespaceName.MatchString(namespace) {
		return nil, fmt.Errorf("invalid catalog namespace")
	}
	ca, e := readServiceAccountFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
	if e != nil {
		return nil, fmt.Errorf("catalog Kubernetes CA unavailable")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("invalid catalog Kubernetes CA")
	}
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, fmt.Errorf("Kubernetes service address unavailable")
	}
	transport := &http.Transport{Proxy: nil, TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, DialContext: (&net.Dialer{Timeout: time.Second}).DialContext, TLSHandshakeTimeout: time.Second, ResponseHeaderTimeout: 2 * time.Second, MaxResponseHeaderBytes: orchestrator.MaxHeaderBytes, MaxConnsPerHost: 2, MaxIdleConns: 2, MaxIdleConnsPerHost: 2, IdleConnTimeout: 30 * time.Second}
	return &KubernetesSource{Namespace: namespace, API: "https://" + net.JoinHostPort(host, port), Client: &http.Client{Timeout: 2 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, Token: func() (string, error) {
		b, e := readServiceAccountFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
		return strings.TrimSpace(string(b)), e
	}}, nil
}

type resourcePage struct {
	Metadata struct {
		Continue string `json:"continue"`
	} `json:"metadata"`
	Items []json.RawMessage `json:"items"`
}

func (s *KubernetesSource) Fetch(ctx context.Context) (Snapshot, error) {
	bytes := 0
	tools, e := s.list(ctx, "tooldefinitions", orchestrator.MaxToolsPerTenant, &bytes)
	if e != nil {
		return Snapshot{}, e
	}
	policies, e := s.list(ctx, "toolexecutionpolicies", MaxPolicies, &bytes)
	if e != nil {
		return Snapshot{}, e
	}
	out := Snapshot{}
	for _, raw := range tools {
		var tool ToolResource
		if e = decodeResource(raw, "ToolDefinition", &tool.Metadata, &tool.Spec); e != nil {
			return Snapshot{}, e
		}
		out.Tools = append(out.Tools, tool)
	}
	for _, raw := range policies {
		var policy PolicyResource
		if e = decodeResource(raw, "ToolExecutionPolicy", &policy.Metadata, &policy.Spec); e != nil {
			return Snapshot{}, e
		}
		out.Policies = append(out.Policies, policy)
	}
	return out, nil
}

func decodeResource(raw json.RawMessage, kind string, metadata *Metadata, spec any) error {
	var envelope struct {
		APIVersion string          `json:"apiVersion"`
		Kind       string          `json:"kind"`
		Metadata   Metadata        `json:"metadata"`
		Spec       json.RawMessage `json:"spec"`
	}
	if json.Unmarshal(raw, &envelope) != nil || envelope.APIVersion != ResourceGroup+"/"+ResourceVersion || envelope.Kind != kind {
		return fmt.Errorf("invalid catalog resource envelope")
	}
	decoder := json.NewDecoder(bytes.NewReader(envelope.Spec))
	decoder.DisallowUnknownFields()
	if decoder.Decode(spec) != nil || decoder.Decode(new(any)) != io.EOF {
		return fmt.Errorf("invalid catalog resource spec")
	}
	*metadata = envelope.Metadata
	return nil
}

func (s *KubernetesSource) list(ctx context.Context, resource string, limit int, bytes *int) ([]json.RawMessage, error) {
	items := []json.RawMessage{}
	next := ""
	seen := map[string]bool{}
	for range maxPages {
		page, count, e := s.page(ctx, resource, next)
		if e != nil {
			return nil, e
		}
		*bytes += count
		if *bytes > orchestrator.MaxConfigBytes || len(items)+len(page.Items) > limit || len(page.Items) > pageSize {
			return nil, fmt.Errorf("catalog response envelope exceeded")
		}
		items = append(items, page.Items...)
		next = page.Metadata.Continue
		if next == "" {
			return items, nil
		}
		if len(next) > 1024 || seen[next] {
			return nil, fmt.Errorf("invalid catalog continuation")
		}
		seen[next] = true
	}
	return nil, fmt.Errorf("catalog page budget exhausted")
}

func (s *KubernetesSource) page(ctx context.Context, resource, next string) (resourcePage, int, error) {
	var out resourcePage
	token, e := s.Token()
	if e != nil || token == "" {
		return out, 0, fmt.Errorf("catalog Kubernetes identity unavailable")
	}
	query := url.Values{"limit": {"32"}}
	if next != "" {
		query.Set("continue", next)
	}
	req, e := http.NewRequestWithContext(ctx, "GET", s.API+"/apis/"+ResourceGroup+"/"+ResourceVersion+"/namespaces/"+s.Namespace+"/"+resource+"?"+query.Encode(), nil)
	if e != nil {
		return out, 0, fmt.Errorf("invalid catalog Kubernetes endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	response, e := s.Client.Do(req)
	if e != nil {
		return out, 0, fmt.Errorf("catalog Kubernetes request failed")
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return out, 0, fmt.Errorf("catalog Kubernetes request denied")
	}
	b, e := io.ReadAll(io.LimitReader(response.Body, maxPageBytes+1))
	if e != nil || len(b) > maxPageBytes || json.Unmarshal(b, &out) != nil {
		return out, 0, fmt.Errorf("invalid catalog Kubernetes response")
	}
	return out, len(b), nil
}
