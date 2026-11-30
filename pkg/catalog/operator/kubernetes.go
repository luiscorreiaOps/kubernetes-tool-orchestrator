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
	"strconv"
	"strings"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const (
	ResourceGroup   = "tool-orchestrator.dev"
	ResourceVersion = "v1alpha1"
	pageSize        = 32
	maxPages        = (orchestrator.MaxToolsPerTenant+pageSize-1)/pageSize + 1
	// maxItemWireBytes is the raw list allowance for one resource. A
	// ToolDefinition at every CRD maximum, with worst-case JSON escaping, the
	// kubectl.kubernetes.io/last-applied-configuration annotation (a second,
	// escaped copy of the spec) and managedFields stays below it.
	maxItemWireBytes = 256 << 10
	// maxPageBytes bounds one list response (one page in memory at a time).
	maxPageBytes = pageSize*maxItemWireBytes + 64<<10
	// maxToolSpecBytes is the decoded size of a ToolDefinition spec at the
	// limits the catalog accepts (bytes, not characters); a larger spec is
	// quarantined. maxMetadataBytes covers the metadata that is kept.
	maxToolSpecBytes      = 4*orchestrator.MaxIdentifierBytes + orchestrator.MaxDescriptionBytes + orchestrator.MaxVersionBytes + orchestrator.MaxSchemaBytes + maxCredentialRefBytes + maxResourceNameBytes + len("write")
	maxMetadataBytes      = 2*maxResourceNameBytes + orchestrator.MaxIdentifierBytes
	maxCredentialRefBytes = 256
	maxResourceNameBytes  = 63
)

// maxCatalogBytes budgets the decoded resources a snapshot keeps: every
// ToolDefinition the quota allows at its maximum size, plus a policy allowance.
// Raw list bytes (metadata the catalog discards) do not count against it.
var maxCatalogBytes = orchestrator.MaxToolsPerTenant*(maxToolSpecBytes+maxMetadataBytes) + orchestrator.MaxConfigBytes

type KubernetesSource struct {
	Namespace string
	API       string
	Client    *http.Client
	Token     func() (string, error)
}

// serviceAccountDirectory is where the catalog reads the API server CA and a
// (projected, rotating) ServiceAccount token. The chart (catalog.enabled) and
// deploy/api-catalog mount exactly these files for the API container.
const (
	serviceAccountDirectory = "/var/run/secrets/kubernetes.io/serviceaccount"
	serviceAccountCA        = serviceAccountDirectory + "/ca.crt"
	serviceAccountToken     = serviceAccountDirectory + "/token"
)

var readServiceAccountFile = os.ReadFile

func NewInClusterSource(namespace string) (*KubernetesSource, error) {
	if !namespaceName.MatchString(namespace) {
		return nil, fmt.Errorf("invalid catalog namespace")
	}
	ca, e := readServiceAccountFile(serviceAccountCA)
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
	return &KubernetesSource{Namespace: namespace, API: "https://" + net.JoinHostPort(host, port), Client: &http.Client{Timeout: maxFetchTimeoutSeconds * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, Token: func() (string, error) {
		b, e := readServiceAccountFile(serviceAccountToken)
		return strings.TrimSpace(string(b)), e
	}}, nil
}

// listedResource keeps only the fields the catalog reads. Other metadata
// (managedFields, annotations, labels) is discarded while decoding.
type listedResource struct {
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Metadata   Metadata        `json:"metadata"`
	Spec       json.RawMessage `json:"spec"`
}

type resourcePage struct {
	Metadata struct {
		Continue string `json:"continue"`
	} `json:"metadata"`
	Items []listedResource `json:"items"`
}

// Fetch lists both resource kinds. Transport, authorization and response
// envelope failures fail the snapshot; an individual resource whose spec is
// invalid or larger than the catalog accepts is quarantined (Snapshot.Rejected).
func (s *KubernetesSource) Fetch(ctx context.Context) (Snapshot, error) {
	out := Snapshot{}
	budget := maxCatalogBytes
	keep := func(size int) error {
		if budget -= size; budget < 0 {
			return fmt.Errorf("catalog response envelope exceeded")
		}
		return nil
	}
	e := s.list(ctx, "tooldefinitions", orchestrator.MaxToolsPerTenant, func(item listedResource) error {
		var tool ToolResource
		valid, e := decodeResource(item, "ToolDefinition", &tool.Metadata, &tool.Spec)
		if e != nil {
			return e
		}
		size := metadataBytes(tool.Metadata) + toolSpecBytes(tool.Spec)
		if !valid || size > maxToolSpecBytes+maxMetadataBytes {
			out.Rejected++
			return nil
		}
		out.Tools = append(out.Tools, tool)
		return keep(size)
	})
	if e != nil {
		return Snapshot{}, e
	}
	e = s.list(ctx, "toolexecutionpolicies", MaxPolicies, func(item listedResource) error {
		var policy PolicyResource
		valid, e := decodeResource(item, "ToolExecutionPolicy", &policy.Metadata, &policy.Spec)
		if e != nil {
			return e
		}
		if !valid {
			out.Rejected++
			return nil
		}
		out.Policies = append(out.Policies, policy)
		return keep(metadataBytes(policy.Metadata) + policySpecBytes(policy.Spec))
	})
	if e != nil {
		return Snapshot{}, e
	}
	return out, nil
}

func metadataBytes(m Metadata) int { return len(m.Name) + len(m.Namespace) + len(m.UID) }

func toolSpecBytes(s ToolSpec) int {
	return len(s.ToolID) + len(s.Name) + len(s.Description) + len(s.Version) + len(s.InputSchemaJSON) + len(s.TargetRef) + len(s.RemoteName) + len(s.CredentialRef) + len(s.Effect) + len(s.PolicyRef)
}

func policySpecBytes(s PolicySpec) int {
	size := 0
	for _, grant := range s.Grants {
		size += len(grant.ToolID) + len(grant.TargetRef) + len(grant.RemoteName) + len(grant.CredentialRef) + len("write")*len(grant.AllowedEffects)
	}
	return size
}

// decodeResource returns an error when the list returned an object that is not
// the requested kind (an API response problem: the snapshot fails), and false
// when the resource itself has an invalid spec (it is quarantined).
func decodeResource(item listedResource, kind string, metadata *Metadata, spec any) (bool, error) {
	if item.APIVersion != ResourceGroup+"/"+ResourceVersion || item.Kind != kind {
		return false, fmt.Errorf("invalid catalog resource envelope")
	}
	*metadata = item.Metadata
	decoder := json.NewDecoder(bytes.NewReader(item.Spec))
	decoder.DisallowUnknownFields()
	return decoder.Decode(spec) == nil && decoder.Decode(new(any)) == io.EOF, nil
}

func (s *KubernetesSource) list(ctx context.Context, resource string, limit int, visit func(listedResource) error) error {
	count := 0
	next := ""
	seen := map[string]bool{}
	for range maxPages {
		page, e := s.page(ctx, resource, next)
		if e != nil {
			return e
		}
		if count += len(page.Items); count > limit || len(page.Items) > pageSize {
			return fmt.Errorf("catalog response envelope exceeded")
		}
		for _, item := range page.Items {
			if e = visit(item); e != nil {
				return e
			}
		}
		next = page.Metadata.Continue
		if next == "" {
			return nil
		}
		if len(next) > 1024 || seen[next] {
			return fmt.Errorf("invalid catalog continuation")
		}
		seen[next] = true
	}
	return fmt.Errorf("catalog page budget exhausted")
}

func (s *KubernetesSource) page(ctx context.Context, resource, next string) (resourcePage, error) {
	var out resourcePage
	token, e := s.Token()
	if e != nil || token == "" {
		return out, fmt.Errorf("catalog Kubernetes identity unavailable")
	}
	query := url.Values{"limit": {strconv.Itoa(pageSize)}}
	if next != "" {
		query.Set("continue", next)
	}
	req, e := http.NewRequestWithContext(ctx, "GET", s.API+"/apis/"+ResourceGroup+"/"+ResourceVersion+"/namespaces/"+s.Namespace+"/"+resource+"?"+query.Encode(), nil)
	if e != nil {
		return out, fmt.Errorf("invalid catalog Kubernetes endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	response, e := s.Client.Do(req)
	if e != nil {
		return out, fmt.Errorf("catalog Kubernetes request failed")
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return out, fmt.Errorf("catalog Kubernetes request denied")
	}
	b, e := io.ReadAll(io.LimitReader(response.Body, maxPageBytes+1))
	if e != nil || len(b) > maxPageBytes || json.Unmarshal(b, &out) != nil {
		return out, fmt.Errorf("invalid catalog Kubernetes response")
	}
	return out, nil
}
