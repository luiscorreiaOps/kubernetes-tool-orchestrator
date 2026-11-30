package operator

import (
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func wireResource(kind string, metadata Metadata, spec any) any {
	return map[string]any{"apiVersion": ResourceGroup + "/" + ResourceVersion, "kind": kind, "metadata": metadata, "spec": spec}
}

func sourceServer(t *testing.T, handler http.HandlerFunc) *KubernetesSource {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &KubernetesSource{Namespace: "catalog", API: server.URL, Client: server.Client(), Token: func() (string, error) { return "test-kubernetes-token", nil }}
}

func TestKubernetesCatalogTransportAndStrictResourceDecoding(t *testing.T) {
	fixture := catalogFixture()
	source := sourceServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-kubernetes-token" || r.Method != "GET" || r.URL.Query().Get("limit") != "32" {
			t.Error("unverified Kubernetes catalog request")
		}
		var item any
		if strings.Contains(r.URL.Path, "/tooldefinitions") {
			item = wireResource("ToolDefinition", fixture.Tools[0].Metadata, fixture.Tools[0].Spec)
		} else {
			item = wireResource("ToolExecutionPolicy", fixture.Policies[0].Metadata, fixture.Policies[0].Spec)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{item}, "metadata": map[string]string{}})
	})
	out, e := source.Fetch(t.Context())
	if e != nil || len(out.Tools) != 1 || len(out.Policies) != 1 || out.Tools[0].Spec.ToolID != "echo" {
		t.Fatal(out, e)
	}
	var metadata Metadata
	for _, item := range []listedResource{{APIVersion: "other/v1", Kind: "ToolDefinition"}, {APIVersion: ResourceGroup + "/" + ResourceVersion, Kind: "ToolExecutionPolicy"}} {
		if _, e = decodeResource(item, "ToolDefinition", &metadata, &ToolSpec{}); e == nil {
			t.Fatal("untrusted catalog envelope accepted", item)
		}
	}
	for _, spec := range []string{``, `{`, `{"unexpected_owner":"victim"}`, `{"toolId":"a"} {}`} {
		valid, e := decodeResource(listedResource{APIVersion: ResourceGroup + "/" + ResourceVersion, Kind: "ToolDefinition", Spec: json.RawMessage(spec)}, "ToolDefinition", &metadata, &ToolSpec{})
		if e != nil || valid {
			t.Fatal("invalid catalog spec was not quarantined", spec, e)
		}
	}
}

func TestCatalogPaginationIsBoundedAndRejectsLoops(t *testing.T) {
	for _, mode := range []string{"two-pages", "loop", "long-token", "pages", "items", "bytes"} {
		t.Run(mode, func(t *testing.T) {
			requests := 0
			source := sourceServer(t, func(w http.ResponseWriter, r *http.Request) {
				requests++
				page := paginationResponse(mode, requests)
				if mode == "two-pages" && requests == 2 && r.URL.Query().Get("continue") != "page-1" {
					t.Error("continuation not preserved")
				}
				_, _ = io.WriteString(w, page)
			})
			e := source.list(t.Context(), "tooldefinitions", 1024, func(listedResource) error { return nil })
			if (e == nil) != (mode == "two-pages") || requests > maxPages {
				t.Fatal("pagination ceiling failed", requests, e)
			}
		})
	}
}

func paginationResponse(mode string, n int) string {
	next := fmt.Sprintf("page-%d", n)
	items := []any{}
	switch mode {
	case "two-pages":
		if n == 2 {
			next = ""
		}
	case "loop":
		next = "same"
	case "long-token":
		next = strings.Repeat("x", 1025)
	case "items":
		items = make([]any, pageSize+1)
	}
	b, _ := json.Marshal(map[string]any{"metadata": map[string]string{"continue": next}, "items": items})
	if mode == "bytes" {
		return string(b) + strings.Repeat(" ", maxPageBytes+1-len(b))
	}
	return string(b)
}

func TestCatalogRejectsInvalidResourceResponses(t *testing.T) {
	for _, mode := range []string{"tools-denied", "policies-denied", "bad-tool", "bad-policy"} {
		t.Run(mode, func(t *testing.T) {
			source := sourceServer(t, invalidResourceHandler(mode))
			if _, e := source.Fetch(t.Context()); e == nil {
				t.Fatal("invalid resource response accepted")
			}
		})
	}
}

// invalidResourceHandler denies or corrupts the tool or policy list per mode.
func invalidResourceHandler(mode string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tool := strings.Contains(r.URL.Path, "/tooldefinitions")
		if mode == "tools-denied" || (mode == "policies-denied" && !tool) {
			w.WriteHeader(403)
			return
		}
		if (mode == "bad-tool" && tool) || (mode == "bad-policy" && !tool) {
			_, _ = io.WriteString(w, `{"items":[{}]}`)
			return
		}
		_, _ = io.WriteString(w, `{"items":[]}`)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type failedReader struct{}

func (failedReader) Read([]byte) (int, error) { return 0, errors.New("private read failure") }
func (failedReader) Close() error             { return nil }

func TestCatalogRequestFailureBoundaries(t *testing.T) {
	source := sourceServer(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"items":[]}`) })
	source.Token = func() (string, error) { return "", errors.New("private token path") }
	if _, e := source.page(t.Context(), "tooldefinitions", ""); e == nil || strings.Contains(e.Error(), "private") {
		t.Fatal(e)
	}
	source.Token = func() (string, error) { return "test-token", nil }
	source.API = "%"
	if _, e := source.page(t.Context(), "tooldefinitions", ""); e == nil {
		t.Fatal("invalid endpoint accepted")
	}
	source.API = "http://kubernetes.test"
	source.Client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, errors.New("private network error") })}
	if _, e := source.page(t.Context(), "tooldefinitions", ""); e == nil {
		t.Fatal("network failure ignored")
	}
	for _, body := range []io.ReadCloser{failedReader{}, io.NopCloser(strings.NewReader(`{`)), io.NopCloser(strings.NewReader(strings.Repeat(" ", maxPageBytes+1)))} {
		source.Client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) { return &http.Response{StatusCode: 200, Body: body}, nil })
		if _, e := source.page(t.Context(), "tooldefinitions", ""); e == nil {
			t.Fatal("invalid response accepted")
		}
	}
}

func TestInClusterSourceUsesVerifiedTLSAndRotatingFileIdentity(t *testing.T) {
	old := readServiceAccountFile
	t.Cleanup(func() { readServiceAccountFile = old })
	if _, e := NewInClusterSource("../other"); e == nil {
		t.Fatal("invalid namespace accepted")
	}
	readServiceAccountFile = func(string) ([]byte, error) { return nil, errors.New("missing") }
	if _, e := NewInClusterSource("catalog"); e == nil {
		t.Fatal("missing CA accepted")
	}
	readServiceAccountFile = func(string) ([]byte, error) { return []byte("not-a-ca"), nil }
	if _, e := NewInClusterSource("catalog"); e == nil {
		t.Fatal("invalid CA accepted")
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"items":[]}`) }))
	defer server.Close()
	certificate := server.Certificate()
	if _, e := x509.ParseCertificate(certificate.Raw); e != nil {
		t.Fatal(e)
	}
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw})
	readServiceAccountFile = func(path string) ([]byte, error) {
		if strings.HasSuffix(path, "ca.crt") {
			return ca, nil
		}
		return []byte("rotated-token\n"), nil
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	if _, e := NewInClusterSource("catalog"); e == nil {
		t.Fatal("missing Kubernetes address accepted")
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	source, e := NewInClusterSource("catalog")
	if e != nil {
		t.Fatal(e)
	}
	source.API = server.URL
	if _, e = source.Fetch(t.Context()); e != nil {
		t.Fatal("verified Kubernetes TLS failed", e)
	}
	if e = source.Client.CheckRedirect(nil, nil); e != http.ErrUseLastResponse {
		t.Fatal("redirect policy", e)
	}
	if token, e := source.Token(); e != nil || token != "rotated-token" {
		t.Fatal("rotating identity", token, e)
	}
}

// The chart and the Kustomize overlay must mount the token and CA where the
// in-cluster source reads them, only for the API container.
func TestCatalogIdentityMountsMatchSourcePaths(t *testing.T) {
	for _, path := range []string{"../../../charts/kubernetes-tool-orchestrator/templates/deployment.yaml", "../../../deploy/api-catalog/workload.yaml"} {
		b, e := os.ReadFile(path)
		if e != nil {
			t.Fatal(e)
		}
		text := string(b)
		for _, want := range []string{"mountPath: " + serviceAccountDirectory + ", readOnly: true", "path: " + strings.TrimPrefix(serviceAccountToken, serviceAccountDirectory+"/"), "path: " + strings.TrimPrefix(serviceAccountCA, serviceAccountDirectory+"/"), "name: kube-root-ca.crt", "expirationSeconds: "} {
			if !strings.Contains(text, want) {
				t.Fatal(path, "does not mount", want)
			}
		}
		if strings.Contains(text, "automountServiceAccountToken: true") {
			t.Fatal(path, "automounts a token into every container")
		}
	}
}
