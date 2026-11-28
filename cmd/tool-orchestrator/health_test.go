package main

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestConfigurationFileEnvelope(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if _, e := boundedConfigFile(path); e == nil {
		t.Fatal("missing file accepted")
	}
	if _, e := boundedConfigFile(dir); e == nil {
		t.Fatal("directory accepted")
	}
	if e := os.WriteFile(path, []byte(`{}`), 0600); e != nil {
		t.Fatal(e)
	}
	if b, e := boundedConfigFile(path); e != nil || string(b) != `{}` {
		t.Fatal(string(b), e)
	}
	if e := os.Truncate(path, orchestrator.MaxConfigBytes+1); e != nil {
		t.Fatal(e)
	}
	if _, e := boundedConfigFile(path); e == nil {
		t.Fatal("oversized configuration accepted")
	}
}

func TestImageHealthcheck(t *testing.T) {
	old := healthClient
	t.Cleanup(func() { healthClient = old })
	if healthcheck(nil) == nil { //nolint:staticcheck // SA1012: deliberately exercises nil-context rejection
		t.Fatal("nil context accepted")
	}
	if e := old.CheckRedirect(httptest.NewRequest("GET", "http://example.test", nil), nil); e != http.ErrUseLastResponse {
		t.Fatal(e)
	}
	healthClient = &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) { return nil, errors.New("unreachable") })}
	if run(t.Context(), []string{"--healthcheck"}) == nil {
		t.Fatal("unreachable service is healthy")
	}
	for _, status := range []int{503, 200} {
		healthClient.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.String() != "http://127.0.0.1:8080/readyz" {
				t.Fatal("healthcheck target changed")
			}
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(""))}, nil
		})
		if e := healthcheck(t.Context()); (e == nil) != (status == 200) {
			t.Fatal(status, e)
		}
	}
}

func TestMetricsCredentialRotation(t *testing.T) {
	old := readMetricsFile
	t.Cleanup(func() { readMetricsFile = old })
	c := configFixture(t)
	c.MetricsTokenFile = "/metrics/token"
	h, e := build(c)
	if e != nil {
		t.Fatal(e)
	}
	s := h.(*orchestrator.Server)
	tokenPath := filepath.Join(t.TempDir(), "metrics-token")
	if e := os.WriteFile(tokenPath, []byte(strings.Repeat("m", 24)), 0600); e != nil {
		t.Fatal(e)
	}
	if value, e := readMetricsFile(tokenPath); e != nil || len(value) != 24 {
		t.Fatal("bounded token loader failed", e)
	}

	readMetricsFile = func(string) ([]byte, error) { return nil, errors.New("missing") }
	if s.MetricsToken() != "" {
		t.Fatal("missing token accepted")
	}
	readMetricsFile = func(string) ([]byte, error) { return []byte(strings.Repeat("x", 257)), nil }
	if s.MetricsToken() != "" {
		t.Fatal("oversized token accepted")
	}
	readMetricsFile = func(string) ([]byte, error) { return []byte("  rotated-token  "), nil }
	if s.MetricsToken() != "rotated-token" {
		t.Fatal("rotation was not observed")
	}
}
