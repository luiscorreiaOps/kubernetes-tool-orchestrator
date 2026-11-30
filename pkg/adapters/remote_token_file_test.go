package adapters

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func TestRemoteMountedCredentialRotatesWithoutEnvironmentFallback(t *testing.T) {
	expected := "first-service-credential"
	var current atomic.Value
	current.Store(expected)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+current.Load().(string) || r.Header.Get("X-Runtime-Authorization") != "Bearer independent-runtime-proof" {
			t.Error("service and runtime credential separation failed")
			w.WriteHeader(403)
			return
		}
		_ = json.NewEncoder(w).Encode(testSubject)
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "service.token")
	if err := os.WriteFile(path, []byte(expected+"\n"), 0440); err != nil {
		t.Fatal(err)
	}
	remote, err := NewRemoteWithCredentialFile(server.URL, path, egress.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("SHOULD_NOT_BE_USED", "unrelated-fallback-credential")
	remote.TokenEnv = "SHOULD_NOT_BE_USED"
	call := func() error {
		req := httptest.NewRequest("POST", "/", nil)
		req.Header.Set("Authorization", "Bearer independent-runtime-proof")
		_, err := remote.Authenticate(t.Context(), req)
		return err
	}
	if err = call(); err != nil {
		t.Fatal(err)
	}
	expected = "rotated-service-credential"
	current.Store(expected)
	replacement := path + ".replacement"
	if err = os.WriteFile(replacement, []byte(expected), 0440); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}
	if err = call(); err != nil {
		t.Fatal("atomic credential rotation failed", err)
	}
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err = call(); err == nil || requests.Load() != 2 {
		t.Fatal("missing file used a fallback or reached the backend", err, requests.Load())
	}
}

func TestRemoteRejectsUnsafeMountedCredentials(t *testing.T) {
	for _, file := range []string{"", strings.Repeat("x", 4097), "invalid\x00path"} {
		if _, err := NewRemoteWithCredentialFile("http://example.test", file, egress.Config{}); err == nil {
			t.Fatal("invalid file configuration accepted")
		}
	}
	if _, err := NewRemoteWithCredentialFile("%", "/token", egress.Config{}); err == nil {
		t.Fatal("invalid endpoint accepted")
	}
	for _, test := range []struct {
		name, content string
		mode          os.FileMode
	}{
		{"empty", "", 0600},
		{"oversized", strings.Repeat("x", orchestrator.MaxServiceCredentialBytes+1), 0600},
		{"header-injection", "value\r\nInjected: evil", 0600},
		{"nul", "value\x00other", 0600},
		{"public", "value", 0644},
		{"group-writable", "value", 0660},
	} {
		t.Run(test.name, func(t *testing.T) { assertUnsafeCredentialFileRejected(t, test.content, test.mode) })
	}
	assertSpecialCredentialFilesRejected(t)
}

func assertUnsafeCredentialFileRejected(t *testing.T, content string, mode os.FileMode) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	remote, err := NewRemoteWithCredentialFile("http://example.test", path, egress.Config{})
	if err != nil {
		t.Fatal(err)
	}
	remote.Client.Transport = roundTripper(func(*http.Request) (*http.Response, error) {
		t.Fatal("unsafe credential reached a destination")
		return nil, nil
	})
	if err = remote.call(t.Context(), "/identity", struct{}{}, &struct{}{}, ""); err == nil {
		t.Fatal("unsafe credential accepted")
	}
}

// assertSpecialCredentialFilesRejected checks that only regular files are read
// as mounted credentials.
func assertSpecialCredentialFilesRejected(t *testing.T) {
	t.Helper()
	remote, err := NewRemoteWithCredentialFile("http://example.test", t.TempDir(), egress.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = remote.serviceCredential(); err == nil {
		t.Fatal("directory accepted as credential")
	}
	pipe := filepath.Join(t.TempDir(), "pipe")
	if err = syscall.Mkfifo(pipe, 0600); err != nil {
		t.Fatal(err)
	}
	remote.TokenFile = pipe
	if _, err = remote.serviceCredential(); err == nil {
		t.Fatal("named pipe accepted as a credential file")
	}
}
