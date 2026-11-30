package storage

import (
	"context"
	"errors"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func privateDirectory(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	if e := os.Chmod(directory, 0700); e != nil {
		t.Fatal(e)
	}
	return directory
}

func TestLocalStoreAtomicRoundTripQuotaAndPathIsolation(t *testing.T) {
	directory := privateDirectory(t)
	store, e := NewLocal(directory)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = store.Close() }()
	if e = store.Put(t.Context(), "first.enc", []byte("encrypted")); e != nil {
		t.Fatal(e)
	}
	if data, e := store.Get(t.Context(), "first.enc"); e != nil || string(data) != "encrypted" {
		t.Fatal(string(data), e)
	}
	info, e := os.Stat(filepath.Join(directory, "first.enc"))
	if e != nil || info.Mode().Perm() != 0600 {
		t.Fatal(info, e)
	}
	for i := range MaxObjects - 1 {
		if e = store.Put(t.Context(), fmt.Sprintf("backup%d.enc", i), []byte("ciphertext")); e != nil {
			t.Fatal(e)
		}
	}
	if e = store.Put(t.Context(), "extra.enc", []byte("ciphertext")); e == nil {
		t.Fatal("retention ceiling bypassed")
	}
	if e = store.Put(t.Context(), "first.enc", []byte("replaced")); e != nil {
		t.Fatal(e)
	}
	requireUnsafeLocalAccessRejected(t, store, directory)
}

func requireUnsafeLocalAccessRejected(t *testing.T, store *Local, directory string) {
	t.Helper()
	var e error
	for _, key := range []string{"../outside.enc", "/outside.enc", "nested/outside.enc", "bad.enc/..", "", strings.Repeat("a", 121) + ".enc"} {
		if e = store.Put(t.Context(), key, []byte("x")); e == nil {
			t.Fatal("unsafe key")
		}
		if _, e = store.Get(t.Context(), key); e == nil {
			t.Fatal("unsafe read")
		}
	}
	outside := filepath.Join(t.TempDir(), "outside.enc")
	if e = os.WriteFile(outside, []byte("private"), 0600); e != nil {
		t.Fatal(e)
	}
	if e = os.Symlink(outside, filepath.Join(directory, "escape.enc")); e != nil {
		t.Fatal(e)
	}
	if _, e = store.Get(t.Context(), "escape.enc"); e == nil {
		t.Fatal("symlink escaped filesystem root")
	}
	if _, e = store.Get(t.Context(), "absent.enc"); e == nil {
		t.Fatal("missing file")
	}
	if e = store.Put(t.Context(), "first.enc", nil); e == nil {
		t.Fatal("empty write")
	}
	if e = store.Put(t.Context(), "first.enc", make([]byte, MaxObjectBytes+1)); e == nil {
		t.Fatal("size limit")
	}
}

type fakeSyncFile struct {
	stage  string
	closed bool
}

func (f *fakeSyncFile) Write(body []byte) (int, error) {
	if f.stage == "write" {
		return 0, errors.New("disk full")
	}
	if f.stage == "short" {
		return 0, nil
	}
	return len(body), nil
}
func (f *fakeSyncFile) Sync() error {
	if f.stage == "sync" {
		return errors.New("sync failed")
	}
	return nil
}
func (f *fakeSyncFile) Close() error {
	f.closed = true
	if f.stage == "close" {
		return errors.New("close failed")
	}
	return nil
}

type cancelAfterRead struct {
	context.Context
	calls int
}

func (c *cancelAfterRead) Err() error {
	c.calls++
	if c.calls > 1 {
		return context.Canceled
	}
	return nil
}

func TestLocalFailuresNeverPublishPartialData(t *testing.T) {
	if e := checkCapacity(nil, errors.New("I/O failure"), "one.enc"); e == nil {
		t.Fatal("inventory failure")
	}
	if _, e := NewLocal("/does-not-exist"); e == nil {
		t.Fatal("missing directory")
	}
	public := t.TempDir()
	if e := os.Chmod(public, 0755); e != nil {
		t.Fatal(e)
	}
	if _, e := NewLocal(public); e == nil {
		t.Fatal("public backup directory")
	}
	for _, stage := range []string{"write", "short", "sync", "close"} {
		file := &fakeSyncFile{stage: stage}
		if e := writeAndSync(file, []byte("body")); e == nil || !file.closed {
			t.Fatal(stage, e)
		}
	}
	requireLocalWriteFailuresDiscarded(t)
}

func requireLocalWriteFailuresDiscarded(t *testing.T) {
	t.Helper()
	directory := privateDirectory(t)
	store, e := NewLocal(directory)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = store.Close() }()
	store.write = func(file *os.File, _ []byte) error { _ = file.Close(); return errors.New("disk full") }
	if e = store.Put(t.Context(), "failed.enc", []byte("ciphertext")); e == nil {
		t.Fatal("disk error")
	}
	entries, e := os.ReadDir(directory)
	if e != nil || len(entries) != 0 {
		t.Fatal("partial artifact retained", e)
	}
	store.write = func(file *os.File, body []byte) error { return writeAndSync(file, body) }
	if e = os.Mkdir(filepath.Join(directory, "blocked.enc"), 0700); e != nil {
		t.Fatal(e)
	}
	if e = store.Put(t.Context(), "blocked.enc", []byte("ciphertext")); e == nil {
		t.Fatal("rename conflict")
	}
	if _, e = store.Get(t.Context(), "blocked.enc"); e == nil {
		t.Fatal("directory read")
	}
	requireLocalReadFailures(t, store, directory)
	requireReadOnlyAndClosedLocalRejected(t, store, directory)
}

func requireLocalReadFailures(t *testing.T, store *Local, directory string) {
	t.Helper()
	large, e := os.Create(filepath.Join(directory, "large.enc"))
	if e != nil {
		t.Fatal(e)
	}
	if e = large.Truncate(MaxObjectBytes + 1); e != nil {
		t.Fatal(e)
	}
	_ = large.Close()
	if _, e = store.Get(t.Context(), "large.enc"); e == nil {
		t.Fatal("oversized file")
	}
	if e = store.Put(t.Context(), "one.enc", []byte("data")); e != nil {
		t.Fatal(e)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e = store.Get(canceled, "one.enc"); e == nil {
		t.Fatal("canceled read")
	}
	if _, e = store.Get(&cancelAfterRead{Context: t.Context()}, "one.enc"); e == nil {
		t.Fatal("late cancellation")
	}
}

func requireReadOnlyAndClosedLocalRejected(t *testing.T, store *Local, directory string) {
	t.Helper()
	oldTemporary, oldDirectory := openTemporary, openDirectory
	t.Cleanup(func() { openTemporary, openDirectory = oldTemporary, oldDirectory })
	openTemporary = func(*os.Root, string) (*os.File, error) { return nil, os.ErrPermission }
	if e := store.Put(t.Context(), "readonly.enc", []byte("data")); e == nil {
		t.Fatal("read-only directory accepted write")
	}
	openTemporary = oldTemporary
	openDirectory = func(*os.Root) (*os.File, error) { return nil, os.ErrPermission }
	if e := store.Put(t.Context(), "unlisted.enc", []byte("data")); e == nil {
		t.Fatal("unreadable directory accepted write")
	}
	openDirectory = oldDirectory
	_ = store.Close()
	if e := store.Put(t.Context(), "closed.enc", []byte("data")); e == nil {
		t.Fatal("closed store")
	}
}

type capabilitySource func(context.Context, string, string, string) (Capability, error)

func (f capabilitySource) ResolveStorageCapability(ctx context.Context, scope, key, method string) (Capability, error) {
	return f(ctx, scope, key, method)
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type readFailure struct{}

func (readFailure) Read([]byte) (int, error) { return 0, errors.New("read failed") }

func newObjectFixture(t *testing.T, provider string) (*Object, *Capability) {
	t.Helper()
	capability := &Capability{Provider: provider, Scope: "tenant-backups", Bound: true, URL: "https://objects.example.com/bucket/object?signature=opaque", ExpiresAt: time.Now().Add(20 * time.Second)}
	store, e := NewObject(ObjectConfig{Provider: provider, Scope: "tenant-backups", AllowedHosts: []string{"objects.example.com"}}, capabilitySource(func(_ context.Context, scope, key, method string) (Capability, error) {
		out := *capability
		out.Scope = scope
		out.Key = key
		out.Method = method
		return out, nil
	}))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(store.Close)
	return store, capability
}

func TestS3AzureAndGoogleUseExactBoundCapabilitiesWithoutUserHeaders(t *testing.T) {
	for _, provider := range []string{"s3", "azure", "gcs"} {
		t.Run(provider, func(t *testing.T) {
			store, _ := newObjectFixture(t, provider)
			store.client.Transport = boundObjectTransport(t, provider)
			if e := store.Put(t.Context(), "catalog.enc", []byte("ciphertext")); e != nil {
				t.Fatal(e)
			}
			if data, e := store.Get(t.Context(), "catalog.enc"); e != nil || string(data) != "ciphertext" {
				t.Fatal(string(data), e)
			}
			if store.client.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
				t.Fatal("redirects")
			}
		})
	}
}

// boundObjectTransport checks that no identity reaches the object store and
// that uploads keep their body and provider contract.
func boundObjectTransport(t *testing.T, provider string) transportFunc {
	return func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "objects.example.com" || r.Header.Get("Authorization") != "" || r.Header.Get("X-Runtime-Authorization") != "" {
			t.Error("identity leaked to storage")
		}
		if r.Method == "PUT" {
			checkUpload(t, provider, r)
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ciphertext"))}, nil
	}
}

func checkUpload(t *testing.T, provider string, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	if string(body) != "ciphertext" {
		t.Error("upload changed")
	}
	if provider == "azure" && r.Header.Get("x-ms-blob-type") != "BlockBlob" {
		t.Error("Azure upload contract")
	}
}

func TestObjectStorageRejectsCapabilityConfusionAndOperationalFailures(t *testing.T) {
	for _, config := range []ObjectConfig{{}, {Provider: "unknown", Scope: "scope", AllowedHosts: []string{"objects.example.com"}}, {Provider: "s3", Scope: "scope", AllowedHosts: []string{"https://objects.example.com"}}} {
		if _, e := NewObject(config, capabilitySource(func(context.Context, string, string, string) (Capability, error) { return Capability{}, nil })); e == nil {
			t.Fatal("invalid config")
		}
	}
	store, capability := newObjectFixture(t, "s3")
	if _, e := NewObject(ObjectConfig{Provider: "s3", Scope: "scope", AllowedHosts: []string{"objects.example.com"}, Outbound: egress.Config{ProxyURL: "http://proxy.example"}}, store.source); e == nil {
		t.Fatal("invalid storage outbound profile")
	}
	requireCapabilityMismatchRejected(t, store, *capability)
	requireUnapprovedDestinationsRejected(t, store, capability)
	requireOperationalFailuresHidden(t, store)
	requireInjectionAndSaturationRejected(t, store)
}

func requireCapabilityMismatchRejected(t *testing.T, store *Object, capability Capability) {
	t.Helper()
	now := time.Now()
	good := capability
	good.Key = "catalog.enc"
	good.Method = "GET"
	for _, change := range []func(*Capability){func(c *Capability) { c.Bound = false }, func(c *Capability) { c.Provider = "gcs" }, func(c *Capability) { c.Scope = "other" }, func(c *Capability) { c.Key = "other.enc" }, func(c *Capability) { c.Method = "PUT" }, func(c *Capability) { c.ExpiresAt = now.Add(-time.Second) }, func(c *Capability) { c.ExpiresAt = now.Add(time.Minute) }} {
		bad := good
		change(&bad)
		if store.validCapability(bad, "catalog.enc", "GET") {
			t.Fatal("unbound capability")
		}
	}
}

func requireUnapprovedDestinationsRejected(t *testing.T, store *Object, capability *Capability) {
	t.Helper()
	approved := capability.URL
	for _, destination := range []string{"http://objects.example.com/x", "https://evil.example.com/x", "https://user:pass@objects.example.com/x", "https://objects.example.com:8443/x", "https://objects.example.com/x#fragment", "https://objects.example.com/" + strings.Repeat("x", 8192)} {
		capability.URL = destination
		if _, e := store.Get(t.Context(), "catalog.enc"); e == nil {
			t.Fatal("unapproved destination")
		}
	}
	capability.URL = approved
}

// faultyObjectTransport fails the request or returns a response that must be
// rejected, according to kind.
func faultyObjectTransport(kind string) transportFunc {
	return func(*http.Request) (*http.Response, error) {
		if kind == "network" {
			return nil, errors.New("sensitive connection error")
		}
		response := &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("data"))}
		switch kind {
		case "status":
			response.StatusCode = 503
		case "length":
			response.ContentLength = MaxObjectBytes + 1
		case "encoding":
			response.Header.Set("Content-Encoding", "gzip")
		case "body":
			response.Body = io.NopCloser(readFailure{})
		case "excess":
			response.Body = io.NopCloser(strings.NewReader(strings.Repeat("x", MaxObjectBytes+1)))
		}
		return response, nil
	}
}

func requireOperationalFailuresHidden(t *testing.T, store *Object) {
	t.Helper()
	for _, kind := range []string{"network", "status", "length", "encoding", "body", "excess"} {
		store.client.Transport = faultyObjectTransport(kind)
		if _, e := store.Get(t.Context(), "catalog.enc"); e == nil || strings.Contains(e.Error(), "sensitive") {
			t.Fatal(kind, e)
		}
		if kind == "status" || kind == "network" {
			if e := store.Put(t.Context(), "catalog.enc", []byte("data")); e == nil {
				t.Fatal("write failure")
			}
		}
	}
}

func requireInjectionAndSaturationRejected(t *testing.T, store *Object) {
	t.Helper()
	if e := store.Put(t.Context(), "../escape.enc", []byte("data")); e == nil {
		t.Fatal("path injection")
	}
	if _, e := store.Get(t.Context(), "../escape.enc"); e == nil {
		t.Fatal("path injection")
	}
	store.source = capabilitySource(func(context.Context, string, string, string) (Capability, error) {
		return Capability{}, errors.New("unavailable")
	})
	if _, e := store.Get(t.Context(), "catalog.enc"); e == nil {
		t.Fatal("capability failure")
	}
	store.slots <- struct{}{}
	store.slots <- struct{}{}
	if _, e := store.Get(t.Context(), "catalog.enc"); e == nil {
		t.Fatal("read saturation")
	}
	if e := store.Put(t.Context(), "catalog.enc", []byte("data")); e == nil {
		t.Fatal("write saturation")
	}
	<-store.slots
	<-store.slots
}

func TestObjectReadOfAMissingObjectIsDistinct(t *testing.T) {
	store, _ := newObjectFixture(t, "s3")
	store.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	if _, e := store.Get(t.Context(), "catalog.enc"); !errors.Is(e, ErrObjectNotFound) {
		t.Fatal("missing object not distinct", e)
	}
}
