package adapters

import (
	"context"
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/storage"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStorageAdministrationRequiresOriginalRuntimeProof(t *testing.T) {
	t.Setenv("STORAGE_SERVICE_TOKEN", "private-storage-service-token")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/storage-capability" || r.Header.Get("X-Runtime-Authorization") != "Bearer storage-admin-proof-fixture" {
			t.Error("missing bound administrative context")
		}
		var in struct {
			Scope          string
			Key            string
			Method         string
			MaximumBytes   int `json:"maximum_bytes"`
			MaximumObjects int `json:"maximum_objects"`
		}
		if json.NewDecoder(r.Body).Decode(&in) != nil || in.MaximumBytes != storage.MaxObjectBytes || in.MaximumObjects != storage.MaxObjects {
			t.Error("missing storage ceilings")
		}
		_ = json.NewEncoder(w).Encode(storage.Capability{Provider: "s3", Scope: in.Scope, Key: in.Key, Method: in.Method, Bound: true})
	}))
	defer server.Close()
	remote, e := NewRemote(server.URL, "STORAGE_SERVICE_TOKEN")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = remote.ResolveStorageCapability(t.Context(), "tenant", "backup.enc", "PUT"); e == nil {
		t.Fatal("unverified administration")
	}
	ctx, e := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), "Bearer storage-admin-proof-fixture")
	if e != nil {
		t.Fatal(e)
	}
	if capability, e := remote.ResolveStorageCapability(ctx, "tenant", "backup.enc", "PUT"); e != nil || !capability.Bound {
		t.Fatal(capability, e)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, e = remote.ResolveStorageCapability(canceled, "tenant", "backup.enc", "PUT"); e == nil {
		t.Fatal("backend failure")
	}
}
