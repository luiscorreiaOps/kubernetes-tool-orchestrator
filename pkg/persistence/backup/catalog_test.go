package backup

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/storage"
	"strings"
	"testing"
)

type memoryStore struct {
	data map[string][]byte
	fail bool
}

func (m *memoryStore) Put(_ context.Context, key string, body []byte) error {
	if m.fail {
		return errors.New("private backend failure")
	}
	m.data[key] = append([]byte(nil), body...)
	return nil
}
func (m *memoryStore) Get(_ context.Context, key string) ([]byte, error) {
	if m.fail {
		return nil, errors.New("private backend failure")
	}
	return append([]byte(nil), m.data[key]...), nil
}
func snapshot() adapters.Snapshot {
	d := orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo", Name: "echo", Description: "Echo", Version: "1"}, Schema: []byte(`{"type":"object"}`), Target: "worker", RemoteName: "echo", Effect: "read"}
	return adapters.Snapshot{Tools: []adapters.RegisteredTool{{TenantID: "tenant", Definition: d, Groups: []string{"utilities"}}}, Agents: []adapters.Agent{{TenantID: "tenant", ID: "agent", Actors: []string{"private-actor"}, Revision: "1", Bindings: []orchestrator.Binding{{ToolID: "echo", RemoteName: "echo"}}}}}
}
func manager(t *testing.T) (*Catalog, *memoryStore) {
	t.Helper()
	store := &memoryStore{data: map[string][]byte{}}
	catalog, e := New(store, []byte(strings.Repeat("k", 32)), "tenant")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(catalog.Close)
	return catalog, store
}

func TestEncryptedCatalogRoundTripAndScopeBinding(t *testing.T) {
	catalog, store := manager(t)
	original := snapshot()
	if e := catalog.Write(t.Context(), "catalog.enc", original); e != nil {
		t.Fatal(e)
	}
	if strings.Contains(string(store.data["catalog.enc"]), "private-actor") || strings.Contains(string(store.data["catalog.enc"]), "utilities") {
		t.Fatal("plaintext metadata stored")
	}
	restored, e := catalog.Read(t.Context(), "catalog.enc")
	if e != nil || len(restored.Tools) != 1 || restored.Tools[0].Groups[0] != "utilities" {
		t.Fatal(restored, e)
	}
	store.data["copied.enc"] = append([]byte(nil), store.data["catalog.enc"]...)
	if _, e = catalog.Read(t.Context(), "copied.enc"); e == nil {
		t.Fatal("backup copied to another object name")
	}
	other, e := New(store, []byte(strings.Repeat("k", 32)), "other-tenant")
	if e != nil {
		t.Fatal(e)
	}
	defer other.Close()
	if _, e = other.Read(t.Context(), "catalog.enc"); e == nil {
		t.Fatal("cross-tenant restore")
	}
	store.data["catalog.enc"][len(store.data["catalog.enc"])-1] ^= 1
	if _, e = catalog.Read(t.Context(), "catalog.enc"); e == nil {
		t.Fatal("tampering")
	}
}

func TestBackupConfigurationCountsAndPermissionFailures(t *testing.T) {
	store := &memoryStore{data: map[string][]byte{}}
	for _, key := range [][]byte{nil, make([]byte, 31), make([]byte, 33)} {
		if _, e := New(store, key, "tenant"); e == nil {
			t.Fatal("key size")
		}
	}
	if _, e := New(nil, make([]byte, 32), "tenant"); e == nil {
		t.Fatal("missing store")
	}
	if _, e := New(store, make([]byte, 32), ""); e == nil {
		t.Fatal("missing tenant")
	}
	catalog, store := manager(t)
	requireInvalidWritesRejected(t, catalog)
	requireBackendAndEnvelopeFailures(t, catalog, store)
}

func requireInvalidWritesRejected(t *testing.T, catalog *Catalog) {
	t.Helper()
	for _, change := range []func(*adapters.Snapshot){func(s *adapters.Snapshot) { s.Tools[0].TenantID = "foreign" }, func(s *adapters.Snapshot) { s.Agents[0].TenantID = "foreign" }, func(s *adapters.Snapshot) { s.Tools[0].Definition.Schema = []byte(`{`) }, func(s *adapters.Snapshot) { s.Tools = make([]adapters.RegisteredTool, orchestrator.MaxTools+1) }} {
		data := snapshot()
		change(&data)
		if e := catalog.Write(t.Context(), "catalog.enc", data); e == nil {
			t.Fatal("invalid backup")
		}
	}
	for _, name := range []string{"../escape.enc", "", "not-encrypted.json"} {
		if e := catalog.Write(t.Context(), name, snapshot()); e == nil {
			t.Fatal("bad name")
		}
		if _, e := catalog.Read(t.Context(), name); e == nil {
			t.Fatal("bad name")
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if e := catalog.Write(canceled, "catalog.enc", snapshot()); e == nil {
		t.Fatal("canceled write")
	}
}

func requireBackendAndEnvelopeFailures(t *testing.T, catalog *Catalog, store *memoryStore) {
	t.Helper()
	store.fail = true
	if e := catalog.Write(t.Context(), "catalog.enc", snapshot()); e == nil || strings.Contains(e.Error(), "private") {
		t.Fatal(e)
	}
	if _, e := catalog.Read(t.Context(), "catalog.enc"); e == nil {
		t.Fatal("backend failure")
	}
	store.fail = false
	store.data["catalog.enc"] = []byte("invalid")
	if _, e := catalog.Read(t.Context(), "catalog.enc"); e == nil {
		t.Fatal("invalid envelope")
	}
	store.data["catalog.enc"] = make([]byte, storage.MaxObjectBytes+1)
	if _, e := catalog.Read(t.Context(), "catalog.enc"); e == nil {
		t.Fatal("oversized envelope")
	}
	catalog.Close()
	if e := catalog.Write(t.Context(), "catalog.enc", snapshot()); e == nil {
		t.Fatal("retired key")
	}
	store.data["catalog.enc"] = []byte(format + "encrypted")
	if _, e := catalog.Read(t.Context(), "catalog.enc"); e == nil {
		t.Fatal("retired key read")
	}
}

func TestAuthenticatedMalformedDocumentsRemainRejected(t *testing.T) {
	catalog, store := manager(t)
	aead, e := catalog.aead()
	if e != nil {
		t.Fatal(e)
	}
	for _, body := range []string{`{"Tools":[],"Tools":[]}`, `{"unknown":"field"}`, `{"tools":[{"tenant_id":"foreign"}]}`} {
		store.data["catalog.enc"] = append([]byte(format), aead.Seal(nil, nil, []byte(body), catalog.aad("catalog.enc"))...)
		if _, e := catalog.Read(t.Context(), "catalog.enc"); e == nil {
			t.Fatal("malformed restore")
		}
	}
	// A serialized envelope has field-name overhead beyond the catalog's counted
	// metadata. Reject its encoded size even when individual records fit.
	data := snapshot()
	data.Tools = nil
	data.Agents = nil
	for i := range orchestrator.MaxToolsPerTenant {
		tool := snapshot().Tools[0]
		tool.Definition.ID = strings.Repeat("x", 120) + string(rune('a'+i/26)) + string(rune('a'+i%26))
		tool.Definition.Description = strings.Repeat("d", 902)
		tool.Definition.Schema = json.RawMessage(`{"type":"object","description":"` + strings.Repeat("s", 800) + `"}`)
		data.Tools = append(data.Tools, tool)
	}
	// Keep this check focused on valid registry documents rather than allocating
	// an unbounded fixture. The first applicable configuration ceiling must win.
	if _, e := adapters.NewMemoryRegistry(data); e != nil {
		t.Fatal("fixture must fit registry metadata envelope", e)
	}
	encoded, e := json.Marshal(data)
	if e != nil || len(encoded) <= orchestrator.MaxConfigBytes {
		t.Fatal("fixture must exceed encoded envelope", len(encoded), e)
	}
	if e := catalog.Write(t.Context(), "large.enc", data); e == nil {
		t.Fatal("encoded backup ceiling")
	}
}
