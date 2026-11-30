// Package backup encrypts and validates private catalog snapshots. It never
// backs up credentials, model conversations, result caches, or session workspaces.
package backup

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/storage"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
	"io"
	"sync"
)

const format = "TOC1"

type Catalog struct {
	store  storage.Store
	key    []byte
	tenant string
	mu     sync.RWMutex
}

func New(store storage.Store, key []byte, tenant string) (*Catalog, error) {
	if store == nil || len(key) != 32 || !orchestrator.ValidText(tenant, orchestrator.MaxIdentifierBytes) {
		return nil, fmt.Errorf("encrypted backup requires a private store, tenant, and 256-bit key")
	}
	return &Catalog{store: store, key: append([]byte(nil), key...), tenant: tenant}, nil
}
func (c *Catalog) Close() { c.mu.Lock(); defer c.mu.Unlock(); clear(c.key); c.key = nil }

func (c *Catalog) aead() (cipher.AEAD, error) {
	block, e := aes.NewCipher(c.key)
	if e != nil {
		return nil, fmt.Errorf("backup encryption key unavailable")
	}
	return cipher.NewGCMWithRandomNonce(block)
}
func (c *Catalog) aad(name string) []byte {
	encoded, _ := json.Marshal([]string{format, c.tenant, name})
	return encoded
}

func (c *Catalog) Write(ctx context.Context, name string, snapshot adapters.Snapshot) error {
	if !storage.ValidKey(name) || ctx.Err() != nil {
		return fmt.Errorf("backup operation denied")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if e := validateSnapshot(snapshot, c.tenant); e != nil {
		return e
	}
	plain, e := json.Marshal(snapshot)
	if e != nil || len(plain) > orchestrator.MaxConfigBytes {
		return fmt.Errorf("backup catalog exceeded")
	}
	defer clear(plain)
	aead, e := c.aead()
	if e != nil {
		return e
	}
	encrypted := append([]byte(format), aead.Seal(nil, nil, plain, c.aad(name))...)
	defer clear(encrypted)
	if e = c.store.Put(ctx, name, encrypted); e != nil {
		return fmt.Errorf("encrypted backup write failed")
	}
	return nil
}

func (c *Catalog) Read(ctx context.Context, name string) (adapters.Snapshot, error) {
	if !storage.ValidKey(name) || ctx.Err() != nil {
		return adapters.Snapshot{}, fmt.Errorf("backup operation denied")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	encrypted, e := c.store.Get(ctx, name)
	if e != nil || len(encrypted) > storage.MaxObjectBytes || !bytes.HasPrefix(encrypted, []byte(format)) {
		return adapters.Snapshot{}, fmt.Errorf("encrypted backup unavailable")
	}
	defer clear(encrypted)
	aead, e := c.aead()
	if e != nil {
		return adapters.Snapshot{}, e
	}
	plain, e := aead.Open(nil, nil, encrypted[len(format):], c.aad(name))
	if e != nil {
		return adapters.Snapshot{}, fmt.Errorf("backup integrity or scope verification failed")
	}
	defer clear(plain)
	_, e = jsonlimit.Decode(plain, jsonlimit.Limits{Bytes: orchestrator.MaxConfigBytes, Depth: 40, Nodes: 131072, Collection: 8192, NumberBytes: 128, Exponent: 1024})
	if e != nil {
		return adapters.Snapshot{}, fmt.Errorf("backup document envelope exceeded")
	}
	var snapshot adapters.Snapshot
	decoder := json.NewDecoder(bytes.NewReader(plain))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&snapshot) != nil || decoder.Decode(new(any)) != io.EOF {
		return adapters.Snapshot{}, fmt.Errorf("backup document invalid")
	}
	if e = validateSnapshot(snapshot, c.tenant); e != nil {
		return adapters.Snapshot{}, e
	}
	return snapshot, nil
}

func validateSnapshot(snapshot adapters.Snapshot, tenant string) error {
	if len(snapshot.Tools) > orchestrator.MaxTools || len(snapshot.Agents) > orchestrator.MaxAgents {
		return fmt.Errorf("backup catalog count exceeded")
	}
	for _, tool := range snapshot.Tools {
		if tool.TenantID != tenant {
			return fmt.Errorf("backup crosses configured tenant")
		}
	}
	for _, agent := range snapshot.Agents {
		if agent.TenantID != tenant {
			return fmt.Errorf("backup crosses configured tenant")
		}
	}
	if _, e := adapters.NewMemoryRegistry(snapshot); e != nil {
		return fmt.Errorf("backup catalog invalid")
	}
	return nil
}
