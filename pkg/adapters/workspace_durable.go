package adapters

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/workspace"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/storage"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// DurableConfig keeps a chat's workspace across idle eviction: when the pod is
// reclaimed its files are archived, encrypted (AES-256-GCM) and stored in
// private object storage; the next session of the same tenant, user, agent
// and chat restores them. With Handoff, a session of another agent in the same
// chat receives read-only copies of the earlier agents' files. Retention is the
// bucket's lifecycle policy.
type DurableConfig struct {
	KeyFile            string   `json:"key_file"`
	Provider           string   `json:"provider"`
	Scope              string   `json:"scope"`
	AllowedHosts       []string `json:"allowed_hosts"`
	CapabilityEndpoint string   `json:"capability_endpoint"`
	CapabilityTokenEnv string   `json:"capability_token_env"`
	MaxSnapshotBytes   int64    `json:"max_snapshot_bytes,omitempty"`
	Handoff            bool     `json:"handoff,omitempty"`
	// Outbound applies the proxy and CA policy to storage and capability calls.
	Outbound egress.Config `json:"outbound,omitempty"`
	// S3 writes snapshots straight to a bucket with the controller's workload
	// identity (IRSA or EKS Pod Identity) instead of capability_endpoint.
	S3 *DurableS3 `json:"s3,omitempty"`
}

// DurableS3 names the bucket, its region and the key prefix of snapshots.
type DurableS3 struct {
	Bucket string `json:"bucket"`
	Region string `json:"region"`
	Prefix string `json:"prefix"`
}

const (
	defaultSnapshotBytes = 16 << 20
	snapshotFormat       = "KWS1"
	snapshotChunkBytes   = storage.MaxObjectBytes - 64
	maxSnapshotChunks    = 17
	maxHandoffAgents     = 16
	handoffRestores      = 3
	reclaimLockSeconds   = 120
	// durableReconcileBudget lets a round archive and store a few reclaimed
	// workspaces (each up to 17 object writes) before deleting their pods.
	durableReconcileBudget = 2 * time.Minute
	workspaceSnapshotKey   = "tool-orchestrator.dev/snapshot"
	workspaceIndexKey      = "tool-orchestrator.dev/handoff-index"
	workspaceAgentKey      = "tool-orchestrator.dev/agent"
)

var (
	snapshotBase  = regexp.MustCompile(`^ws-[a-f0-9]{40}$`)
	handoffIndex  = regexp.MustCompile(`^wsx-[a-f0-9]{40}\.enc$`)
	agentTag      = regexp.MustCompile(`^[a-f0-9]{12}$`)
	generationTag = regexp.MustCompile(`^[a-f0-9]{8}$`)
)

type snapshotStore interface {
	Put(context.Context, string, []byte) error
	Get(context.Context, string) ([]byte, error)
}

type durableWorkspaces struct {
	store   snapshotStore
	aead    cipher.AEAD
	limit   int64
	handoff bool
}

type snapshotManifest struct {
	Generation string    `json:"generation"`
	Chunks     int       `json:"chunks"`
	Bytes      int       `json:"bytes"`
	SHA256     string    `json:"sha256"`
	At         time.Time `json:"at"`
}

type handoffEntry struct {
	Agent string    `json:"agent"`
	Base  string    `json:"base"`
	At    time.Time `json:"at"`
}

func validateDurable(c *DurableConfig) error {
	if c == nil {
		return nil
	}
	if c.KeyFile == "" || (c.CapabilityEndpoint == "") == (c.S3 == nil) || c.MaxSnapshotBytes < 0 || c.MaxSnapshotBytes > workspace.MaxArchiveBytes {
		return fmt.Errorf("workspace durable needs key_file, either a capability endpoint or s3, and max_snapshot_bytes up to 64 MiB")
	}
	return nil
}

// newDurable builds the encrypted store; the key file must be private and
// hold exactly 32 bytes.
func newDurable(c *DurableConfig, readKey func(string) ([]byte, error)) (*durableWorkspaces, error) {
	if c == nil {
		return nil, nil
	}
	key, err := readKey(c.KeyFile)
	if err != nil || len(key) != 32 {
		return nil, fmt.Errorf("workspace durable key must be a private 32-byte file")
	}
	defer clear(key)
	store, err := durableStore(c)
	if err != nil {
		return nil, err
	}
	return newDurableStore(store, key, cmpOr(c.MaxSnapshotBytes, defaultSnapshotBytes), c.Handoff)
}

// durableStore is the bucket of snapshots: signed directly with the workload
// identity when s3 is set, otherwise through per-object capabilities.
func durableStore(c *DurableConfig) (*storage.Object, error) {
	if c.S3 != nil {
		client, err := identityClient(c.Outbound)
		if err != nil {
			return nil, err
		}
		credentials, err := awssig.FromEnvironment(client, c.S3.Region, awsEnvironment)
		if err != nil {
			return nil, err
		}
		return storage.NewS3Object(storage.S3Config{Bucket: c.S3.Bucket, Region: c.S3.Region, Prefix: c.S3.Prefix, Outbound: c.Outbound}, credentials)
	}
	remote, err := NewRemoteWithEgress(c.CapabilityEndpoint, c.CapabilityTokenEnv, c.Outbound)
	if err != nil {
		return nil, err
	}
	return storage.NewObject(storage.ObjectConfig{Provider: c.Provider, Scope: c.Scope, AllowedHosts: c.AllowedHosts, Outbound: c.Outbound}, snapshotCapabilities{remote})
}

// snapshotCapabilities requests object capabilities for workspace snapshots
// with the controller's service credential alone, from
// /workspace-snapshot-capability. Snapshots are saved by the background
// reconciler, where no user proof exists, and the user's proof is never
// forwarded for them. The provider should grant only GET and PUT of
// ws-*/wsx-* keys in the configured scope to this service identity.
type snapshotCapabilities struct{ remote *Remote }

func (s snapshotCapabilities) ResolveStorageCapability(ctx context.Context, scope, key, method string) (storage.Capability, error) {
	var out storage.Capability
	input := map[string]any{"scope": scope, "key": key, "method": method, "maximum_bytes": storage.MaxObjectBytes}
	if e := s.remote.callWith(ctx, "/workspace-snapshot-capability", input, &out, ""); e != nil {
		return storage.Capability{}, fmt.Errorf("workspace snapshot capability unavailable")
	}
	return out, nil
}

func cmpOr(value, fallback int64) int64 {
	if value == 0 {
		return fallback
	}
	return value
}

func newDurableStore(store snapshotStore, key []byte, limit int64, handoff bool) (*durableWorkspaces, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, _ := cipher.NewGCM(block)
	return &durableWorkspaces{store: store, aead: aead, limit: limit, handoff: handoff}, nil
}

// readPrivateKey reads a durable key that only its owner may read.
func readPrivateKey(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > 64 {
		return nil, fmt.Errorf("durable key file unavailable or not private")
	}
	return os.ReadFile(path)
}

func digest(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// durableNames returns the snapshot base, handoff index and agent tag of a
// chat session; none of them reveals an identifier.
func durableNames(s orchestrator.Subject) (string, string, string) {
	return "ws-" + digest(s.TenantID, s.ActorID, s.AgentID, s.SessionID)[:40], "wsx-" + digest(s.TenantID, s.ActorID, s.SessionID)[:40] + ".enc", digest(s.TenantID, s.ActorID, s.AgentID)[:12]
}

// workspaceDurableNames gives each skill of a chat its own snapshot, so two
// skills used in one chat never replace each other's files. A new version or
// configuration of the same skill keeps restoring the chat's files. The chat
// index stays shared for multi-agent handoff.
func workspaceDurableNames(s orchestrator.Subject, skillName string) (string, string, string) {
	_, index, agent := durableNames(s)
	return "ws-" + digest("workspace-v2", s.TenantID, s.ActorID, s.AgentID, s.SessionID, skillName)[:40], index, agent
}

const workspaceRestoreState = "tool-orchestrator.dev/restore-state"

func (d *durableWorkspaces) seal(name string, plain []byte) []byte {
	nonce := make([]byte, d.aead.NonceSize())
	_, _ = rand.Read(nonce)
	return append(append([]byte(snapshotFormat), nonce...), d.aead.Seal(nil, nonce, plain, []byte(name))...)
}

func (d *durableWorkspaces) open(name string, body []byte) ([]byte, error) {
	size := len(snapshotFormat) + d.aead.NonceSize()
	if len(body) < size || string(body[:len(snapshotFormat)]) != snapshotFormat {
		return nil, fmt.Errorf("snapshot object invalid")
	}
	return d.aead.Open(nil, body[len(snapshotFormat):size], body[size:], []byte(name))
}

func (d *durableWorkspaces) put(ctx context.Context, name string, plain []byte) error {
	return d.store.Put(ctx, name, d.seal(name, plain))
}

func (d *durableWorkspaces) get(ctx context.Context, name string) ([]byte, error) {
	body, err := d.store.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	return d.open(name, body)
}

// save stores an archive under a fresh generation, then its manifest, so an
// interrupted save never mixes with the previous snapshot.
func (d *durableWorkspaces) save(ctx context.Context, base, index, agent string, archive []byte) error {
	chunks := (len(archive) + snapshotChunkBytes - 1) / snapshotChunkBytes
	if chunks > maxSnapshotChunks {
		return fmt.Errorf("snapshot exceeds the object budget")
	}
	generation := make([]byte, 4)
	_, _ = rand.Read(generation)
	manifest := snapshotManifest{Generation: hex.EncodeToString(generation), Chunks: chunks, Bytes: len(archive), At: time.Now().UTC()}
	sum := sha256.Sum256(archive)
	manifest.SHA256 = hex.EncodeToString(sum[:])
	for i := range chunks {
		part := archive[i*snapshotChunkBytes : min(len(archive), (i+1)*snapshotChunkBytes)]
		if err := d.put(ctx, chunkName(base, manifest.Generation, i), part); err != nil {
			return err
		}
	}
	encoded, _ := json.Marshal(manifest)
	if err := d.put(ctx, base+"-m.enc", encoded); err != nil {
		return err
	}
	if d.handoff {
		return d.remember(ctx, index, handoffEntry{Agent: agent, Base: base, At: manifest.At})
	}
	return nil
}

// errNoSnapshot is a workspace never saved; every other load error is a
// failed restore (storage unavailable, missing chunk, failed integrity).
var errNoSnapshot = errors.New("no snapshot")

func chunkName(base, generation string, index int) string {
	return base + "-" + generation + "-" + strconv.Itoa(index) + ".enc"
}

// load returns a verified archive, or an error when none is usable.
func (d *durableWorkspaces) load(ctx context.Context, base string) ([]byte, error) {
	raw, err := d.get(ctx, base+"-m.enc")
	if errors.Is(err, storage.ErrObjectNotFound) {
		return nil, errNoSnapshot
	}
	var manifest snapshotManifest
	if err != nil || json.Unmarshal(raw, &manifest) != nil || !generationTag.MatchString(manifest.Generation) || manifest.Chunks < 0 || manifest.Chunks > maxSnapshotChunks {
		return nil, fmt.Errorf("no usable snapshot")
	}
	var archive bytes.Buffer
	for i := range manifest.Chunks {
		part, err := d.get(ctx, chunkName(base, manifest.Generation, i))
		if err != nil {
			return nil, fmt.Errorf("snapshot chunk unavailable")
		}
		archive.Write(part)
	}
	sum := sha256.Sum256(archive.Bytes())
	if archive.Len() != manifest.Bytes || hex.EncodeToString(sum[:]) != manifest.SHA256 {
		return nil, fmt.Errorf("snapshot integrity check failed")
	}
	return archive.Bytes(), nil
}

// remember records which agents of a chat have snapshots (newest first).
func (d *durableWorkspaces) remember(ctx context.Context, index string, entry handoffEntry) error {
	entries := d.entries(ctx, index)
	kept := []handoffEntry{entry}
	for _, old := range entries {
		if old.Agent != entry.Agent && len(kept) < maxHandoffAgents {
			kept = append(kept, old)
		}
	}
	encoded, _ := json.Marshal(kept)
	return d.put(ctx, index, encoded)
}

func (d *durableWorkspaces) entries(ctx context.Context, index string) []handoffEntry {
	raw, err := d.get(ctx, index)
	var entries []handoffEntry
	if err != nil || json.Unmarshal(raw, &entries) != nil {
		return nil
	}
	valid := entries[:0]
	for _, entry := range entries[:min(len(entries), maxHandoffAgents)] {
		if agentTag.MatchString(entry.Agent) && snapshotBase.MatchString(entry.Base) {
			valid = append(valid, entry)
		}
	}
	sort.SliceStable(valid, func(i, j int) bool { return valid[i].At.After(valid[j].At) })
	return valid
}

// restoreWorkspace fills a newly created pod with the chat's snapshot and,
// with handoff, read-only copies of other agents' snapshots of the chat.
// Storage failures keep serving with degraded provenance. Publishing that
// provenance is required before the first command may execute.
func (k *KubernetesCLI) restoreWorkspace(ctx context.Context, s orchestrator.Subject, definition orchestrator.Definition, pod workspaceObject) error {
	d := k.durable
	base, index, agent := workspaceDurableNames(s, definition.RemoteName)
	archive, err := d.load(ctx, base)
	if errors.Is(err, errNoSnapshot) {
		// Snapshots saved before per-skill names were chat-wide: restore that
		// copy once, and the next reclaim saves it under the skill's own name.
		legacy, _, _ := durableNames(s)
		archive, err = d.load(ctx, legacy)
	}
	state := "ready"
	if err == nil {
		if !k.extract(ctx, pod.Metadata.Name, archive, []string{"--extract", strconv.FormatInt(d.limit, 10)}, &k.metrics.restored) {
			state = "degraded"
		}
	} else if !errors.Is(err, errNoSnapshot) {
		k.metrics.restoreFailed.Add(1)
		state = "degraded"
	}
	if d.handoff {
		k.restoreHandoffs(ctx, pod.Metadata.Name, index, agent)
	}
	return k.setWorkspaceRestoreState(ctx, pod, state)
}

func (k *KubernetesCLI) restoreHandoffs(ctx context.Context, pod, index, agent string) {
	d := k.durable
	restored := 0
	for _, entry := range d.entries(ctx, index) {
		if entry.Agent == agent || restored == handoffRestores {
			continue
		}
		if archive, err := d.load(ctx, entry.Base); err == nil {
			restored++
			k.extract(ctx, pod, archive, []string{"--extract", strconv.FormatInt(d.limit, 10), workspace.HandoffDirectory + "/" + entry.Agent, "ro"}, &k.metrics.handoffs)
		} else if !errors.Is(err, errNoSnapshot) {
			k.metrics.restoreFailed.Add(1)
		}
	}
}

func (k *KubernetesCLI) setWorkspaceRestoreState(ctx context.Context, pod workspaceObject, state string) error {
	patch := []any{
		map[string]any{"op": "test", "path": "/metadata/uid", "value": pod.Metadata.UID},
		map[string]any{"op": "add", "path": "/metadata/annotations/tool-orchestrator.dev~1restore-state", "value": state},
	}
	status, _, err := k.api(ctx, "PATCH", "/"+pod.Metadata.Name, patch)
	if err != nil || status != 200 {
		return fmt.Errorf("workspace restore state publication failed")
	}
	return nil
}

func (k *KubernetesCLI) extract(ctx context.Context, pod string, archive []byte, args []string, counter interface{ Add(uint64) uint64 }) bool {
	if code, err := k.streamWorkspace(ctx, pod, args, bytes.NewReader(archive), io.Discard, 0); err == nil && code == 0 {
		counter.Add(1)
		return true
	}
	k.metrics.restoreFailed.Add(1)
	return false
}

// snapshotBeforeReclaim archives an idle pod's workspace under its command
// lock. It returns false when a command holds the lock (reclaim later), and
// the function that releases the lock after the pod is deleted.
func (k *KubernetesCLI) snapshotBeforeReclaim(ctx context.Context, pod workspaceObject) (workspaceObject, func(), bool) {
	lock, err := k.workspaceLock(ctx, pod.Metadata.Labels[workspaceKey], Skill{TimeoutSeconds: reclaimLockSeconds})
	if err != nil {
		return pod, nil, false
	}
	release := func() { _ = k.releaseWorkspaceLock(ctx, lock) }
	status, raw, err := k.api(ctx, "GET", "/"+pod.Metadata.Name, nil)
	var fresh workspaceObject
	if err != nil || status != 200 || json.Unmarshal(raw, &fresh) != nil || fresh.Metadata.UID != pod.Metadata.UID || fresh.Metadata.ResourceVersion == "" || fresh.Metadata.Labels[workspaceKey] != pod.Metadata.Labels[workspaceKey] {
		release()
		return pod, nil, false
	}
	expires, expiryError := strconv.ParseInt(fresh.Metadata.Annotations[workspaceExpires], 10, 64)
	idle, idleError := strconv.ParseInt(fresh.Metadata.Annotations[workspaceIdle], 10, 64)
	if expiryError != nil || idleError != nil || min(expires, idle) > time.Now().UnixMilli() {
		release()
		return pod, nil, false
	}
	pod = fresh
	annotations := pod.Metadata.Annotations
	base, index, agent := annotations[workspaceSnapshotKey], annotations[workspaceIndexKey], annotations[workspaceAgentKey]
	if k.durable == nil || !snapshotBase.MatchString(base) || !handoffIndex.MatchString(index) || !agentTag.MatchString(agent) {
		return pod, release, true
	}
	// Failed or interrupted restores may keep serving, but must never replace
	// the last recoverable snapshot with empty or partially extracted state.
	// Pods created before restore states existed save as they always did.
	if state := annotations[workspaceRestoreState]; state == "pending" || state == "degraded" {
		k.metrics.snapshotFailed.Add(1)
		return pod, release, true
	}
	var archive bytes.Buffer
	code, err := k.streamWorkspace(ctx, pod.Metadata.Name, []string{"--archive", strconv.FormatInt(k.durable.limit, 10)}, bytes.NewReader(nil), &archive, k.durable.limit+(1<<20))
	if err == nil && code == 0 {
		err = k.durable.save(ctx, base, index, agent, archive.Bytes())
	} else if err == nil {
		err = fmt.Errorf("workspace archive exited %d", code)
	}
	if err != nil {
		k.metrics.snapshotFailed.Add(1)
	} else {
		k.metrics.snapshots.Add(1)
	}
	return pod, release, true
}

// identityClient reaches the workload-identity endpoint (STS or the Pod
// Identity agent) through the same egress policy as the storage itself.
func identityClient(outbound egress.Config) (*http.Client, error) {
	transport := boundedTransport()
	policy, err := egress.New(outbound)
	if err != nil {
		return nil, err
	}
	policy.Apply(transport)
	return &http.Client{Timeout: 10 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}
