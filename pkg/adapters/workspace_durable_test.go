package adapters

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/workspace"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/storage"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

type memoryStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	failPut bool
}

func (m *memoryStore) Put(_ context.Context, key string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failPut {
		return errors.New("storage down")
	}
	m.objects[key] = append([]byte(nil), body...)
	return nil
}

func (m *memoryStore) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	body, ok := m.objects[key]
	if !ok {
		return nil, storage.ErrObjectNotFound
	}
	return append([]byte(nil), body...), nil
}

func durableFixture(t *testing.T, handoff bool) (*workspaceFixture, *memoryStore) {
	t.Helper()
	f := filesFixture(t)
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	store := &memoryStore{objects: map[string][]byte{}}
	durable, err := newDurableStore(store, key, 1<<20, handoff)
	if err != nil {
		t.Fatal(err)
	}
	f.cli.durable = durable
	return f, store
}

func runIn(t *testing.T, f *workspaceFixture, s orchestrator.Subject, script string) workspace.Result {
	t.Helper()
	raw, _ := json.Marshal(workspace.Request{Argv: []string{"/bin/sh", "-c", script}})
	out, err := f.cli.Execute(t.Context(), s, workspaceDefinition(), raw, "")
	var result workspace.Result
	if err != nil || json.Unmarshal(out, &result) != nil {
		t.Fatal(err)
	}
	return result
}

func expireWorkspaces(f *workspaceFixture) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for path, object := range f.objects {
		if strings.Contains(path, "/pods/") {
			object["metadata"].(map[string]any)["annotations"].(map[string]any)[workspaceIdle] = "0"
		}
	}
}

func TestDurableWorkspaceSurvivesIdleEvictionAndHandsOffReadOnly(t *testing.T) {
	f, store := durableFixture(t, true)
	if out := runIn(t, f, testSubject, "mkdir -p out && printf report > out/r.txt"); out.ExitCode != 0 {
		t.Fatal(out)
	}
	expireWorkspaces(f)
	if count, err := f.cli.ReconcileOnce(t.Context()); err != nil || count == 0 {
		t.Fatal(count, err)
	}
	if len(store.objects) < 3 {
		t.Fatal("snapshot not stored", len(store.objects))
	}
	for name, body := range store.objects {
		if bytes.Contains(body, []byte("report")) || !strings.HasSuffix(name, ".enc") {
			t.Fatal("snapshot stored unencrypted", name)
		}
	}
	if out := runIn(t, f, testSubject, "cat out/r.txt"); out.Stdout != "report" {
		t.Fatal("chat reopened without its files", out)
	}
	other := testSubject
	other.AgentID = "another-agent"
	_, _, agent := durableNames(testSubject)
	out := runIn(t, f, other, "cat .handoff/"+agent+"/out/r.txt && printf x > .handoff/"+agent+"/out/r.txt; echo; test -e out/r.txt && echo leaked")
	if !strings.HasPrefix(out.Stdout, "report") || strings.Contains(out.Stdout, "leaked") {
		t.Fatal("handoff not read-only or leaked into the agent's own workspace", out)
	}
	var metrics bytes.Buffer
	f.cli.WriteMetrics(&metrics)
	for _, want := range []string{`event="saved"} 1`, `event="restored"} 1`, `event="handoff"} 1`} {
		if !strings.Contains(metrics.String(), want) {
			t.Fatal("missing", want, metrics.String())
		}
	}
}

func TestReclaimWaitsForARunningCommandAndSurvivesStorageFailures(t *testing.T) {
	f, store := durableFixture(t, false)
	runIn(t, f, testSubject, "printf a > a")
	expireWorkspaces(f)
	key := ""
	f.mu.Lock()
	for path, object := range f.objects {
		if strings.Contains(path, "/pods/") {
			key = object["metadata"].(map[string]any)["labels"].(map[string]any)[workspaceKey].(string)
		}
	}
	f.mu.Unlock()
	lock, err := f.cli.workspaceLease(t.Context(), "workspace-command-"+key, "busy-command", "", 60)
	if err != nil {
		t.Fatal(err)
	}
	if count, err := f.cli.ReconcileOnce(t.Context()); err != nil || count != 0 {
		t.Fatal("workspace reclaimed while a command held it", count, err)
	}
	_ = f.cli.deleteWorkspaceLease(t.Context(), lock)
	store.failPut = true
	if count, err := f.cli.ReconcileOnce(t.Context()); err != nil || count == 0 {
		t.Fatal("storage failure blocked reclaim", count, err)
	}
	var metrics bytes.Buffer
	f.cli.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), `event="save_failed"} 1`) {
		t.Fatal(metrics.String())
	}
}

func TestDurableRestoreRejectsTamperedSnapshots(t *testing.T) {
	f, store := durableFixture(t, false)
	runIn(t, f, testSubject, "printf secret > s.txt")
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	for name, body := range store.objects {
		if !strings.HasSuffix(name, "-m.enc") {
			body[len(body)-1] ^= 0xff
			store.objects[name] = body
		}
	}
	if out := runIn(t, f, testSubject, "test -e s.txt && echo restored || echo empty"); strings.TrimSpace(out.Stdout) != "empty" {
		t.Fatal("tampered snapshot restored", out)
	}
}

func TestDurableStoreUnits(t *testing.T) {
	key := make([]byte, 32)
	store := &memoryStore{objects: map[string][]byte{}}
	d, _ := newDurableStore(store, key, 1<<20, true)
	base, index, agent := durableNames(testSubject)
	if !snapshotBase.MatchString(base) || !handoffIndex.MatchString(index) || !agentTag.MatchString(agent) {
		t.Fatal(base, index, agent)
	}
	if err := d.save(t.Context(), base, index, agent, bytes.Repeat([]byte("x"), snapshotChunkBytes+10)); err != nil {
		t.Fatal(err)
	}
	if archive, err := d.load(t.Context(), base); err != nil || len(archive) != snapshotChunkBytes+10 {
		t.Fatal("chunked snapshot", len(archive), err)
	}
	if d.save(t.Context(), base, index, agent, make([]byte, snapshotChunkBytes*maxSnapshotChunks+1)) == nil {
		t.Fatal("oversized snapshot saved")
	}
	if _, err := d.open("other-name.enc", store.objects[base+"-m.enc"]); err == nil {
		t.Fatal("object opened under another name")
	}
	if _, err := d.open("x", []byte("KW")); err == nil {
		t.Fatal("short object opened")
	}
	for i := range maxHandoffAgents + 3 {
		_ = d.remember(t.Context(), index, handoffEntry{Agent: strings.Repeat(strconv.Itoa(i%10), 12), Base: base, At: time.Unix(int64(i), 0)})
	}
	// The earlier save is the newest entry; the ten looped tags follow, one per digit.
	if entries := d.entries(t.Context(), index); len(entries) != 11 || entries[0].Agent != agent || entries[1].Agent != strings.Repeat("8", 12) {
		t.Fatal(entries)
	}
	_ = d.put(t.Context(), index, []byte(`[{"agent":"bad","base":"x"}]`))
	if len(d.entries(t.Context(), index)) != 0 {
		t.Fatal("invalid handoff entry accepted")
	}
	_ = d.put(t.Context(), base+"-m.enc", []byte(`{"generation":"zz","chunks":1}`))
	if _, err := d.load(t.Context(), base); err == nil {
		t.Fatal("invalid manifest loaded")
	}
	_ = d.put(t.Context(), base+"-m.enc", []byte(`{"generation":"abcdef01","chunks":1,"bytes":1}`))
	if _, err := d.load(t.Context(), base); err == nil {
		t.Fatal("missing chunk loaded")
	}
	if _, err := newDurableStore(store, []byte("short"), 1, false); err == nil {
		t.Fatal("short key accepted")
	}
	noHandoff, _ := newDurableStore(store, key, 1<<20, false)
	if err := noHandoff.save(t.Context(), base, index, agent, []byte("a")); err != nil {
		t.Fatal(err)
	}
}

func TestDurableConfiguration(t *testing.T) {
	dir := t.TempDir()
	private := filepath.Join(dir, "key")
	_ = os.WriteFile(private, bytes.Repeat([]byte("k"), 32), 0o600)
	public := filepath.Join(dir, "public")
	_ = os.WriteFile(public, bytes.Repeat([]byte("k"), 32), 0o644)
	valid := &DurableConfig{KeyFile: private, Provider: "s3", Scope: "workspaces", AllowedHosts: []string{"bucket.s3.example"}, CapabilityEndpoint: "https://provider.example", CapabilityTokenEnv: "KTO_STORAGE_TOKEN"}
	if d, err := newDurable(valid, readPrivateKey); err != nil || d.limit != defaultSnapshotBytes {
		t.Fatal(err)
	}
	if d, err := newDurable(nil, readPrivateKey); d != nil || err != nil {
		t.Fatal("durable without configuration")
	}
	for name, change := range map[string]func(c *DurableConfig){
		"public key":   func(c *DurableConfig) { c.KeyFile = public },
		"missing key":  func(c *DurableConfig) { c.KeyFile = filepath.Join(dir, "missing") },
		"bad endpoint": func(c *DurableConfig) { c.CapabilityEndpoint = "ftp://x" },
		"bad provider": func(c *DurableConfig) { c.Provider = "tape" },
	} {
		c := *valid
		change(&c)
		if _, err := newDurable(&c, readPrivateKey); err == nil {
			t.Fatal(name)
		}
	}
	for _, c := range []*DurableConfig{{}, {KeyFile: "k", CapabilityEndpoint: "https://x", MaxSnapshotBytes: -1}, {KeyFile: "k", CapabilityEndpoint: "https://x", MaxSnapshotBytes: workspace.MaxArchiveBytes + 1}} {
		if validateDurable(c) == nil {
			t.Fatal(c)
		}
	}
	config := workspaceConfig()
	config.Workspace.Durable = &DurableConfig{}
	if validateWorkspaceConfig(config) == nil {
		t.Fatal("invalid durable accepted by the workspace config")
	}
	if cmpOr(0, 5) != 5 || cmpOr(3, 5) != 3 {
		t.Fatal("cmpOr")
	}
}

type manifestFailingStore struct{ *memoryStore }

func (m manifestFailingStore) Put(ctx context.Context, key string, body []byte) error {
	if strings.HasSuffix(key, "-m.enc") {
		return errors.New("manifest write failed")
	}
	return m.memoryStore.Put(ctx, key, body)
}

func TestDurableFailurePaths(t *testing.T) {
	key := make([]byte, 32)
	base, index, agent := durableNames(testSubject)
	d, _ := newDurableStore(manifestFailingStore{&memoryStore{objects: map[string][]byte{}}}, key, 1<<20, false)
	if d.save(t.Context(), base, index, agent, []byte("a")) == nil {
		t.Fatal("snapshot without its manifest reported saved")
	}
	store := &memoryStore{objects: map[string][]byte{}}
	d, _ = newDurableStore(store, key, 1<<20, false)
	_ = d.put(t.Context(), chunkName(base, "abcdef01", 0), []byte("chunk"))
	_ = d.put(t.Context(), base+"-m.enc", []byte(`{"generation":"abcdef01","chunks":1,"bytes":5,"sha256":"00"}`))
	if _, err := d.load(t.Context(), base); err == nil || !strings.Contains(err.Error(), "integrity") {
		t.Fatal("integrity mismatch accepted", err)
	}
	if validateDurable(&DurableConfig{KeyFile: "k", CapabilityEndpoint: "https://x"}) != nil {
		t.Fatal("valid durable configuration rejected")
	}
}

func TestDurableRestoreAndArchiveFailuresAreCounted(t *testing.T) {
	f, _ := durableFixture(t, false)
	base, index, agent := workspaceDurableNames(testSubject, workspaceDefinition().RemoteName)
	if err := f.cli.durable.save(t.Context(), base, index, agent, []byte("not a tar.gz")); err != nil {
		t.Fatal(err)
	}
	if out := runIn(t, f, testSubject, "ls -A | wc -l"); strings.TrimSpace(out.Stdout) != "0" {
		t.Fatal("broken snapshot left files", out)
	}
	f.cli.durable.limit = 4
	runIn(t, f, testSubject, "printf 'more than four bytes' > big")
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var metrics bytes.Buffer
	f.cli.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), `event="restore_failed"} 1`) || !strings.Contains(metrics.String(), `event="save_failed"} 1`) {
		t.Fatal(metrics.String())
	}
}

func TestNewKubernetesCLIRejectsAnUnusableDurableKey(t *testing.T) {
	original := readClusterFile
	t.Cleanup(func() { readClusterFile = original })
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	readClusterFile = func(path string) ([]byte, error) {
		if strings.HasSuffix(path, "ca.crt") {
			return certificate, nil
		}
		return []byte("token"), nil
	}
	c := workspaceConfig()
	c.Workspace.Durable = &DurableConfig{KeyFile: filepath.Join(t.TempDir(), "missing"), CapabilityEndpoint: "https://provider.example"}
	if _, err := NewKubernetesCLI(c); err == nil {
		t.Fatal("controller started without its durable key")
	}
}

func TestDurableRestoreCountsStorageFailuresButNotMissingSnapshots(t *testing.T) {
	f, store := durableFixture(t, true)
	runIn(t, f, testSubject, "true") // no snapshot yet: nothing counted
	var metrics bytes.Buffer
	f.cli.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), `event="restore_failed"} 0`) {
		t.Fatal("a missing snapshot counted as a failure")
	}
	_, index, _ := durableNames(testSubject)
	other := testSubject
	other.AgentID = "other-agent"
	otherBase, _, otherAgent := workspaceDurableNames(other, workspaceDefinition().RemoteName)
	_ = f.cli.durable.remember(t.Context(), index, handoffEntry{Agent: otherAgent, Base: otherBase, At: time.Now()})
	f.cli.durable.store = failingGetStoreWithIndex{store, index}
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	runIn(t, f, testSubject, "true")
	metrics.Reset()
	f.cli.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), `event="restore_failed"} 2`) {
		t.Fatal("storage failures on restore not counted", metrics.String())
	}
	if f.cli.reconcileBudget() != durableReconcileBudget {
		t.Fatal("durable reconcile budget")
	}
}

// failingGetStoreWithIndex serves the handoff index but fails every snapshot read.
type failingGetStoreWithIndex struct {
	*memoryStore
	index string
}

func (s failingGetStoreWithIndex) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.index {
		return s.memoryStore.Get(ctx, key)
	}
	return nil, errors.New("storage unavailable")
}

func TestSnapshotCapabilitiesUseOnlyTheServiceCredential(t *testing.T) {
	var path, runtime, service string
	status := http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, runtime, service = r.URL.Path, r.Header.Get("X-Runtime-Authorization"), r.Header.Get("Authorization")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"provider":"s3","scope":"workspaces","key":"ws-x","method":"GET","bound":true,"url":"https://bucket.s3.example/x"}`))
	}))
	defer server.Close()
	t.Setenv("SNAPSHOT_SERVICE_TOKEN", "service-token-value")
	remote, err := NewRemote(server.URL, "SNAPSHOT_SERVICE_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	ctx, _ := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), "Bearer user-proof-that-is-long-enough")
	capability, err := snapshotCapabilities{remote}.ResolveStorageCapability(ctx, "workspaces", "ws-x", "GET")
	if err != nil || capability.Key != "ws-x" || path != "/workspace-snapshot-capability" || runtime != "" || service != "Bearer service-token-value" {
		t.Fatal("snapshot capability request", err, path, runtime, service)
	}
	status = http.StatusForbidden
	if _, err := (snapshotCapabilities{remote}).ResolveStorageCapability(t.Context(), "workspaces", "ws-x", "PUT"); err == nil {
		t.Fatal("denied capability accepted")
	}
}

func TestDurableS3UsesTheWorkloadIdentity(t *testing.T) {
	dir := t.TempDir()
	private := filepath.Join(dir, "key")
	_ = os.WriteFile(private, bytes.Repeat([]byte("k"), 32), 0o600)
	podIdentity(t, "http://169.254.170.23/v1/credentials")
	c := &DurableConfig{KeyFile: private, S3: &DurableS3{Bucket: "kto-snapshots", Region: "us-east-1", Prefix: "workspaces"}}
	if err := validateDurable(c); err != nil {
		t.Fatal(err)
	}
	if d, err := newDurable(c, readPrivateKey); err != nil || d == nil {
		t.Fatal(err)
	}
	both := *c
	both.CapabilityEndpoint = "https://provider.example"
	if validateDurable(&both) == nil {
		t.Fatal("capability endpoint and s3 together")
	}
	badBucket := *c
	badBucket.S3 = &DurableS3{Bucket: "a.b", Region: "us-east-1", Prefix: "workspaces"}
	if _, err := newDurable(&badBucket, readPrivateKey); err == nil {
		t.Fatal("invalid bucket accepted")
	}
	badEgress := *c
	badEgress.Outbound = egress.Config{BypassHosts: []string{"Not/A/Host"}}
	if _, err := newDurable(&badEgress, readPrivateKey); err == nil {
		t.Fatal("invalid egress accepted")
	}
	awsEnvironment = awssig.Environment{Lookup: func(string) (string, bool) { return "", false }}
	if _, err := newDurable(c, readPrivateKey); err == nil {
		t.Fatal("s3 without workload identity accepted")
	}
	client, err := identityClient(egress.Config{})
	if err != nil || client.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("identity requests must not follow redirects", err)
	}
}

func restoreStateOf(f *workspaceFixture) string {
	pods := f.pods()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(pods) != 1 {
		return ""
	}
	state, _ := objectAnnotations(pods[0])[workspaceRestoreState].(string)
	return state
}

// A restore whose extraction succeeded but whose state could not be recorded
// is retried by the next call. The retry used to fail on the files it had
// already extracted and mark the pod degraded, so the session's later work was
// never saved. It now completes and the work is saved.
func TestDurableRestoreRetryAfterStatePublicationFailure(t *testing.T) {
	f, store := durableFixture(t, true)
	other := testSubject
	other.AgentID = "another-agent"
	runIn(t, f, other, "printf peer > peer.txt")
	runIn(t, f, testSubject, "mkdir -p out && printf before > out/a.txt")
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	failed := 0
	f.fail = func(method, _ string, body []byte) int {
		if method == "PATCH" && bytes.Contains(body, []byte("restore-state")) && failed == 0 {
			failed++
			return 500
		}
		return 0
	}
	raw, _ := json.Marshal(workspace.Request{Argv: []string{"/bin/sh", "-c", "true"}})
	if _, err := f.cli.Execute(t.Context(), testSubject, workspaceDefinition(), raw, ""); err == nil || failed != 1 {
		t.Fatal("unrecorded restore served a command", err)
	}
	if state := restoreStateOf(f); state != "pending" {
		t.Fatal("restore state", state)
	}
	_, _, peer := durableNames(other)
	if out := runIn(t, f, testSubject, "cat out/a.txt .handoff/"+peer+"/peer.txt && printf after > out/b.txt"); out.Stdout != "beforepeer" {
		t.Fatal("retried restore lost files", out)
	}
	if state := restoreStateOf(f); state != "ready" {
		t.Fatal("retried restore marked", state)
	}
	saved := len(store.objects)
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(store.objects) <= saved {
		t.Fatal("work after a retried restore was not saved")
	}
	if out := runIn(t, f, testSubject, "cat out/a.txt out/b.txt"); out.Stdout != "beforeafter" {
		t.Fatal("work after a retried restore lost", out)
	}
	var metrics bytes.Buffer
	f.cli.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), `event="restore_failed"} 0`) {
		t.Fatal(metrics.String())
	}
}

// A durable pod that ended (evicted) is discarded without an archive attempt,
// so the last snapshot stays and the next pod restores it.
func TestDurableEndedPodKeepsTheSnapshot(t *testing.T) {
	f, store := durableFixture(t, false)
	runIn(t, f, testSubject, "printf kept > k.txt")
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	runIn(t, f, testSubject, "printf lost > lost.txt")
	before := map[string]string{}
	for name, body := range store.objects {
		before[name] = string(body)
	}
	setWorkspacePhase(f, "Failed")
	raw, _ := json.Marshal(workspace.Request{Argv: []string{"/bin/sh", "-c", "true"}})
	if _, err := f.cli.Execute(t.Context(), testSubject, workspaceDefinition(), raw, ""); err == nil {
		t.Fatal("ended pod served")
	}
	if len(store.objects) != len(before) {
		t.Fatal("ended pod changed the snapshot")
	}
	for name, body := range store.objects {
		if before[name] != string(body) {
			t.Fatal("ended pod overwrote the snapshot", name)
		}
	}
	if out := runIn(t, f, testSubject, "cat k.txt; test -e lost.txt && echo unexpected"); out.Stdout != "kept" {
		t.Fatal(out)
	}
}
