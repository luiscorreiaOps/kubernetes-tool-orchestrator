package adapters

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/workspace"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

type workspaceTransport func(*http.Request) (*http.Response, error)

func (f workspaceTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func interceptWorkspace(f *workspaceFixture, intercept func(*http.Request) (*http.Response, bool)) {
	original := f.cli.Client.Transport
	if original == nil {
		original = http.DefaultTransport
	}
	f.cli.Client.Transport = workspaceTransport(func(r *http.Request) (*http.Response, error) {
		if response, handled := intercept(r); handled {
			return response, nil
		}
		return original.RoundTrip(r)
	})
}
func workspaceResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}
func runWorkspaceVersion(t *testing.T, f *workspaceFixture, version, script string) workspace.Result {
	t.Helper()
	return runWorkspaceSkill(t, f, "approved", version, script)
}
func runWorkspaceSkill(t *testing.T, f *workspaceFixture, skill, version, script string) workspace.Result {
	t.Helper()
	if _, ok := f.cli.Config.Skills[skill]; !ok {
		f.cli.Config.Skills[skill] = f.cli.Config.Skills["approved"]
	}
	d := workspaceDefinition()
	d.ID = "workspace-tool-" + skill
	d.RemoteName = skill
	d.Version = version
	raw, _ := json.Marshal(workspace.Request{Argv: []string{"/bin/sh", "-c", script}})
	out, err := f.cli.Execute(t.Context(), testSubject, d, raw, "")
	var result workspace.Result
	if err != nil || json.Unmarshal(out, &result) != nil {
		t.Fatal(err)
	}
	return result
}

func TestWorkspaceSnapshotsKeepIndependentSkillsAndFollowNewVersions(t *testing.T) {
	f, _ := durableFixture(t, false)
	// Two skills of one chat run at the same time and are reclaimed together.
	runWorkspaceSkill(t, f, "approved", "1", "printf a > unique-approved")
	runWorkspaceSkill(t, f, "second", "1", "printf b > unique-second")
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	// A new version of each skill still finds its own files, and only those.
	for skill, want := range map[string]string{"approved": "a", "second": "b"} {
		other := map[string]string{"approved": "second", "second": "approved"}[skill]
		out := runWorkspaceSkill(t, f, skill, "2", "cat unique-"+skill+" && test ! -e unique-"+other)
		if out.Stdout != want || out.ExitCode != 0 {
			t.Fatal("skill lost or mixed its snapshot", skill, out)
		}
	}
}

func TestDegradedRestoreCannotOverwriteRecoverableSnapshot(t *testing.T) {
	for _, brokenArchive := range []bool{false, true} {
		t.Run(strconv.FormatBool(brokenArchive), func(t *testing.T) {
			f, store := durableFixture(t, false)
			runIn(t, f, testSubject, "printf valuable > original")
			expireWorkspaces(f)
			if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			base, _, _ := workspaceDurableNames(testSubject, workspaceDefinition().RemoteName)
			key := base + "-m.enc"
			saved := append([]byte(nil), store.objects[key]...)
			if brokenArchive {
				// Valid authenticated object, invalid archive: extraction failure must
				// preserve the same provenance protection as a storage read failure.
				oldStore := f.cli.durable.store
				temporary := &memoryStore{objects: map[string][]byte{}}
				f.cli.durable.store = temporary
				var body bytes.Buffer
				compressed := gzip.NewWriter(&body)
				archive := tar.NewWriter(compressed)
				_ = archive.WriteHeader(&tar.Header{Name: "partial", Typeflag: tar.TypeReg, Mode: 0600, Size: 3})
				_, _ = archive.Write([]byte("cut"))
				_ = archive.WriteHeader(&tar.Header{Name: "../escape", Typeflag: tar.TypeReg, Mode: 0600, Size: 0})
				_ = archive.Close()
				_ = compressed.Close()
				_ = f.cli.durable.save(t.Context(), base, "", "", body.Bytes())
				f.cli.durable.store = oldStore
				for k, v := range temporary.objects {
					store.objects[k] = v
				}
			} else {
				f.cli.durable.store = failingGetStoreWithIndex{store, "unused"}
			}
			out := runIn(t, f, testSubject, "test -e original && printf FOUND || printf EMPTY")
			if out.Stdout != "EMPTY" {
				t.Fatal(out)
			}
			f.cli.durable.store = store
			// Restore the valid objects for the extraction case as an operator would;
			// a degraded pod must not publish over them during reclaim.
			store.objects[key] = saved
			expireWorkspaces(f)
			if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(saved, store.objects[key]) {
				t.Fatal("recoverable manifest replaced")
			}
			if out := runIn(t, f, testSubject, "cat original"); out.Stdout != "valuable" {
				t.Fatal("recovery failed", out)
			}
		})
	}
}

func TestReclaimRechecksRenewalUnderLockWithAndWithoutDurable(t *testing.T) {
	for _, durable := range []bool{false, true} {
		t.Run(strconv.FormatBool(durable), func(t *testing.T) {
			f := filesFixture(t)
			if durable {
				f, _ = durableFixture(t, false)
			}
			runIn(t, f, testSubject, "printf retained > file")
			expireWorkspaces(f)
			original := f.cli.Client.Transport
			if original == nil {
				original = http.DefaultTransport
			}
			renewed := false
			f.cli.Client.Transport = workspaceTransport(func(r *http.Request) (*http.Response, error) {
				response, err := original.RoundTrip(r)
				if !renewed && r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/pods") && r.URL.Query().Has("labelSelector") {
					f.mu.Lock()
					for path, obj := range f.objects {
						if strings.Contains(path, "/pods/") {
							metadata := obj["metadata"].(map[string]any)
							metadata["annotations"].(map[string]any)[workspaceIdle] = strconv.FormatInt(time.Now().Add(time.Hour).UnixMilli(), 10)
							metadata["resourceVersion"] = "99"
						}
					}
					f.mu.Unlock()
					renewed = true
				}
				return response, err
			})
			if n, err := f.cli.ReconcileOnce(t.Context()); err != nil || n != 0 || !renewed {
				t.Fatal(n, err, renewed)
			}
			if out := runIn(t, f, testSubject, "cat file"); out.Stdout != "retained" {
				t.Fatal(out)
			}
		})
	}
}

func TestRejectedWorkspaceCreationReleasesSlotsButUncertainCreationRetainsThem(t *testing.T) {
	for _, status := range []int{400, 403, 404, 422, 429, 500} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			f := filesFixture(t)
			interceptWorkspace(f, func(r *http.Request) (*http.Response, bool) {
				if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/pods") {
					return workspaceResponse(status, `{}`), true
				}
				return nil, false
			})
			for i := range 3 {
				s := testSubject
				s.SessionID = "chat-" + strconv.Itoa(i)
				_, err := f.cli.Execute(t.Context(), s, workspaceDefinition(), json.RawMessage(`{"argv":["/bin/sh","-c","true"]}`), "")
				if err == nil {
					t.Fatal("rejected pod executed")
				}
				if i == 2 && (orchestrator.Code(err) == "overloaded") != (status == 500) {
					t.Fatal("incorrect reservation retention", err)
				}
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			slots := 0
			for path := range f.objects {
				if strings.Contains(path, "/pods/") {
					t.Fatal("pod created")
				}
				if strings.Contains(path, "/leases/workspace-slot-") {
					slots++
				}
			}
			want := 0
			if status == 500 {
				want = 2
			}
			if slots != want {
				t.Fatal(slots, want)
			}
		})
	}
}

func TestChatWideSnapshotFromBeforeTheUpgradeIsRestored(t *testing.T) {
	f, store := durableFixture(t, false)
	// Build a chat-wide snapshot, as earlier releases saved, from a real archive.
	runWorkspaceSkill(t, f, "source", "1", "printf legacy > legacy-file")
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	scoped, _, _ := workspaceDurableNames(testSubject, "source")
	archive, err := f.cli.durable.load(t.Context(), scoped)
	if err != nil {
		t.Fatal(err)
	}
	legacy, index, agent := durableNames(testSubject)
	if err := f.cli.durable.save(t.Context(), legacy, index, agent, archive); err != nil {
		t.Fatal(err)
	}
	if out := runWorkspaceVersion(t, f, "1", "cat legacy-file"); out.Stdout != "legacy" {
		t.Fatal("pre-upgrade snapshot not restored", out)
	}
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Once the skill's own snapshot exists, the chat-wide one is not needed.
	delete(store.objects, legacy+"-m.enc")
	if out := runWorkspaceVersion(t, f, "1", "cat legacy-file"); out.Stdout != "legacy" {
		t.Fatal(out)
	}
}

func TestPodFromBeforeRestoreStatesKeepsSaving(t *testing.T) {
	f, store := durableFixture(t, false)
	runIn(t, f, testSubject, "printf kept > file")
	f.mu.Lock()
	for path, obj := range f.objects {
		if strings.Contains(path, "/pods/") {
			delete(obj["metadata"].(map[string]any)["annotations"].(map[string]any), workspaceRestoreState)
		}
	}
	f.mu.Unlock()
	if out := runIn(t, f, testSubject, "printf more >> file"); out.ExitCode != 0 {
		t.Fatal(out)
	}
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	base, _, _ := workspaceDurableNames(testSubject, workspaceDefinition().RemoteName)
	if _, ok := store.objects[base+"-m.enc"]; !ok {
		t.Fatal("pre-upgrade pod did not save its snapshot")
	}
	if out := runIn(t, f, testSubject, "cat file"); out.Stdout != "keptmore" {
		t.Fatal(out)
	}
}

func TestHandoffIndexKeepsLatestProfilePerAgent(t *testing.T) {
	f, _ := durableFixture(t, true)
	_, index, agent := durableNames(testSubject)
	for _, suffix := range []string{"a", "b"} {
		if err := f.cli.durable.remember(t.Context(), index, handoffEntry{Agent: agent, Base: "ws-" + strings.Repeat(suffix, 40), At: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	entries := f.cli.durable.entries(t.Context(), index)
	if len(entries) != 1 || entries[0].Base != "ws-"+strings.Repeat("b", 40) {
		t.Fatal("handoff index must preserve its one-entry-per-agent bound")
	}
}

func TestRestoreStateSurvivesPublicationFailure(t *testing.T) {
	f, _ := durableFixture(t, false)
	reject := true
	interceptWorkspace(f, func(r *http.Request) (*http.Response, bool) {
		if r.Method == "PATCH" {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if reject && bytes.Contains(body, []byte("restore-state")) {
				return workspaceResponse(403, `{}`), true
			}
		}
		return nil, false
	})
	raw := json.RawMessage(`{"argv":["/bin/sh","-c","printf completed"]}`)
	if _, err := f.cli.Execute(t.Context(), testSubject, workspaceDefinition(), raw, ""); err == nil {
		t.Fatal("unrecorded restore state accepted")
	}
	reject = false
	if out := runIn(t, f, testSubject, "printf completed"); out.Stdout != "completed" {
		t.Fatal("retry failed", out)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for path, obj := range f.objects {
		if strings.Contains(path, "/pods/") && obj["metadata"].(map[string]any)["annotations"].(map[string]any)[workspaceRestoreState] != "ready" {
			t.Fatal("restore provenance not persisted")
		}
	}
}

func TestReclaimSkipsChangedOrUnavailablePod(t *testing.T) {
	for _, mode := range []string{"read-error", "delete-conflict"} {
		t.Run(mode, func(t *testing.T) {
			f := filesFixture(t)
			runIn(t, f, testSubject, "printf retained > file")
			expireWorkspaces(f)
			changed := false
			interceptWorkspace(f, func(r *http.Request) (*http.Response, bool) {
				if strings.Contains(r.URL.Path, "/pods/") {
					if mode == "read-error" && r.Method == "GET" {
						return workspaceResponse(503, `{}`), true
					}
					if mode == "delete-conflict" && r.Method == "DELETE" {
						f.mu.Lock()
						f.objects[r.URL.Path]["metadata"].(map[string]any)["resourceVersion"] = "200"
						f.mu.Unlock()
						changed = true
					}
				}
				return nil, false
			})
			if n, err := f.cli.ReconcileOnce(t.Context()); err != nil || n != 0 {
				t.Fatal(n, err)
			}
			if mode == "delete-conflict" && !changed {
				t.Fatal("delete race not exercised")
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			pods := 0
			for path := range f.objects {
				if strings.Contains(path, "/pods/") {
					pods++
				}
			}
			if pods != 1 {
				t.Fatal("uncertain or changed pod deleted")
			}
		})
	}
}

func TestOversizedArchivePreservesLastSnapshot(t *testing.T) {
	f, store := durableFixture(t, false)
	runIn(t, f, testSubject, "printf old > original")
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	base, _, _ := workspaceDurableNames(testSubject, workspaceDefinition().RemoteName)
	saved := append([]byte(nil), store.objects[base+"-m.enc"]...)
	runIn(t, f, testSubject, "printf content-too-large > extra")
	f.cli.durable.limit = 4
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(saved, store.objects[base+"-m.enc"]) {
		t.Fatal("failed archive replaced manifest")
	}
}

func TestHandoffChoosesOneSnapshotPerAgentAcrossProfiles(t *testing.T) {
	f, _ := durableFixture(t, true)
	runWorkspaceVersion(t, f, "1", "printf a > shared-name")
	runWorkspaceVersion(t, f, "2", "printf b > shared-name")
	expireWorkspaces(f)
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, _, agent := durableNames(testSubject)
	reader := testSubject
	reader.AgentID = "handoff-reader"
	out := runIn(t, f, reader, "cat .handoff/"+agent+"/shared-name")
	if out.Stdout != "a" && out.Stdout != "b" {
		t.Fatal("handoff missing", out)
	}
	if f.cli.metrics.handoffs.Load() != 1 || f.cli.metrics.restoreFailed.Load() != 0 {
		t.Fatal("overlapping profile extraction attempted")
	}
}
