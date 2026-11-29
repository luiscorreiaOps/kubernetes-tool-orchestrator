package toolflags

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func private(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}
func publish(t *testing.T, dir, expected string, p Policy) Change {
	t.Helper()
	change, err := Apply(t.Context(), dir, Update{ExpectedRevision: expected, Reason: "release review", Policy: &p})
	if err != nil {
		t.Fatal(err)
	}
	return change
}
func writeJournalFixture(t *testing.T, dir string, j Journal) {
	t.Helper()
	raw, _ := json.Marshal(j)
	if err := os.WriteFile(filepath.Join(dir, journalName), raw, 0600); err != nil {
		t.Fatal(err)
	}
}
func TestJournalPublishConflictHistoryRollbackAndTombstones(t *testing.T) {
	dir := private(t)
	first := publish(t, dir, "initial", policy())
	if first.Sequence != 1 || !strings.HasPrefix(first.Actor, "uid:") {
		t.Fatal(first)
	}
	p := policy()
	p.EmergencyDisabled = true
	second := publish(t, dir, first.Revision, p)
	if _, err := Apply(t.Context(), dir, Update{ExpectedRevision: first.Revision, Reason: "stale", Policy: &p}); err == nil {
		t.Fatal("stale writer accepted")
	}
	restored, err := Apply(t.Context(), dir, Update{ExpectedRevision: second.Revision, Reason: "restore prior policy", RollbackRevision: first.Revision})
	if err != nil || restored.Revision == first.Revision || restored.Sequence != 3 || restored.Action != "rollback" || restored.Policy.EmergencyDisabled {
		t.Fatal(restored, err)
	}
	removed := publish(t, dir, restored.Revision, Policy{})
	if len(removed.Policy.Flags) != 1 || removed.Policy.Flags[0].Enabled {
		t.Fatal("removed flag lost disabled tombstone")
	}
	history, err := History(t.Context(), dir)
	if err != nil || len(history.History) != 4 {
		t.Fatal(history, err)
	}
	if _, err = Apply(t.Context(), dir, Update{ExpectedRevision: removed.Revision, Reason: "unknown rollback", RollbackRevision: "unknown"}); err == nil {
		t.Fatal("unknown rollback accepted")
	}
	newer := policy()
	newer.Flags = append(newer.Flags, Flag{TenantID: owner.TenantID, ToolID: "new", Enabled: true, Rules: newer.Flags[0].Rules})
	added := publish(t, dir, removed.Revision, newer)
	rollback, err := Apply(t.Context(), dir, Update{ExpectedRevision: added.Revision, Reason: "rollback keeps new disabled", RollbackRevision: first.Revision})
	if err != nil || len(rollback.Policy.Flags) != 2 || rollback.Policy.Flags[1].Enabled {
		t.Fatal(rollback, err)
	}
}
func TestJournalRetentionIsBoundedAndAnchored(t *testing.T) {
	dir := private(t)
	revision := "initial"
	for range MaxHistory + 3 {
		revision = publish(t, dir, revision, policy()).Revision
	}
	j, err := History(t.Context(), dir)
	if err != nil || len(j.History) != MaxHistory || j.PrunedRevision == "initial" || j.History[0].Sequence != 4 {
		t.Fatal(j, err)
	}
	// Near-maximum valid policies exercise byte-based retention before 32 records.
	p := policy()
	p.Flags[0].Rules[0].Actors = make([]string, MaxSelectorValues)
	for i := range p.Flags[0].Rules[0].Actors {
		p.Flags[0].Rules[0].Actors[i] = strings.Repeat("a", 120) + string(rune('a'+i))
	}
	for i := range 20 {
		f := p.Flags[0]
		f.ToolID = "tool-" + string(rune('a'+i))
		p.Flags = append(p.Flags, f)
	}
	if err = Validate(p); err != nil {
		t.Fatal(err)
	}
	for range MaxHistory + 1 {
		revision = publish(t, dir, revision, p).Revision
	}
	j, err = History(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(j)
	if len(raw) > MaxJournalBytes || len(j.History) >= MaxHistory {
		t.Fatal("journal byte retention not enforced", len(raw), len(j.History))
	}
}
func TestJournalRejectsInvalidInputCorruptionAndConcurrentWriter(t *testing.T) {
	dir := private(t)
	for _, raw := range []string{`{`, `{"a":1,"a":2}`, `{"unknown":true}`, `[]`, strings.Repeat(" ", MaxJournalBytes+1)} {
		var update Update
		if Decode([]byte(raw), &update) == nil {
			t.Fatal("invalid JSON accepted")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := History(ctx, dir); err == nil {
		t.Fatal("canceled history read")
	}
	if _, err := History(t.Context(), dir); err == nil {
		t.Fatal("absent history accepted")
	}
	for _, update := range []Update{{}, {ExpectedRevision: "initial", Reason: "reason"}, {ExpectedRevision: "initial", Reason: "reason", Policy: &Policy{}, RollbackRevision: "other"}, {ExpectedRevision: "initial", Policy: &Policy{}}, {ExpectedRevision: "initial", Reason: "reason", Policy: &Policy{Flags: []Flag{{}}}}} {
		if _, err := Apply(t.Context(), dir, update); err == nil {
			t.Fatal("invalid update accepted", update)
		}
	}
	if _, err := Apply(ctx, dir, Update{ExpectedRevision: "initial", Reason: "canceled", Policy: &Policy{}}); err == nil {
		t.Fatal("canceled update accepted")
	}
	first := publish(t, dir, "initial", policy())
	root, err := openRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	lock, err := root.OpenFile(".tool-flags.lock", os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if _, err = Apply(t.Context(), dir, Update{ExpectedRevision: first.Revision, Reason: "contending", Policy: &Policy{}}); err == nil {
		t.Fatal("concurrent writer accepted")
	}
	_ = lock.Close()
	original, err := History(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Journal){
		func(j *Journal) { j.History = nil }, func(j *Journal) { j.History = make([]Change, MaxHistory+1) }, func(j *Journal) { j.PrunedRevision = "" }, func(j *Journal) { j.History[0].Sequence = 0 },
		func(j *Journal) { j.History[0].Reason = "tampered" }, func(j *Journal) { j.History[0].At = time.Time{}; j.History[0].Revision = revisionOf(j.History[0]) },
		func(j *Journal) {
			j.History[0].Policy.Flags[0].ToolID = ""
			j.History[0].Revision = revisionOf(j.History[0])
		},
	} {
		raw, _ := json.Marshal(original)
		var j Journal
		_ = json.Unmarshal(raw, &j)
		change(&j)
		writeJournalFixture(t, dir, j)
		if _, err = History(t.Context(), dir); err == nil {
			t.Fatal("corrupt history accepted")
		}
		if _, err = Apply(t.Context(), dir, Update{ExpectedRevision: first.Revision, Reason: "corrupt", Policy: &Policy{}}); err == nil {
			t.Fatal("corrupt journal overwritten")
		}
	}
	writeJournalFixture(t, dir, original)
	original.History[0].Sequence = ^uint64(0)
	original.History[0].Revision = revisionOf(original.History[0])
	writeJournalFixture(t, dir, original)
	if _, err = Apply(t.Context(), dir, Update{ExpectedRevision: original.History[0].Revision, Reason: "overflow", Policy: &Policy{}}); err == nil {
		t.Fatal("revision overflow accepted")
	}
}
func TestFileSourceFailsClosedExpiresAndPropagatesAcrossReaders(t *testing.T) {
	dir := private(t)
	for _, args := range []struct {
		env string
		ttl time.Duration
	}{{"", time.Second}, {"development", 0}, {"development", 2 * time.Second}} {
		if _, err := NewFileSource(dir, args.env, args.ttl); err == nil {
			t.Fatal(args)
		}
	}
	a, err := NewFileSource(dir, "development", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := NewFileSource(dir, "development", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	now := time.Now()
	a.now = func() time.Time { return now }
	b.now = a.now
	if _, err = a.EvaluateTool(t.Context(), owner, entry); err == nil {
		t.Fatal("cold start without snapshot allowed")
	}
	first := publish(t, dir, "initial", policy())
	for _, reader := range []*FileSource{a, b} {
		decision, err := reader.EvaluateTool(t.Context(), owner, entry)
		if err != nil || !decision.Allowed || decision.Revision != first.Revision {
			t.Fatal(decision, err)
		}
	}
	p := policy()
	p.EmergencyDisabled = true
	second := publish(t, dir, first.Revision, p)
	before, err := a.EvaluateTool(t.Context(), owner, entry)
	if err != nil || !before.Allowed || before.ExpiresAt != now.Add(time.Second) {
		t.Fatal(before, err)
	}
	now = now.Add(time.Second)
	for _, reader := range []*FileSource{a, b} {
		decision, err := reader.EvaluateTool(t.Context(), owner, entry)
		if err != nil || decision.Allowed || decision.Revision != second.Revision {
			t.Fatal(decision, err)
		}
	}
	if err = os.Remove(filepath.Join(dir, journalName)); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if _, err = a.EvaluateTool(t.Context(), owner, entry); err == nil {
		t.Fatal("unavailable expired snapshot reused")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, args := range []struct {
		ctx context.Context
		s   orchestrator.Subject
		e   orchestrator.Entry
	}{{ctx, owner, entry}, {t.Context(), orchestrator.Subject{}, entry}, {t.Context(), owner, orchestrator.Entry{}}} {
		if _, err = a.EvaluateTool(args.ctx, args.s, args.e); err == nil {
			t.Fatal("invalid flag context accepted")
		}
	}
	publish(t, dir, "initial", policy())
	// A load whose work outlasts the refresh budget must not mint a fresh lease.
	ticks := 0
	a.now = func() time.Time { ticks++; return now.Add(time.Duration(ticks) * time.Second) }
	if _, err = a.EvaluateTool(t.Context(), owner, entry); err == nil {
		t.Fatal("expired load accepted")
	}
	a.Close()
	if _, err = a.EvaluateTool(t.Context(), owner, entry); err == nil {
		t.Fatal("closed source accepted")
	}
}
func TestSourceConcurrentReadersSeeOneImmutableRevision(t *testing.T) {
	dir := private(t)
	publish(t, dir, "initial", policy())
	source, err := NewFileSource(dir, "development", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	var group sync.WaitGroup
	for range 16 {
		group.Go(func() {
			for range 20 {
				if decision, err := source.EvaluateTool(t.Context(), owner, entry); err != nil || !decision.Allowed {
					t.Error(decision, err)
				}
			}
		})
	}
	group.Wait()
}

// The injectable file operations let tests exercise fsync/rename/short-write
// failures even when the suite runs with privileges that bypass Unix DAC.
type faultFile struct{ writeErr, syncErr, closeErr, short bool }

func (f faultFile) Write(b []byte) (int, error) {
	if f.writeErr {
		return 0, errors.New("private write")
	}
	if f.short {
		return len(b) - 1, nil
	}
	return len(b), nil
}
func (f faultFile) Sync() error {
	if f.syncErr {
		return errors.New("private sync")
	}
	return nil
}
func (f faultFile) Close() error {
	if f.closeErr {
		return errors.New("private close")
	}
	return nil
}
func TestJournalIOAndPrivateBoundaryFailures(t *testing.T) {
	for _, dir := range []string{"", strings.Repeat("x", 4097), filepath.Join(t.TempDir(), "absent")} {
		if _, err := openRoot(dir); err == nil {
			t.Fatal(dir)
		}
		if _, err := History(t.Context(), dir); err == nil {
			t.Fatal(dir)
		}
		if _, err := NewFileSource(dir, "development", time.Second); err == nil {
			t.Fatal(dir)
		}
	}
	dir := private(t)
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := openRoot(dir); err == nil {
		t.Fatal("public directory accepted")
	}
	if _, err := Apply(t.Context(), dir, Update{ExpectedRevision: "initial", Reason: "public", Policy: &Policy{}}); err == nil {
		t.Fatal("public admin directory accepted")
	}
	_ = os.Chmod(dir, 0700)
	root, err := openRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	first := publish(t, dir, "initial", policy())
	_ = os.Chmod(filepath.Join(dir, journalName), 0644)
	if _, err := readJournal(root); err == nil {
		t.Fatal("public history accepted")
	}
	_ = os.Chmod(filepath.Join(dir, journalName), 0600)
	originalRead := readJournalFile
	defer func() { readJournalFile = originalRead }()
	readJournalFile = func(*os.File) ([]byte, error) { return nil, errors.New("private read") }
	if _, err := readJournal(root); err == nil {
		t.Fatal("read error ignored")
	}
	readJournalFile = func(*os.File) ([]byte, error) { return []byte(`{`), nil }
	if _, err := readJournal(root); err == nil {
		t.Fatal("invalid JSON accepted")
	}
	readJournalFile = originalRead
	if err = os.Mkdir(filepath.Join(dir, ".tool-flags.lock-invalid"), 0700); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(filepath.Join(dir, ".tool-flags.lock"))
	if err = os.Mkdir(filepath.Join(dir, ".tool-flags.lock"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err = Apply(t.Context(), dir, Update{ExpectedRevision: first.Revision, Reason: "bad lock", Policy: &Policy{}}); err == nil {
		t.Fatal("directory lock accepted")
	}
	_ = os.Remove(filepath.Join(dir, ".tool-flags.lock"))
	originalCreate, originalSync, originalRename := createTemporary, syncRoot, renameJournal
	defer func() { createTemporary = originalCreate; syncRoot = originalSync; renameJournal = originalRename }()
	createTemporary = func(*os.Root, string) (commitFile, error) { return nil, errors.New("private create") }
	if _, err = Apply(t.Context(), dir, Update{ExpectedRevision: first.Revision, Reason: "failure", Policy: &Policy{}}); err == nil {
		t.Fatal("create failure ignored")
	}
	for _, file := range []faultFile{{writeErr: true}, {short: true}, {syncErr: true}, {closeErr: true}} {
		createTemporary = func(*os.Root, string) (commitFile, error) { return file, nil }
		if err = publishJournal(t.Context(), root, []byte(`{}`)); err == nil {
			t.Fatal("file failure ignored", file)
		}
	}
	createTemporary = originalCreate
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = publishJournal(ctx, root, []byte(`{}`)); err == nil {
		t.Fatal("canceled commit accepted")
	}
	renameJournal = func(*os.Root, string) error { return errors.New("private rename") }
	if err = publishJournal(t.Context(), root, []byte(`{}`)); err == nil {
		t.Fatal("rename failure ignored")
	}
	renameJournal = originalRename
	syncRoot = func(*os.Root) error { return errors.New("private directory sync") }
	if err = publishJournal(t.Context(), root, []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "uncertain") {
		t.Fatal(err)
	}
	syncRoot = originalSync
	_ = root.Close()
	if syncRoot(root) == nil {
		t.Fatal("closed directory sync succeeded")
	}
}
