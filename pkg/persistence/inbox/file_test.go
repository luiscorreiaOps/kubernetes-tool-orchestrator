package inbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fileFixture(t *testing.T) (*FileJournal, string, []byte) {
	t.Helper()
	directory := t.TempDir()
	if e := os.Chmod(directory, 0700); e != nil {
		t.Fatal(e)
	}
	key := bytes.Repeat([]byte{7}, 32)
	f, e := OpenFileJournal(directory, key)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f, directory, key
}

func TestFileEncryptionDurabilityAndExclusiveWriter(t *testing.T) {
	f, directory, key := fileFixture(t)
	id := strings.Repeat("a", 64)
	body := []byte(`{"sensitive":"synthetic-private-content"}`)
	if e := f.Put(t.Context(), id, body); e != nil {
		t.Fatal(e)
	}
	stored, e := os.ReadFile(filepath.Join(directory, id+".enc"))
	if e != nil || bytes.Contains(stored, body) || bytes.Contains(stored, []byte("synthetic-private-content")) {
		t.Fatal("unencrypted record")
	}
	info, e := os.Stat(filepath.Join(directory, id+".enc"))
	if e != nil || info.Mode().Perm() != 0600 {
		t.Fatal("unsafe record permissions")
	}
	if _, e := OpenFileJournal(directory, key); e == nil {
		t.Fatal("second writer accepted")
	}
	items, e := f.Load(t.Context())
	if e != nil || len(items) != 1 || !bytes.Equal(items[0].Body, body) {
		t.Fatal(items, e)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	reopened, e := OpenFileJournal(directory, key)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = reopened.Close() }()
	items, e = reopened.Load(t.Context())
	if e != nil || len(items) != 1 {
		t.Fatal("receipt not recovered", e)
	}
	if e = reopened.Delete(t.Context(), id); e != nil {
		t.Fatal(e)
	}
	if e = reopened.Delete(t.Context(), id); e != nil {
		t.Fatal(e)
	}
}

func TestCorruptForeignAndOversizedFramesFailClosed(t *testing.T) {
	for _, kind := range []string{"corrupt", "short", "wrong-id", "unknown-file", "symlink", "oversized", "total"} {
		t.Run(kind, func(t *testing.T) {
			f, directory, key := fileFixture(t)
			id := strings.Repeat("b", 64)
			if e := f.Put(t.Context(), id, []byte(`{"ok":true}`)); e != nil {
				t.Fatal(e)
			}
			damageInventory(t, kind, directory, filepath.Join(directory, id+".enc"))
			if _, e := f.Load(t.Context()); e == nil {
				t.Fatal("invalid inventory accepted", kind)
			}
			_ = f.Close()
			if _, e := OpenFileJournal(directory, key); e == nil {
				t.Fatal("invalid inventory recovered", kind)
			}
		})
	}
}

// inventoryDamage corrupts the journal directory in one named way.
var inventoryDamage = map[string]func(directory, path string) error{
	"corrupt": func(_, path string) error {
		body, _ := os.ReadFile(path)
		body[len(body)-1] ^= 1
		return os.WriteFile(path, body, 0600)
	},
	"short": func(_, path string) error { return os.WriteFile(path, []byte("short"), 0600) },
	"wrong-id": func(directory, path string) error {
		return os.Rename(path, filepath.Join(directory, strings.Repeat("c", 64)+".enc"))
	},
	"unknown-file": func(directory, _ string) error {
		return os.WriteFile(filepath.Join(directory, "unknown"), []byte("x"), 0600)
	},
	"symlink": func(directory, _ string) error {
		return os.Symlink("/etc/passwd", filepath.Join(directory, strings.Repeat("c", 64)+".enc"))
	},
	"oversized": func(_, path string) error { return os.Truncate(path, MaxRecordBytes+100) },
	"total": func(directory, _ string) error {
		for i := range 130 {
			if e := createSized(filepath.Join(directory, fmt.Sprintf("%064x.enc", i)), MaxRecordBytes); e != nil {
				return e
			}
		}
		return nil
	},
}

func createSized(path string, size int64) error {
	file, e := os.Create(path)
	if e != nil {
		return e
	}
	defer func() { _ = file.Close() }()
	return file.Truncate(size)
}

// damageInventory corrupts the journal directory in the way named by kind.
func damageInventory(t *testing.T, kind, directory, path string) {
	t.Helper()
	if damage := inventoryDamage[kind]; damage != nil {
		if e := damage(directory, path); e != nil {
			t.Fatal(e)
		}
	}
}

func TestFileConfigurationAndIOFailures(t *testing.T) {
	if _, e := OpenFileJournal("/does-not-exist", make([]byte, 31)); e == nil {
		t.Fatal("short key")
	}
	if _, e := OpenFileJournal("/does-not-exist", make([]byte, 32)); e == nil {
		t.Fatal("missing directory")
	}
	directory := t.TempDir()
	if e := os.Chmod(directory, 0755); e != nil {
		t.Fatal(e)
	}
	if _, e := OpenFileJournal(directory, make([]byte, 32)); e == nil {
		t.Fatal("public directory")
	}
	if e := os.Chmod(directory, 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.Mkdir(filepath.Join(directory, ".writer-lock"), 0700); e != nil {
		t.Fatal(e)
	}
	if _, e := OpenFileJournal(directory, make([]byte, 32)); e == nil {
		t.Fatal("invalid writer lock")
	}
	if e := os.Remove(filepath.Join(directory, ".writer-lock")); e != nil {
		t.Fatal(e)
	}
	if e := os.Mkdir(filepath.Join(directory, ".pending"), 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(directory, ".pending/x"), []byte("x"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e := OpenFileJournal(directory, make([]byte, 32)); e == nil {
		t.Fatal("unremovable temporary record")
	}
	f, directory, _ := fileFixture(t)
	id := strings.Repeat("d", 64)
	requireInvalidFileOperationsRejected(t, f, id)
	requireDirectoryCollisionsRejected(t, f, directory, id)
	requireSyncAndLimitFailures(t, f, id)
	requireClosedJournalFailures(t, f, id)
}

func requireInvalidFileOperationsRejected(t *testing.T, f *FileJournal, id string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, input := range []struct {
		ctx  context.Context
		id   string
		body []byte
	}{{ctx, id, []byte("x")}, {t.Context(), "../outside", []byte("x")}, {t.Context(), id, nil}, {t.Context(), id, make([]byte, MaxRecordBytes+1)}} {
		if e := f.Put(input.ctx, input.id, input.body); e == nil {
			t.Fatal("invalid write accepted")
		}
	}
	if _, e := f.Load(ctx); e == nil {
		t.Fatal("canceled read accepted")
	}
	if e := f.Delete(ctx, id); e == nil {
		t.Fatal("canceled delete")
	}
	if e := f.Delete(t.Context(), "../outside"); e == nil {
		t.Fatal("unsafe delete")
	}
}

func requireDirectoryCollisionsRejected(t *testing.T, f *FileJournal, directory, id string) {
	t.Helper()
	if e := os.WriteFile(filepath.Join(directory, ".pending"), []byte("occupied"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := f.Put(t.Context(), id, []byte("x")); e == nil {
		t.Fatal("temporary collision")
	}
	if e := os.Remove(filepath.Join(directory, ".pending")); e != nil {
		t.Fatal(e)
	}
	if e := os.Mkdir(filepath.Join(directory, id+".enc"), 0700); e != nil {
		t.Fatal(e)
	}
	if e := f.Put(t.Context(), id, []byte("x")); e == nil {
		t.Fatal("rename collision")
	}
	if e := os.WriteFile(filepath.Join(directory, id+".enc/x"), []byte("x"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := f.Delete(t.Context(), id); e == nil {
		t.Fatal("directory deletion accepted")
	}
	if e := os.Remove(filepath.Join(directory, id+".enc/x")); e != nil {
		t.Fatal(e)
	}
	if e := os.Remove(filepath.Join(directory, id+".enc")); e != nil {
		t.Fatal(e)
	}
}

func requireSyncAndLimitFailures(t *testing.T, f *FileJournal, id string) {
	t.Helper()
	original := f.syncDir
	f.syncDir = func() error { return errors.New("disk sync failed") }
	if e := f.Put(t.Context(), id, []byte("x")); e == nil {
		t.Fatal("unsynced write accepted")
	}
	if e := f.Delete(t.Context(), id); e == nil {
		t.Fatal("unsynced delete accepted")
	}
	f.syncDir = original
	f.bytes = MaxJournalBytes
	if e := f.Put(t.Context(), id, []byte("x")); e == nil {
		t.Fatal("byte limit bypassed")
	}
	f.bytes = 0
	for i := range MaxRecords {
		f.sizes[fmt.Sprintf("%064x", i)] = 1
	}
	if e := f.Put(t.Context(), strings.Repeat("e", 64), []byte("x")); e == nil {
		t.Fatal("count limit bypassed")
	}
	clear(f.sizes)
}

func requireClosedJournalFailures(t *testing.T, f *FileJournal, id string) {
	t.Helper()
	_ = f.root.Close()
	if e := f.Put(t.Context(), id, []byte("x")); e == nil {
		t.Fatal("closed directory write")
	}
	if _, e := f.Load(t.Context()); e == nil {
		t.Fatal("closed directory read")
	}
	if e := f.syncDirectory(); e == nil {
		t.Fatal("closed directory sync")
	}
	total := 0
	if _, e := f.readFrame(t.Context(), id, &total); e == nil {
		t.Fatal("missing record")
	}
	_ = f.Close()
	if e := f.Put(t.Context(), id, []byte("x")); e == nil {
		t.Fatal("closed write")
	}
	if _, e := f.Load(t.Context()); e == nil {
		t.Fatal("closed read")
	}
	if e := f.Delete(t.Context(), id); e == nil {
		t.Fatal("closed deletion")
	}
}

type badFrame struct {
	short                       bool
	writeErr, syncErr, closeErr error
}

func (f badFrame) Write(b []byte) (int, error) {
	if f.short {
		return 0, nil
	}
	return len(b), f.writeErr
}
func (f badFrame) Sync() error  { return f.syncErr }
func (f badFrame) Close() error { return f.closeErr }
func TestFrameWriteFailureStages(t *testing.T) {
	for _, frame := range []badFrame{{short: true}, {writeErr: io.ErrClosedPipe}, {syncErr: errors.New("sync")}, {closeErr: errors.New("close")}} {
		if e := writeFrame(frame, []byte("body")); e == nil {
			t.Fatal("failed frame accepted")
		}
	}
	if e := writeFrame(badFrame{}, []byte("body")); e != nil {
		t.Fatal(e)
	}
}
