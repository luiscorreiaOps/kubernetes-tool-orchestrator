package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestInboxInitializationPreservesPrivateExistingRecords(t *testing.T) {
	parent := t.TempDir()
	if err := initializeInbox(parent); err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(parent, "inbox")
	info, err := os.Stat(directory)
	if err != nil || info.Mode().Perm() != 0700 {
		t.Fatal("directory is not private", info, err)
	}
	record := filepath.Join(directory, "retained.enc")
	if err = os.WriteFile(record, []byte("existing encrypted record"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = initializeInbox(parent); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(record)
	if err != nil || string(content) != "existing encrypted record" {
		t.Fatal("initialization changed an existing record", err)
	}
}

func TestInboxInitializationRejectsUnsafeFilesystem(t *testing.T) {
	if err := initializeInbox(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("missing volume accepted")
	}
	old := createInboxDirectory
	t.Cleanup(func() { createInboxDirectory = old })
	for _, kind := range []string{"file", "public-directory", "symlink", "unwritable"} {
		t.Run(kind, func(t *testing.T) {
			parent := t.TempDir()
			child := filepath.Join(parent, "inbox")
			var err error
			switch kind {
			case "file":
				err = os.WriteFile(child, nil, 0600)
			case "public-directory":
				err = os.Mkdir(child, 0755)
			case "symlink":
				err = os.Symlink(t.TempDir(), child)
			case "unwritable":
				createInboxDirectory = func(*os.Root) error { return os.ErrPermission }
				t.Cleanup(func() { createInboxDirectory = old })
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = initializeInbox(parent); err == nil {
				t.Fatal("unsafe filesystem accepted", kind)
			}
		})
	}
}

func TestInboxInitializationReportsSynchronizationFailure(t *testing.T) {
	old := inboxDirectorySync
	t.Cleanup(func() { inboxDirectorySync = old })
	inboxDirectorySync = func(*os.Root) error { return errors.New("injected storage failure") }
	if err := initializeInbox(t.TempDir()); err == nil {
		t.Fatal("unsynchronized initialization acknowledged")
	}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_ = root.Close()
	if err = syncInboxParent(root); err == nil {
		t.Fatal("closed volume accepted")
	}
}

func TestRunInboxInitializationUsesFixedCommand(t *testing.T) {
	old := prepareInbox
	t.Cleanup(func() { prepareInbox = old })
	parent := t.TempDir()
	prepareInbox = func(path string) error {
		if path != "/var/lib/tool-orchestrator" {
			t.Fatal("initializer mount point is not fixed")
		}
		return initializeInbox(parent)
	}
	if err := run(t.Context(), []string{"--initialize-inbox"}); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"--initialize-inbox", "/model-selected-path"}); err == nil {
		t.Fatal("initialization accepted a caller-selected path")
	}
}
