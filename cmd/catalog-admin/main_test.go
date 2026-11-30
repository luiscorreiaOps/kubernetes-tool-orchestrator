package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/storage"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func privateDir(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	if e := os.Chmod(directory, 0700); e != nil {
		t.Fatal(e)
	}
	return directory
}
func fixture(t *testing.T) (configuration, string) {
	t.Helper()
	directory := privateDir(t)
	files := privateDir(t)
	c := configuration{Directory: directory, KeyFile: filepath.Join(files, "key"), Tenant: "tenant", Object: "catalog.enc", SnapshotFile: filepath.Join(files, "snapshot.json"), OutputFile: filepath.Join(files, "restored.json")}
	if e := os.WriteFile(c.KeyFile, bytes.Repeat([]byte{3}, 32), 0600); e != nil {
		t.Fatal(e)
	}
	body, _ := json.Marshal(adapters.Snapshot{})
	if e := os.WriteFile(c.SnapshotFile, body, 0600); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(files, "config.json")
	writeConfig(t, path, c)
	return c, path
}
func writeConfig(t *testing.T, path string, c configuration) {
	t.Helper()
	body, _ := json.Marshal(c)
	if e := os.WriteFile(path, body, 0600); e != nil {
		t.Fatal(e)
	}
}

func TestBackupVerifyRestoreAndNoOverwrite(t *testing.T) {
	c, path := fixture(t)
	for _, command := range []string{"backup", "verify", "restore"} {
		if e := execute(t.Context(), []string{command, path}); e != nil {
			t.Fatal(command, e)
		}
	}
	encrypted, e := os.ReadFile(filepath.Join(c.Directory, c.Object))
	if e != nil || !bytes.HasPrefix(encrypted, []byte("TOC1")) || bytes.Contains(encrypted, []byte(`"tools"`)) {
		t.Fatal("backup not encrypted")
	}
	restored, e := os.ReadFile(c.OutputFile)
	var snapshot adapters.Snapshot
	if e != nil || json.Unmarshal(restored, &snapshot) != nil {
		t.Fatal("restore invalid")
	}
	info, _ := os.Stat(c.OutputFile)
	if info.Mode().Perm() != 0600 {
		t.Fatal("restore public")
	}
	for _, command := range []string{"backup", "restore"} {
		if e := execute(t.Context(), []string{command, path}); e == nil {
			t.Fatal("existing output overwritten")
		}
	}
	c.Tenant = "other"
	writeConfig(t, path, c)
	if e := execute(t.Context(), []string{"verify", path}); e == nil {
		t.Fatal("cross-tenant backup accepted")
	}
	c.Tenant = "tenant"
	writeConfig(t, path, c)
	encrypted[len(encrypted)-1] ^= 1
	if e := os.WriteFile(filepath.Join(c.Directory, c.Object), encrypted, 0600); e != nil {
		t.Fatal(e)
	}
	if e := execute(t.Context(), []string{"verify", path}); e == nil {
		t.Fatal("tampered backup accepted")
	}
}

func requireFailure(t *testing.T, message string, args ...string) {
	t.Helper()
	if e := execute(t.Context(), args); e == nil {
		t.Fatal(message)
	}
}

func TestConfigurationAndSnapshotFailures(t *testing.T) {
	c, path := fixture(t)
	for _, args := range [][]string{nil, {"unknown", path}, {"backup", "/does-not-exist"}} {
		requireFailure(t, "invalid arguments", args...)
	}
	for _, body := range []string{`{`, `{"unknown":true}`, `{"tenant":"a","tenant":"b"}`} {
		if e := os.WriteFile(path, []byte(body), 0600); e != nil {
			t.Fatal(e)
		}
		requireFailure(t, "invalid config", "backup", path)
	}
	for _, mutate := range []func(*configuration){func(c *configuration) { c.Object = "../escape.enc" }, func(c *configuration) { c.Directory = strings.Repeat("x", 4097) }, func(c *configuration) { c.KeyFile = "/missing" }, func(c *configuration) { c.Directory = "/missing" }, func(c *configuration) { c.SnapshotFile = "/missing" }, func(c *configuration) { c.Tenant = "" }, func(c *configuration) { c.OutputFile = "/missing/output.json" }} {
		variant := c
		mutate(&variant)
		writeConfig(t, path, variant)
		command := "backup"
		if variant.OutputFile != c.OutputFile {
			command = "restore"
		}
		requireFailure(t, "invalid administrative operation", command, path)
	}
	writeConfig(t, path, c)
	requireKeyAndSnapshotFailures(t, c, path)
	old := newLocalStore
	t.Cleanup(func() { newLocalStore = old })
	newLocalStore = func(string) (*storage.Local, error) { return nil, errors.New("volume failed") }
	requireFailure(t, "volume failure hidden", "verify", path)
}

func requireKeyAndSnapshotFailures(t *testing.T, c configuration, path string) {
	t.Helper()
	for _, key := range [][]byte{make([]byte, 31), make([]byte, 33)} {
		if e := os.WriteFile(c.KeyFile, key, 0600); e != nil {
			t.Fatal(e)
		}
		requireFailure(t, "invalid key length", "backup", path)
	}
	if e := os.WriteFile(c.KeyFile, make([]byte, 32), 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.Chmod(c.KeyFile, 0644); e != nil {
		t.Fatal(e)
	}
	requireFailure(t, "public key file", "backup", path)
	if e := os.Chmod(c.KeyFile, 0600); e != nil {
		t.Fatal(e)
	}
	for _, body := range []string{`{`, `{"unknown":true}`, `{"tools":[{"tenant_id":"other"}]}`} {
		if e := os.WriteFile(c.SnapshotFile, []byte(body), 0600); e != nil {
			t.Fatal(e)
		}
		requireFailure(t, "invalid snapshot", "backup", path)
	}
}

// must fails the test on an unexpected setup error.
func must(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}

// rejects fails the test when an operation that must fail succeeded.
func rejects(t *testing.T, e error, what string) {
	t.Helper()
	if e == nil {
		t.Fatal(what)
	}
}

func openError(directory string) error {
	_, _, e := openDirectory(directory)
	return e
}

func TestExclusiveWriterPrivateDirectoryAndPathErrors(t *testing.T) {
	directory := privateDir(t)
	root, lock, e := openDirectory(directory)
	must(t, e)
	rejects(t, openError(directory), "second writer accepted")
	_ = lock.Close()
	_ = root.Close()
	must(t, os.Chmod(directory, 0755))
	rejects(t, openError(directory), "public directory")
	must(t, os.Chmod(directory, 0700))
	must(t, os.Remove(filepath.Join(directory, ".catalog-admin.lock")))
	must(t, os.Mkdir(filepath.Join(directory, ".catalog-admin.lock"), 0700))
	rejects(t, openError(directory), "invalid lock")
	rejects(t, openError("/missing"), "missing directory")
}

func TestBoundedInputErrors(t *testing.T) {
	file := filepath.Join(privateDir(t), "input")
	must(t, os.WriteFile(file, []byte("too long"), 0600))
	_, e := boundedFile(file, 1, false)
	rejects(t, e, "excess input")
	_, e = boundedFile(filepath.Dir(file), 1024, false)
	rejects(t, e, "directory input")
	_, e = readLimited(strings.NewReader("excess"), 1)
	rejects(t, e, "excess reader")
	_, e = readLimited(errorReader{}, 1)
	rejects(t, e, "broken reader")
}

func TestOutputPathErrors(t *testing.T) {
	root, e := os.OpenRoot(privateDir(t))
	must(t, e)
	_ = root.Close()
	rejects(t, syncDirectory(root), "closed directory")
	rejects(t, restoreFile("/missing/output", []byte("x")), "missing output directory")
	old := openRestoreTemporary
	t.Cleanup(func() { openRestoreTemporary = old })
	openRestoreTemporary = func(*os.Root, string) (*os.File, error) { return nil, os.ErrPermission }
	rejects(t, restoreFile(filepath.Join(privateDir(t), "output"), []byte("x")), "unwritable output")
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, errors.New("read failed") }

type failedOutput struct {
	short                       bool
	writeErr, syncErr, closeErr error
}

func (f failedOutput) Write(b []byte) (int, error) {
	if f.short {
		return 0, nil
	}
	return len(b), f.writeErr
}
func (f failedOutput) Sync() error  { return f.syncErr }
func (f failedOutput) Close() error { return f.closeErr }
func TestPrivateOutputFailureStages(t *testing.T) {
	for _, file := range []failedOutput{{short: true}, {writeErr: io.ErrClosedPipe}, {syncErr: errors.New("sync")}, {closeErr: errors.New("close")}} {
		if e := writeFile(file, []byte("body")); e == nil {
			t.Fatal("failed output acknowledged")
		}
	}
	if e := writeFile(failedOutput{}, []byte("body")); e != nil {
		t.Fatal(e)
	}
}

func TestRestoreFailureCannotPublishPartialOutput(t *testing.T) {
	old := persistOutput
	t.Cleanup(func() { persistOutput = old })
	persistOutput = func(outputFile, []byte) error { return errors.New("storage failed") }
	directory := privateDir(t)
	path := filepath.Join(directory, "snapshot.json")
	if e := restoreFile(path, []byte("private snapshot")); e == nil {
		t.Fatal("partial output acknowledged")
	}
	entries, e := os.ReadDir(directory)
	if e != nil || len(entries) != 0 {
		t.Fatal("failed restore published or retained plaintext")
	}
	root, e := os.OpenRoot("/proc")
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = root.Close() }()
	if e := syncDirectory(root); e == nil {
		t.Fatal("unsupported directory sync accepted")
	}
}

func TestMainExitBehavior(t *testing.T) {
	oldExit, oldStderr, oldArgs := exitProcess, stderr, os.Args
	t.Cleanup(func() { exitProcess = oldExit; stderr = oldStderr; os.Args = oldArgs })
	code := 0
	exitProcess = func(value int) { code = value }
	var output bytes.Buffer
	stderr = &output
	os.Args = []string{"catalog-admin"}
	main()
	if code != 1 || !strings.Contains(output.String(), "catalog administration failed") {
		t.Fatal("failure not reported")
	}
	_, path := fixture(t)
	code = 0
	output.Reset()
	os.Args = []string{"catalog-admin", "backup", path}
	main()
	if code != 0 || output.Len() != 0 {
		t.Fatal("successful backup reported failure")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if e := execute(ctx, []string{"verify", path}); e == nil {
		t.Fatal("canceled operation accepted")
	}
}
