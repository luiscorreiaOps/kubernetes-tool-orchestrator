// Command catalog-admin exports and restores encrypted KTO catalog backups.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/backup"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/storage"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"syscall"
	"time"
)

type configuration struct {
	Directory    string `json:"directory"`
	KeyFile      string `json:"key_file"`
	Tenant       string `json:"tenant"`
	Object       string `json:"object"`
	SnapshotFile string `json:"snapshot_file,omitempty"`
	OutputFile   string `json:"output_file,omitempty"`
}

var newLocalStore = storage.NewLocal
var persistOutput = writeFile

func boundedFile(path string, maximum int, private bool) ([]byte, error) {
	file, e := os.Open(path)
	if e != nil {
		return nil, fmt.Errorf("administrative input unavailable")
	}
	defer func() { _ = file.Close() }()
	info, e := file.Stat()
	if e != nil || !info.Mode().IsRegular() || info.Size() > int64(maximum) || (private && info.Mode().Perm()&0077 != 0) {
		return nil, fmt.Errorf("administrative input outside envelope")
	}
	return readLimited(file, maximum)
}

func readLimited(reader io.Reader, maximum int) ([]byte, error) {
	body, e := io.ReadAll(io.LimitReader(reader, int64(maximum)+1))
	if e != nil || len(body) > maximum {
		return nil, fmt.Errorf("administrative input read failed")
	}
	return body, nil
}

func document(body []byte, maximum int, output any) error {
	if _, e := jsonlimit.Decode(body, jsonlimit.Limits{Bytes: maximum, Depth: 40, Nodes: 131072, Collection: 8192, NumberBytes: 128, Exponent: 1024}); e != nil {
		return fmt.Errorf("administrative JSON outside envelope")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(output) != nil {
		return fmt.Errorf("administrative JSON invalid")
	}
	return nil
}

func openDirectory(path string) (*os.Root, *os.File, error) {
	root, e := os.OpenRoot(path)
	if e != nil {
		return nil, nil, fmt.Errorf("backup directory unavailable")
	}
	info, e := root.Stat(".")
	if e != nil || info.Mode().Perm()&0077 != 0 {
		_ = root.Close()
		return nil, nil, fmt.Errorf("backup directory must have private permissions")
	}
	lock, e := root.OpenFile(".catalog-admin.lock", os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		_ = root.Close()
		return nil, nil, fmt.Errorf("backup writer lock unavailable")
	}
	if e = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		_ = lock.Close()
		_ = root.Close()
		return nil, nil, fmt.Errorf("backup directory already has a writer")
	}
	return root, lock, nil
}

func syncDirectory(root *os.Root) error {
	file, e := root.Open(".")
	if e != nil {
		return fmt.Errorf("backup directory unavailable")
	}
	defer func() { _ = file.Close() }()
	if file.Sync() != nil {
		return fmt.Errorf("backup directory synchronization failed")
	}
	return nil
}

// openRestoreTemporary is replaceable in tests: permission-based failures cannot
// be provoked when tests run as root.
var openRestoreTemporary = func(root *os.Root, name string) (*os.File, error) {
	return root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
}

func restoreFile(path string, body []byte) error {
	root, e := os.OpenRoot(filepath.Dir(path))
	if e != nil {
		return fmt.Errorf("restore directory unavailable")
	}
	defer func() { _ = root.Close() }()
	temporary := ".restore-" + rand.Text()
	file, e := openRestoreTemporary(root, temporary)
	if e != nil {
		return fmt.Errorf("restore temporary output unavailable")
	}
	defer func() { _ = file.Close() }()
	defer func() { _ = root.Remove(temporary) }()
	if e = persistOutput(file, body); e != nil {
		return e
	}
	if e = root.Link(temporary, filepath.Base(path)); e != nil {
		return fmt.Errorf("restore output exists or publication failed")
	}
	return syncDirectory(root)
}

type outputFile interface {
	Write([]byte) (int, error)
	Sync() error
	Close() error
}

func writeFile(file outputFile, body []byte) error {
	n, e := file.Write(body)
	if e == nil && n != len(body) {
		e = io.ErrShortWrite
	}
	if e == nil {
		e = file.Sync()
	}
	closed := file.Close()
	if e != nil || closed != nil {
		return fmt.Errorf("private output was not committed")
	}
	return nil
}

func execute(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "flags" {
		return executeFlags(ctx, args[1:], os.Stdout)
	}
	if len(args) > 0 && args[0] == "contract-check" {
		return executeContractCheck(ctx, args[1:], os.Stdout)
	}
	if len(args) != 2 || (args[0] != "backup" && args[0] != "restore" && args[0] != "verify") {
		return fmt.Errorf("usage: catalog-admin backup|restore|verify CONFIG.json")
	}
	c, e := loadConfiguration(args[1])
	if e != nil {
		return e
	}
	key, e := boundedFile(c.KeyFile, 32, true)
	if e != nil {
		return e
	}
	defer clear(key)
	if len(key) != 32 {
		return fmt.Errorf("backup key must contain exactly 32 bytes")
	}
	root, lock, e := openDirectory(c.Directory)
	if e != nil {
		return e
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = lock.Close() }()
	store, e := newLocalStore(c.Directory)
	if e != nil {
		return e
	}
	defer func() { _ = store.Close() }()
	// The store is non-nil and key/tenant preconditions were checked above.
	catalog, _ := backup.New(store, key, c.Tenant)
	defer catalog.Close()
	if args[0] == "backup" {
		return writeBackup(ctx, root, catalog, c)
	}
	return readBackup(ctx, catalog, c, args[0] == "verify")
}

// loadConfiguration reads, decodes, and validates the administrative
// configuration file, clearing the raw body before returning.
func loadConfiguration(path string) (configuration, error) {
	var c configuration
	body, e := boundedFile(path, 16<<10, false)
	if e != nil {
		return c, e
	}
	defer clear(body)
	if e = document(body, 16<<10, &c); e != nil {
		return c, e
	}
	if len(c.Directory) > 4096 || len(c.KeyFile) > 4096 || len(c.SnapshotFile) > 4096 || len(c.OutputFile) > 4096 || !storage.ValidKey(c.Object) || !orchestrator.ValidText(c.Tenant, orchestrator.MaxIdentifierBytes) {
		return c, fmt.Errorf("invalid administrative configuration")
	}
	return c, nil
}

func writeBackup(ctx context.Context, root *os.Root, catalog *backup.Catalog, c configuration) error {
	if _, e := root.Stat(c.Object); e == nil || !errors.Is(e, os.ErrNotExist) {
		return fmt.Errorf("backup object exists or is unavailable")
	}
	plain, e := boundedFile(c.SnapshotFile, orchestrator.MaxConfigBytes, true)
	if e != nil {
		return e
	}
	defer clear(plain)
	var snapshot adapters.Snapshot
	if e = document(plain, orchestrator.MaxConfigBytes, &snapshot); e != nil {
		return e
	}
	if e = catalog.Write(ctx, c.Object, snapshot); e != nil {
		return e
	}
	return syncDirectory(root)
}

// readBackup decrypts the object and, unless only verifying, restores it to
// the configured output file.
func readBackup(ctx context.Context, catalog *backup.Catalog, c configuration, verifyOnly bool) error {
	snapshot, e := catalog.Read(ctx, c.Object)
	if e != nil {
		return e
	}
	if verifyOnly {
		return nil
	}
	plain, _ := json.MarshalIndent(snapshot, "", "  ")
	defer clear(plain)
	return restoreFile(c.OutputFile, plain)
}

var exitProcess = os.Exit
var stderr io.Writer = os.Stderr

func main() {
	previousMemory := debug.SetMemoryLimit(128 << 20)
	defer debug.SetMemoryLimit(previousMemory)
	previousThreads := debug.SetMaxThreads(64)
	defer debug.SetMaxThreads(previousThreads)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if e := execute(ctx, os.Args[1:]); e != nil {
		_, _ = fmt.Fprintln(stderr, "catalog administration failed:", e)
		exitProcess(1)
	}
}
