package storage

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"sync"
)

// Local uses a dedicated private directory and root-relative filesystem APIs.
// Directory access is exclusive to its operator. The backing volume must also
// have a hard byte quota; an application object count is not a filesystem quota.
type Local struct {
	root  *os.Root
	mu    sync.Mutex
	write func(*os.File, []byte) error
}

func NewLocal(directory string) (*Local, error) {
	root, e := os.OpenRoot(directory)
	if e != nil {
		return nil, fmt.Errorf("artifact directory unavailable")
	}
	info, e := root.Stat(".")
	if e != nil || info.Mode().Perm()&0077 != 0 {
		_ = root.Close()
		return nil, fmt.Errorf("artifact directory must exist with private permissions")
	}
	return &Local{root: root, write: func(file *os.File, body []byte) error { return writeAndSync(file, body) }}, nil
}
func (l *Local) Close() error { return l.root.Close() }

func (l *Local) Put(ctx context.Context, key string, body []byte) error {
	if e := checkWrite(ctx, key, body); e != nil {
		return e
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.capacity(key); e != nil {
		return e
	}
	temporary := ".pending-" + rand.Text()
	file, e := openTemporary(l.root, temporary)
	if e != nil {
		return fmt.Errorf("artifact temporary file unavailable")
	}
	defer func() { _ = l.root.Remove(temporary) }()
	if e = l.write(file, body); e != nil || ctx.Err() != nil {
		return fmt.Errorf("artifact write did not complete")
	}
	if e = l.root.Rename(temporary, key); e != nil {
		return fmt.Errorf("artifact publication failed")
	}
	return nil
}

type syncFile interface {
	Write([]byte) (int, error)
	Sync() error
	Close() error
}

func writeAndSync(file syncFile, body []byte) error {
	n, e := file.Write(body)
	if e == nil && n != len(body) {
		e = io.ErrShortWrite
	}
	if e == nil {
		e = file.Sync()
	}
	closeError := file.Close()
	if e != nil || closeError != nil {
		return fmt.Errorf("artifact file write failed")
	}
	return nil
}

// openTemporary and openDirectory are replaceable in tests: permission-based
// failures cannot be provoked when tests run as root.
var openTemporary = func(root *os.Root, name string) (*os.File, error) {
	return root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
}
var openDirectory = func(root *os.Root) (*os.File, error) { return root.Open(".") }

func (l *Local) capacity(key string) error {
	directory, e := openDirectory(l.root)
	if e != nil {
		return fmt.Errorf("artifact directory unavailable")
	}
	defer func() { _ = directory.Close() }()
	entries, e := directory.ReadDir(MaxObjects + 2)
	return checkCapacity(entries, e, key)
}

func checkCapacity(entries []os.DirEntry, e error, key string) error {
	if e != nil && e != io.EOF {
		return fmt.Errorf("artifact inventory unavailable")
	}
	for _, entry := range entries {
		if entry.Name() == key {
			return nil
		}
	}
	if len(entries) >= MaxObjects {
		return fmt.Errorf("artifact retention capacity reached")
	}
	return nil
}

func (l *Local) Get(ctx context.Context, key string) ([]byte, error) {
	if ctx.Err() != nil || !ValidKey(key) {
		return nil, fmt.Errorf("artifact read denied")
	}
	file, e := l.root.Open(key)
	if e != nil {
		return nil, fmt.Errorf("artifact unavailable")
	}
	defer func() { _ = file.Close() }()
	info, e := file.Stat()
	if e != nil || !info.Mode().IsRegular() || info.Size() > MaxObjectBytes {
		return nil, fmt.Errorf("artifact file outside envelope")
	}
	body, e := io.ReadAll(io.LimitReader(file, MaxObjectBytes+1))
	if e != nil || len(body) > MaxObjectBytes || ctx.Err() != nil {
		return nil, fmt.Errorf("artifact read did not complete")
	}
	return body, nil
}
