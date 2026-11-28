// Package inbox provides optional durable invocation receipts. It never stores
// runtime authorization or automatically replays a possibly dispatched effect.
package inbox

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"sync"
	"syscall"
)

const MaxRecords = 4096
const MaxRecordBytes = (128 << 10) + 8192
const MaxJournalBytes = 16 << 20

// pendingFile is the temporary name used while a record frame is written.
const pendingFile = ".pending"

var receiptID = regexp.MustCompile(`^[a-f0-9]{64}$`)

type Item struct {
	ID   string
	Body []byte
}

// Journal requires exclusive ownership by one coordinator. Implementing Put
// alone does not make a backend support distributed invocation claims.
type Journal interface {
	Load(context.Context) ([]Item, error)
	Put(context.Context, string, []byte) error
	Delete(context.Context, string) error
	Close() error
}

type FileJournal struct {
	mu      sync.Mutex
	root    *os.Root
	lock    *os.File
	aead    cipher.AEAD
	closed  bool
	syncDir func() error
	sizes   map[string]int
	bytes   int
}

func OpenFileJournal(directory string, key []byte) (*FileJournal, error) {
	if len(key) != 32 {
		return nil, fmt.Errorf("inbox requires a separate 32-byte encryption key")
	}
	root, e := os.OpenRoot(directory)
	if e != nil {
		return nil, fmt.Errorf("private inbox directory unavailable")
	}
	info, e := root.Stat(".")
	if e != nil || info.Mode().Perm()&0077 != 0 {
		_ = root.Close()
		return nil, fmt.Errorf("inbox directory must have private permissions")
	}
	lock, e := root.OpenFile(".writer-lock", os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		_ = root.Close()
		return nil, fmt.Errorf("inbox writer lock unavailable")
	}
	if e = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		_ = lock.Close()
		_ = root.Close()
		return nil, fmt.Errorf("inbox already has an active writer")
	}
	block, _ := aes.NewCipher(key)
	aead, _ := cipher.NewGCM(block)
	f := &FileJournal{root: root, lock: lock, aead: aead, sizes: map[string]int{}}
	f.syncDir = f.syncDirectory
	if e = root.Remove(pendingFile); e != nil && !errors.Is(e, os.ErrNotExist) {
		_ = f.Close()
		return nil, fmt.Errorf("inbox temporary record cleanup failed")
	}
	items, e := f.Load(context.Background())
	for _, item := range items {
		clear(item.Body)
	}
	if e != nil {
		_ = f.Close()
		return nil, e
	}
	return f, nil
}

func (f *FileJournal) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	f.aead = nil
	return errors.Join(f.lock.Close(), f.root.Close())
}

func (f *FileJournal) syncDirectory() error {
	directory, e := f.root.Open(".")
	if e != nil {
		return e
	}
	defer func() { _ = directory.Close() }()
	return directory.Sync()
}

func (f *FileJournal) Put(ctx context.Context, id string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || ctx.Err() != nil || !receiptID.MatchString(id) || len(body) == 0 || len(body) > MaxRecordBytes {
		return fmt.Errorf("inbox write outside envelope")
	}
	previous, exists := f.sizes[id]
	size := len(body) + f.aead.NonceSize() + f.aead.Overhead()
	if (!exists && len(f.sizes) >= MaxRecords) || f.bytes-previous+size > MaxJournalBytes {
		return fmt.Errorf("inbox storage capacity exceeded")
	}
	nonce := make([]byte, f.aead.NonceSize())
	_, _ = rand.Read(nonce)
	sealed := f.aead.Seal(nonce, nonce, body, []byte("invocation-v1:"+id))
	defer clear(sealed)
	file, e := f.root.OpenFile(pendingFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return fmt.Errorf("inbox temporary record unavailable")
	}
	defer func() { _ = file.Close() }()
	defer func() { _ = f.root.Remove(pendingFile) }()
	if e = writeFrame(file, sealed); e != nil || ctx.Err() != nil {
		return fmt.Errorf("inbox record was not committed")
	}
	if e = f.root.Rename(pendingFile, id+".enc"); e != nil {
		return fmt.Errorf("inbox record publication failed")
	}
	f.bytes += size - previous
	f.sizes[id] = size
	if e = f.syncDir(); e != nil {
		return fmt.Errorf("inbox directory synchronization failed")
	}
	return nil
}

type frameWriter interface {
	Write([]byte) (int, error)
	Sync() error
	Close() error
}

func writeFrame(file frameWriter, body []byte) error {
	n, e := file.Write(body)
	if e == nil && n != len(body) {
		e = io.ErrShortWrite
	}
	if e == nil {
		e = file.Sync()
	}
	return errors.Join(e, file.Close())
}

func (f *FileJournal) Load(ctx context.Context) ([]Item, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || ctx.Err() != nil {
		return nil, fmt.Errorf("inbox inventory unavailable")
	}
	directory, e := f.root.Open(".")
	if e != nil {
		return nil, fmt.Errorf("inbox directory unavailable")
	}
	defer func() { _ = directory.Close() }()
	entries, e := directory.ReadDir(MaxRecords + 3)
	if (e != nil && e != io.EOF) || len(entries) > MaxRecords+1 {
		return nil, fmt.Errorf("inbox record capacity exceeded")
	}
	items := make([]Item, 0, len(entries))
	bytes := 0
	sizes := map[string]int{}
	for _, entry := range entries {
		if entry.Name() == ".writer-lock" {
			continue
		}
		id := strings.TrimSuffix(entry.Name(), ".enc")
		if !receiptID.MatchString(id) || entry.Name() != id+".enc" || !entry.Type().IsRegular() {
			return nil, fmt.Errorf("unexpected inbox directory entry")
		}
		before := bytes
		body, e := f.readFrame(ctx, id, &bytes)
		if e != nil {
			return nil, e
		}
		items = append(items, Item{id, body})
		sizes[id] = bytes - before
	}
	f.sizes, f.bytes = sizes, bytes
	return items, nil
}

func (f *FileJournal) readFrame(ctx context.Context, id string, total *int) ([]byte, error) {
	file, e := f.root.Open(id + ".enc")
	if e != nil {
		return nil, fmt.Errorf("inbox record unavailable")
	}
	defer func() { _ = file.Close() }()
	info, e := file.Stat()
	maximum := MaxRecordBytes + f.aead.NonceSize() + f.aead.Overhead()
	if e != nil || !info.Mode().IsRegular() || info.Size() > int64(maximum) || int64(*total)+info.Size() > MaxJournalBytes {
		return nil, fmt.Errorf("inbox storage capacity exceeded")
	}
	sealed, e := io.ReadAll(io.LimitReader(file, int64(maximum)+1))
	if e != nil || len(sealed) < f.aead.NonceSize() || len(sealed) > maximum || ctx.Err() != nil {
		return nil, fmt.Errorf("inbox record read failed")
	}
	defer clear(sealed)
	*total += len(sealed)
	nonce := sealed[:f.aead.NonceSize()]
	body, e := f.aead.Open(nil, nonce, sealed[f.aead.NonceSize():], []byte("invocation-v1:"+id))
	if e != nil {
		return nil, fmt.Errorf("inbox record integrity failed")
	}
	return body, nil
}

func (f *FileJournal) Delete(ctx context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || ctx.Err() != nil || !receiptID.MatchString(id) {
		return fmt.Errorf("inbox deletion denied")
	}
	if e := f.root.Remove(id + ".enc"); e != nil && !errors.Is(e, os.ErrNotExist) {
		return fmt.Errorf("inbox record removal failed")
	}
	f.bytes -= f.sizes[id]
	delete(f.sizes, id)
	if e := f.syncDir(); e != nil {
		return fmt.Errorf("inbox deletion synchronization failed")
	}
	return nil
}
