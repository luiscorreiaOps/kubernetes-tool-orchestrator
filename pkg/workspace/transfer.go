package workspace

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
	"syscall"
)

// File transfer moves raw bytes between the caller and /workspace over the
// exec stream. It never passes through a tool result, so binary documents are
// not re-encoded, inlined in model context, or altered by redaction.
const (
	MaxTransferBytes = 64 << 20
	MaxListEntries   = 256
	maxListDepth     = 8
)

// Exit codes of the transfer modes; no diagnostic text is written.
const (
	ExitRejected = 65 // invalid path, existing file, symlink, special file or over the limit
	ExitIO       = 74 // storage failure, including a full workspace volume
)

var errRejected = errors.New("workspace transfer rejected")

// nonBlockNoFollow opens without waiting on FIFOs and without following a
// final symlink.
const nonBlockNoFollow = syscall.O_NONBLOCK | syscall.O_NOFOLLOW

// Entry is a regular file in the workspace, relative to its root.
type Entry struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

// Listing is the bounded inventory returned by --list.
type Listing struct {
	Entries   []Entry `json:"entries"`
	Truncated bool    `json:"truncated,omitempty"`
}

// WriteFile creates name, and missing parent directories, from exactly size
// bytes of r. A shorter stream (an interrupted upload) or a longer one is
// rejected and the partial file removed, so a truncated file is never kept as
// complete. An existing file or link is never replaced.
func WriteFile(root *os.Root, name string, r io.Reader, size int64) error {
	if !safePath(name) || size < 0 || size > MaxTransferBytes {
		return errRejected
	}
	if dir := path.Dir(name); dir != "." {
		if root.MkdirAll(dir, 0o700) != nil {
			return errRejected
		}
	}
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return errRejected
	}
	written, copyError := io.Copy(file, io.LimitReader(r, size+1))
	closeError := file.Close()
	switch {
	case copyError != nil || closeError != nil:
		_ = root.Remove(name)
		return errors.Join(copyError, closeError)
	case written != size:
		_ = root.Remove(name)
		return errRejected
	}
	return nil
}

// ReplaceFile stores exactly size bytes of r as name, replacing an existing
// regular file or link entry in one rename: a reader sees the old file or the
// new one, never a partial file. The new content is written to a temporary
// file in the same directory first, so a failed or short upload leaves the
// old file intact. A directory is never replaced (the rename fails and the
// temporary file is removed), and the read-only handoff copies cannot be.
func ReplaceFile(root *os.Root, name string, r io.Reader, size int64) error {
	if !safePath(name) || name == HandoffDirectory || strings.HasPrefix(name, HandoffDirectory+"/") {
		return errRejected
	}
	random := make([]byte, 8)
	_, _ = rand.Read(random)
	temporary := path.Join(path.Dir(name), ".kto-upload-"+hex.EncodeToString(random))
	if err := WriteFile(root, temporary, r, size); err != nil {
		return err
	}
	if err := root.Rename(temporary, name); err != nil {
		_ = root.Remove(temporary)
		return errRejected
	}
	return nil
}

// ReadFile copies the regular file name to w when it is at most limit bytes.
func ReadFile(root *os.Root, name string, w io.Writer, limit int64) error {
	if !safePath(name) || limit < 1 || limit > MaxTransferBytes {
		return errRejected
	}
	file, err := root.OpenFile(name, os.O_RDONLY|nonBlockNoFollow, 0)
	if err != nil {
		return errRejected
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return errRejected
	}
	_, err = io.Copy(w, io.LimitReader(file, limit))
	return err
}

// List returns regular files up to MaxListEntries and maxListDepth levels.
// Symlinks and special files are skipped, never followed.
func List(root *os.Root) (Listing, error) { return listFS(root.FS()) }

func listFS(fsys fs.FS) (Listing, error) {
	listing := Listing{Entries: []Entry{}}
	err := fs.WalkDir(fsys, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if name != "." && strings.Count(name, "/") >= maxListDepth-1 {
				return fs.SkipDir
			}
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		if len(listing.Entries) == MaxListEntries {
			listing.Truncated = true
			return fs.SkipAll
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		listing.Entries = append(listing.Entries, Entry{Path: name, Bytes: info.Size()})
		return nil
	})
	return listing, err
}

// transfer runs one --write, --replace, --read or --list request against directory.
func transfer(args []string, directory string, input io.Reader, output io.Writer) int {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return ExitIO
	}
	defer func() { _ = root.Close() }()
	if len(args) == 1 && args[0] == "--list" {
		listing, err := List(root)
		if err != nil || json.NewEncoder(output).Encode(listing) != nil {
			return ExitIO
		}
		return 0
	}
	limit, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return ExitRejected
	}
	switch args[0] {
	case "--write":
		err = WriteFile(root, args[1], input, limit)
	case "--replace":
		err = ReplaceFile(root, args[1], input, limit)
	default:
		err = ReadFile(root, args[1], output, limit)
	}
	switch {
	case err == nil:
		return 0
	case errors.Is(err, errRejected):
		return ExitRejected
	default:
		return ExitIO
	}
}

// isTransfer reports whether args select a transfer mode.
func isTransfer(args []string) bool {
	return (len(args) == 1 && args[0] == "--list") || (len(args) == 3 && (args[0] == "--write" || args[0] == "--replace" || args[0] == "--read"))
}
