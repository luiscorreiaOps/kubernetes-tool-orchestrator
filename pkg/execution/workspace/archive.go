package workspace

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
)

// Snapshots of a workspace are gzip-compressed tar streams of its regular
// files and directories. Links, devices and other special files are never
// archived or extracted, and both directions are bounded.
const (
	MaxArchiveBytes   = 64 << 20 // uncompressed file content
	MaxArchiveEntries = 4096
	maxArchiveDepth   = 16
)

// HandoffDirectory holds read-only copies of other agents' workspaces of the
// same chat; it is never archived, so a copy is not handed on again.
const HandoffDirectory = ".handoff"

// Archive writes the workspace as tar.gz, at most limit bytes of content.
// It runs when the session is idle, so no command can change the tree while
// it is read; only entries the listing reports as regular files are opened.
func Archive(root *os.Root, w io.Writer, limit int64) error { return archiveFS(root.FS(), w, limit) }

func archiveFS(fsys fs.FS, w io.Writer, limit int64) error {
	if limit < 1 || limit > MaxArchiveBytes {
		return errRejected
	}
	compressed := gzip.NewWriter(w)
	archive := tar.NewWriter(compressed)
	var total int64
	entries := 0
	err := fs.WalkDir(fsys, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if name == "." {
			return nil
		}
		if name == HandoffDirectory || strings.Count(name, "/") >= maxArchiveDepth {
			if entry.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if !entry.IsDir() && !entry.Type().IsRegular() {
			return nil
		}
		if entries++; entries > MaxArchiveEntries {
			return errRejected
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return archive.WriteHeader(&tar.Header{Typeflag: tar.TypeDir, Name: name + "/", Mode: 0o700})
		}
		if total += info.Size(); total > limit {
			return errRejected
		}
		return archiveFile(fsys, archive, name, info.Size())
	})
	if err == nil {
		err = archive.Close()
	}
	if err == nil {
		err = compressed.Close()
	}
	return err
}

func archiveFile(fsys fs.FS, archive *tar.Writer, name string, size int64) error {
	file, err := fsys.Open(name)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	if err = archive.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: name, Mode: 0o600, Size: size}); err != nil {
		return err
	}
	_, err = io.CopyN(archive, file, size)
	return err
}

// Extract restores a tar.gz into the workspace under prefix ("" for the root).
// Only directories and regular files with safe relative names are accepted;
// an existing file is never replaced. readOnly makes restored files 0400.
func Extract(root *os.Root, r io.Reader, prefix string, readOnly bool, limit int64) error {
	if limit < 1 || limit > MaxArchiveBytes || (prefix != "" && !safePath(prefix)) {
		return errRejected
	}
	compressed, err := gzip.NewReader(r)
	if err != nil {
		return errRejected
	}
	archive := tar.NewReader(compressed)
	var total int64
	written := map[string]bool{}
	for entries := 0; ; entries++ {
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil || entries >= MaxArchiveEntries {
			return errRejected
		}
		name := strings.TrimSuffix(header.Name, "/")
		if !safePath(name) || strings.Count(name, "/") >= maxArchiveDepth {
			return errRejected
		}
		target := name
		if prefix != "" {
			target = path.Join(prefix, name)
		}
		switch header.Typeflag {
		case tar.TypeDir:
			if root.MkdirAll(target, 0o700) != nil {
				return errRejected
			}
		case tar.TypeReg:
			if total += header.Size; header.Size < 0 || total > limit {
				return errRejected
			}
			if written[target] {
				return errRejected // a duplicate entry never replaces a file
			}
			written[target] = true
			if err = extractFile(root, archive, target, header.Size, readOnly); err != nil {
				return err
			}
		default:
			return errRejected
		}
	}
}

func extractFile(root *os.Root, archive io.Reader, name string, size int64, readOnly bool) error {
	// A restore runs again when its result could not be recorded on the pod,
	// before any command could change the workspace. A file that an earlier
	// attempt extracted completely is identical and is kept; any other
	// existing entry is still never replaced.
	if info, err := root.Lstat(name); err == nil {
		if !info.Mode().IsRegular() || info.Size() != size || !sameContent(root, name, archive, size) {
			return errRejected
		}
	} else if err := WriteFile(root, name, archive, size); err != nil {
		return err
	}
	if readOnly {
		return root.Chmod(name, 0o400)
	}
	return nil
}

// sameContent reports whether the regular file name holds exactly the next
// size bytes of r, compared in bounded chunks without following a link.
func sameContent(root *os.Root, name string, r io.Reader, size int64) bool {
	file, err := root.OpenFile(name, os.O_RDONLY|nonBlockNoFollow, 0)
	if err == nil {
		defer func() { _ = file.Close() }()
	}
	existing, expected := make([]byte, 32<<10), make([]byte, 32<<10)
	for ; size > 0 && err == nil; size -= int64(len(expected)) {
		n := int(min(size, int64(len(expected))))
		if _, err = io.ReadFull(r, expected[:n]); err == nil {
			_, err = io.ReadFull(file, existing[:n])
		}
		if err == nil && !bytes.Equal(existing[:n], expected[:n]) {
			return false
		}
	}
	return err == nil
}

// snapshot runs --archive LIMIT or --extract LIMIT [PREFIX] [ro].
func snapshot(args []string, directory string, input io.Reader, output io.Writer) int {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return ExitIO
	}
	defer func() { _ = root.Close() }()
	limit, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return ExitRejected
	}
	if args[0] == "--archive" {
		err = Archive(root, output, limit)
	} else {
		prefix, readOnly := "", false
		if len(args) >= 3 {
			prefix = args[2]
		}
		readOnly = len(args) == 4 && args[3] == "ro"
		err = Extract(root, input, prefix, readOnly, limit)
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

func isSnapshot(args []string) bool {
	return (len(args) == 2 && args[0] == "--archive") || (len(args) >= 2 && len(args) <= 4 && args[0] == "--extract")
}
