package workspace

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/fstest"
)

func openRoot(t *testing.T) (*os.Root, string) {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root, dir
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("stream broken") }

func TestWriteAndReadRoundTripWithBinaryContent(t *testing.T) {
	root, dir := openRoot(t)
	payload := bytes.Repeat([]byte{0, 0xff, '+', '1', '@', '\n'}, 100_000)
	if err := WriteFile(root, "out/deck/report.pptx", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	if err := ReadFile(root, "out/deck/report.pptx", &got, int64(len(payload))); err != nil || !bytes.Equal(got.Bytes(), payload) {
		t.Fatal("binary content changed", err)
	}
	if info, err := os.Stat(filepath.Join(dir, "out/deck/report.pptx")); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatal(info, err)
	}
}

func TestWriteRejections(t *testing.T) {
	root, dir := openRoot(t)
	if err := os.WriteFile(filepath.Join(dir, "existing"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/etc/passwd", filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, size := range map[string]int64{"existing": 4, "link": 4, "../escape": 4, "/abs": 4, "negative": -1, "huge": MaxTransferBytes + 1, "file/child": 4} {
		if err := WriteFile(root, name, strings.NewReader("data"), size); !errors.Is(err, errRejected) {
			t.Fatal(name, err)
		}
	}
	if data, _ := os.ReadFile(filepath.Join(dir, "existing")); string(data) != "keep" {
		t.Fatal("existing file replaced")
	}
	if err := WriteFile(root, "big", strings.NewReader("12345"), 4); !errors.Is(err, errRejected) {
		t.Fatal(err)
	}
	if err := WriteFile(root, "short", strings.NewReader("123"), 4); !errors.Is(err, errRejected) {
		t.Fatal("interrupted upload kept", err)
	}
	if err := WriteFile(root, "empty", strings.NewReader(""), 0); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(root, "broken", failingReader{}, 4); err == nil || errors.Is(err, errRejected) {
		t.Fatal(err)
	}
	for _, partial := range []string{"big", "short", "broken"} {
		if _, err := os.Lstat(filepath.Join(dir, partial)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatal("partial file kept", partial)
		}
	}
}

func TestReadRejections(t *testing.T) {
	root, dir := openRoot(t)
	if err := os.WriteFile(filepath.Join(dir, "five"), []byte("12345"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A link that stays inside the workspace resolves to a workspace file; one
	// that leaves the workspace is rejected by the root.
	if err := os.Symlink("five", filepath.Join(dir, "inner-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/etc/passwd", filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	var inner bytes.Buffer
	if err := ReadFile(root, "inner-link", &inner, 10); err != nil || inner.String() != "12345" {
		t.Fatal(inner.String(), err)
	}
	if err := syscall.Mkfifo(filepath.Join(dir, "pipe"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, limit := range map[string]int64{"five": 4, "link": 10, "pipe": 10, "missing": 10, "../five": 10, ".": 10} {
		if err := ReadFile(root, name, io.Discard, limit); !errors.Is(err, errRejected) {
			t.Fatal(name, err)
		}
	}
	if err := ReadFile(root, "five", io.Discard, 0); !errors.Is(err, errRejected) {
		t.Fatal(err)
	}
}

func TestListSkipsLinksAndBoundsEntriesAndDepth(t *testing.T) {
	root, dir := openRoot(t)
	deep := filepath.Join(dir, "a/b/c/d/e/f/g/h")
	if err := os.MkdirAll(deep, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"top.txt", "a/b/inner.txt", "a/b/c/d/e/f/g/seven.txt", "a/b/c/d/e/f/g/h/too-deep.txt"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("/etc", filepath.Join(dir, "etc-link")); err != nil {
		t.Fatal(err)
	}
	listing, err := List(root)
	if err != nil || listing.Truncated || len(listing.Entries) != 3 {
		t.Fatal(listing, err)
	}
	for _, entry := range listing.Entries {
		if strings.Contains(entry.Path, "too-deep") || strings.Contains(entry.Path, "etc") || entry.Bytes != int64(len(entry.Path)) {
			t.Fatal(entry)
		}
	}
	many := fstest.MapFS{}
	for i := range MaxListEntries + 1 {
		many["f"+strconv.Itoa(i)] = &fstest.MapFile{Data: []byte("x")}
	}
	if listing, err = listFS(many); err != nil || !listing.Truncated || len(listing.Entries) != MaxListEntries {
		t.Fatal(len(listing.Entries), listing.Truncated, err)
	}
}

type brokenFS struct{ fs.FS }

func (brokenFS) Open(string) (fs.File, error) { return nil, errors.New("unreadable") }

type badInfo struct{ fs.FS }

func (b badInfo) ReadDir(name string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(b.FS, name)
	for i := range entries {
		entries[i] = infoError{entries[i]}
	}
	return entries, err
}

type infoError struct{ fs.DirEntry }

func (infoError) Info() (fs.FileInfo, error) { return nil, errors.New("vanished") }

func TestListFailures(t *testing.T) {
	if _, err := listFS(brokenFS{}); err == nil {
		t.Fatal("unreadable root listed")
	}
	if _, err := listFS(badInfo{fstest.MapFS{"f": &fstest.MapFile{}}}); err == nil {
		t.Fatal("vanished file listed")
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("closed") }

func TestReplaceFileSwapsTheWholeFileOrNothing(t *testing.T) {
	root, dir := openRoot(t)
	write := func(name, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	read := func(name string) string {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	write("in/deck.pptx", "old")
	if err := ReplaceFile(root, "in/deck.pptx", strings.NewReader("newer"), 5); err != nil || read("in/deck.pptx") != "newer" {
		t.Fatal(err)
	}
	if err := ReplaceFile(root, "fresh.txt", strings.NewReader("x"), 1); err != nil || read("fresh.txt") != "x" {
		t.Fatal("replace must also create a missing file", err)
	}
	if err := ReplaceFile(root, "in/deck.pptx", strings.NewReader("cut"), 10); !errors.Is(err, errRejected) || read("in/deck.pptx") != "newer" {
		t.Fatal("a short upload must keep the old file", err)
	}
	write("outside", "target")
	if err := os.Symlink(filepath.Join(dir, "outside"), filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := ReplaceFile(root, "link", strings.NewReader("own"), 3); err != nil || read("link") != "own" || read("outside") != "target" {
		t.Fatal("the link entry must be replaced without writing through it", err)
	}
	if info, err := os.Lstat(filepath.Join(dir, "link")); err != nil || !info.Mode().IsRegular() {
		t.Fatal(info, err)
	}
	write("folder/inner", "kept")
	write(".handoff/agent/copy", "ro")
	for _, name := range []string{"folder", ".handoff", ".handoff/agent/copy", "../escape", "/abs"} {
		if err := ReplaceFile(root, name, strings.NewReader("x"), 1); !errors.Is(err, errRejected) {
			t.Fatal(name, err)
		}
	}
	if read("folder/inner") != "kept" || read(".handoff/agent/copy") != "ro" {
		t.Fatal("rejected replace changed a file")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".kto-upload-") {
			t.Fatal("temporary upload left behind", entry.Name())
		}
	}
	if sub, err := os.ReadDir(filepath.Join(dir, "in")); err != nil || len(sub) != 1 {
		t.Fatal("temporary upload left behind", sub, err)
	}
}

func TestTransferProgramModes(t *testing.T) {
	dir := t.TempDir()
	run := func(input io.Reader, output io.Writer, args ...string) int {
		return Program(t.Context(), args, dir, input, output)
	}
	if code := run(strings.NewReader("hello"), io.Discard, "--write", "in/note.txt", "5"); code != 0 {
		t.Fatal(code)
	}
	if code := run(strings.NewReader("hey"), io.Discard, "--replace", "in/note.txt", "3"); code != 0 {
		t.Fatal(code)
	}
	if code := run(strings.NewReader("hello"), io.Discard, "--replace", "in/note.txt", "5"); code != 0 {
		t.Fatal(code)
	}
	var out bytes.Buffer
	if code := run(nil, &out, "--read", "in/note.txt", "16"); code != 0 || out.String() != "hello" {
		t.Fatal(code, out.String())
	}
	out.Reset()
	var listing Listing
	if code := run(nil, &out, "--list"); code != 0 || json.Unmarshal(out.Bytes(), &listing) != nil || len(listing.Entries) != 1 || listing.Entries[0] != (Entry{Path: "in/note.txt", Bytes: 5}) {
		t.Fatal(code, out.String())
	}
	for name, code := range map[string]int{
		"existing":  run(strings.NewReader("x"), io.Discard, "--write", "in/note.txt", "16"),
		"bad limit": run(strings.NewReader("x"), io.Discard, "--write", "other", "many"),
		"too large": run(nil, io.Discard, "--read", "in/note.txt", "2"),
	} {
		if code != ExitRejected {
			t.Fatal(name, code)
		}
	}
	if code := run(failingReader{}, io.Discard, "--write", "broken", "16"); code != ExitIO {
		t.Fatal(code)
	}
	if code := run(nil, failingWriter{}, "--list"); code != ExitIO {
		t.Fatal(code)
	}
	if code := Program(t.Context(), []string{"--list"}, filepath.Join(dir, "missing"), nil, io.Discard); code != ExitIO {
		t.Fatal(code)
	}
	if code := run(nil, io.Discard, "--read", "only-two"); code != 64 {
		t.Fatal(code)
	}
}
