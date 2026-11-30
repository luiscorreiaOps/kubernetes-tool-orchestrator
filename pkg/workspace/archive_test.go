package workspace

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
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

func tarGz(t *testing.T, entries ...*tar.Header) []byte {
	t.Helper()
	var out bytes.Buffer
	gz := gzip.NewWriter(&out)
	tw := tar.NewWriter(gz)
	for _, header := range entries {
		if err := tw.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if header.Typeflag == tar.TypeReg {
			_, _ = tw.Write(bytes.Repeat([]byte("x"), int(header.Size)))
		}
	}
	_ = tw.Close()
	_ = gz.Close()
	return out.Bytes()
}

func TestArchiveAndExtractRoundTrip(t *testing.T) {
	source, dir := openRoot(t)
	for name, data := range map[string]string{"report.pptx": "\x00binary", "out/data/a.csv": "1,2", "out/b.txt": "b"} {
		_ = os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o700)
		_ = os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600)
	}
	_ = os.Symlink("/etc/passwd", filepath.Join(dir, "link"))
	_ = syscall.Mkfifo(filepath.Join(dir, "pipe"), 0o600)
	_ = os.MkdirAll(filepath.Join(dir, HandoffDirectory, "agent"), 0o700)
	_ = os.WriteFile(filepath.Join(dir, HandoffDirectory, "agent", "old.txt"), []byte("old"), 0o600)
	var archive bytes.Buffer
	if err := Archive(source, &archive, 1<<20); err != nil {
		t.Fatal(err)
	}
	target, restored := openRoot(t)
	if err := Extract(target, bytes.NewReader(archive.Bytes()), "", false, 1<<20); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"report.pptx": "\x00binary", "out/data/a.csv": "1,2", "out/b.txt": "b"} {
		if got, _ := os.ReadFile(filepath.Join(restored, name)); string(got) != want {
			t.Fatal(name, string(got))
		}
	}
	for _, skipped := range []string{"link", "pipe", HandoffDirectory} {
		if _, err := os.Lstat(filepath.Join(restored, skipped)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatal("archived", skipped)
		}
	}
	handoff, copied := openRoot(t)
	if err := Extract(handoff, bytes.NewReader(archive.Bytes()), ".handoff/agent-a", true, 1<<20); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(filepath.Join(copied, ".handoff/agent-a/out/b.txt")); err != nil || info.Mode().Perm() != 0o400 {
		t.Fatal("handoff copy not read-only", info, err)
	}
}

func TestArchiveBounds(t *testing.T) {
	root, dir := openRoot(t)
	_ = os.WriteFile(filepath.Join(dir, "big"), bytes.Repeat([]byte("x"), 100), 0o600)
	if err := Archive(root, io.Discard, 10); !errors.Is(err, errRejected) {
		t.Fatal("archive over the limit", err)
	}
	for _, limit := range []int64{0, MaxArchiveBytes + 1} {
		if err := Archive(root, io.Discard, limit); !errors.Is(err, errRejected) {
			t.Fatal(limit, err)
		}
	}
	many := fstest.MapFS{}
	for i := range MaxArchiveEntries + 1 {
		many["f"+strconv.Itoa(i)] = &fstest.MapFile{Data: []byte("x")}
	}
	if err := archiveFS(many, io.Discard, 1<<20); !errors.Is(err, errRejected) {
		t.Fatal("too many entries archived", err)
	}
	deep := fstest.MapFS{strings.Repeat("d/", maxArchiveDepth+1) + "f": &fstest.MapFile{Data: []byte("x")}, "deepfile": &fstest.MapFile{Data: []byte("y")}}
	deep[strings.Repeat("e/", maxArchiveDepth)+"g"] = &fstest.MapFile{Data: []byte("z")}
	var out bytes.Buffer
	if err := archiveFS(deep, &out, 1<<20); err != nil {
		t.Fatal(err)
	}
	if err := archiveFS(brokenFS{}, io.Discard, 1<<20); err == nil {
		t.Fatal("unreadable tree archived")
	}
	if err := archiveFS(badInfo{fstest.MapFS{"f": &fstest.MapFile{}}}, io.Discard, 1<<20); err == nil {
		t.Fatal("vanished file archived")
	}
	if err := archiveFS(openFails{fstest.MapFS{"f": &fstest.MapFile{Data: []byte("x")}}}, io.Discard, 1<<20); err == nil {
		t.Fatal("unopenable file archived")
	}
	if err := archiveFS(fstest.MapFS{"f": &fstest.MapFile{Data: []byte("x")}}, failingWriter{}, 1<<20); err == nil {
		t.Fatal("archive written to a failing sink")
	}
}

type openFails struct{ fstest.MapFS }

func (o openFails) Open(name string) (fs.File, error) {
	if name == "f" {
		return nil, errors.New("gone")
	}
	return o.MapFS.Open(name)
}

func TestExtractRejectsUnsafeArchives(t *testing.T) {
	cases := map[string][]byte{
		"not gzip":    []byte("plain"),
		"traversal":   tarGz(t, &tar.Header{Typeflag: tar.TypeReg, Name: "../escape", Size: 1}),
		"absolute":    tarGz(t, &tar.Header{Typeflag: tar.TypeReg, Name: "/etc/x", Size: 1}),
		"symlink":     tarGz(t, &tar.Header{Typeflag: tar.TypeSymlink, Name: "link", Linkname: "/etc/passwd"}),
		"too large":   tarGz(t, &tar.Header{Typeflag: tar.TypeReg, Name: "big", Size: 2048}),
		"too deep":    tarGz(t, &tar.Header{Typeflag: tar.TypeDir, Name: strings.Repeat("d/", maxArchiveDepth+1)}),
		"truncated":   tarGz(t, &tar.Header{Typeflag: tar.TypeReg, Name: "ok", Size: 1})[:20],
		"dir on file": tarGz(t, &tar.Header{Typeflag: tar.TypeReg, Name: "f", Size: 1}, &tar.Header{Typeflag: tar.TypeDir, Name: "f/sub/"}),
		"duplicate":   tarGz(t, &tar.Header{Typeflag: tar.TypeReg, Name: "f", Size: 1}, &tar.Header{Typeflag: tar.TypeReg, Name: "f", Size: 1}),
	}
	for name, archive := range cases {
		root, _ := openRoot(t)
		if err := Extract(root, bytes.NewReader(archive), "", false, 1024); err == nil {
			t.Fatal(name)
		}
	}
	root, _ := openRoot(t)
	for _, limit := range []int64{0, MaxArchiveBytes + 1} {
		if Extract(root, bytes.NewReader(nil), "", false, limit) == nil {
			t.Fatal(limit)
		}
	}
	if Extract(root, bytes.NewReader(nil), "../x", false, 10) == nil {
		t.Fatal("unsafe prefix")
	}
	headers := make([]*tar.Header, 0, MaxArchiveEntries+1)
	for i := range MaxArchiveEntries + 1 {
		headers = append(headers, &tar.Header{Typeflag: tar.TypeDir, Name: "d" + strconv.Itoa(i) + "/"})
	}
	if Extract(root, bytes.NewReader(tarGz(t, headers...)), "", false, 1024) == nil {
		t.Fatal("too many entries extracted")
	}
}

func TestSnapshotProgramModes(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "a.txt"), []byte("a"), 0o600)
	var archive bytes.Buffer
	if code := Program(t.Context(), []string{"--archive", "1024"}, dir, nil, &archive); code != 0 {
		t.Fatal(code)
	}
	restored := t.TempDir()
	if code := Program(t.Context(), []string{"--extract", "1024", ".handoff/x", "ro"}, restored, bytes.NewReader(archive.Bytes()), io.Discard); code != 0 {
		t.Fatal(code)
	}
	if code := Program(t.Context(), []string{"--extract", "1024"}, restored, bytes.NewReader(archive.Bytes()), io.Discard); code != 0 {
		t.Fatal(code)
	}
	for name, code := range map[string]int{
		"bad limit": Program(t.Context(), []string{"--archive", "lots"}, dir, nil, io.Discard),
		"reject":    Program(t.Context(), []string{"--extract", "1024"}, restored, strings.NewReader("junk"), io.Discard),
		"io":        Program(t.Context(), []string{"--archive", "1024"}, dir, nil, failingWriter{}),
		"no root":   Program(t.Context(), []string{"--archive", "1024"}, filepath.Join(dir, "missing"), nil, io.Discard),
		"bad arity": Program(t.Context(), []string{"--extract", "1", "a", "ro", "x"}, dir, nil, io.Discard),
	} {
		want := map[string]int{"bad limit": ExitRejected, "reject": ExitRejected, "io": ExitIO, "no root": ExitIO, "bad arity": 64}[name]
		if code != want {
			t.Fatal(name, code)
		}
	}
}

// A restore is retried when its result could not be recorded; files that an
// earlier attempt extracted completely are kept, anything else still rejects.
func TestExtractRetryKeepsIdenticalFilesOnly(t *testing.T) {
	source, dir := openRoot(t)
	big := strings.Repeat("0123456789", 7<<10)
	for name, data := range map[string]string{"a.txt": "alpha", "out/big.bin": big, "empty": ""} {
		_ = os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o700)
		_ = os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600)
	}
	var archive bytes.Buffer
	if err := Archive(source, &archive, 1<<20); err != nil {
		t.Fatal(err)
	}
	for _, readOnly := range []bool{false, true} {
		target, restored := openRoot(t)
		for attempt := range 2 {
			if err := Extract(target, bytes.NewReader(archive.Bytes()), "copy", readOnly, 1<<20); err != nil {
				t.Fatal("attempt", attempt, err)
			}
		}
		if got, _ := os.ReadFile(filepath.Join(restored, "copy", "out", "big.bin")); string(got) != big {
			t.Fatal("retried extraction changed a file")
		}
	}
	for _, change := range []func(dir string){
		func(dir string) { _ = os.WriteFile(filepath.Join(dir, "a.txt"), []byte("alphA"), 0o600) },
		func(dir string) { _ = os.WriteFile(filepath.Join(dir, "a.txt"), []byte("alpha!"), 0o600) },
		func(dir string) {
			_ = os.Remove(filepath.Join(dir, "a.txt"))
			_ = os.Symlink("out/big.bin", filepath.Join(dir, "a.txt"))
		},
		func(dir string) {
			_ = os.WriteFile(filepath.Join(dir, "out", "big.bin"), []byte(big[:len(big)-1]+"x"), 0o600)
		},
	} {
		target, restored := openRoot(t)
		if err := Extract(target, bytes.NewReader(archive.Bytes()), "", false, 1<<20); err != nil {
			t.Fatal(err)
		}
		change(restored)
		if err := Extract(target, bytes.NewReader(archive.Bytes()), "", false, 1<<20); !errors.Is(err, errRejected) {
			t.Fatal("existing different file accepted", err)
		}
	}
	// The retried stream ends inside a file that already exists.
	target, _ := openRoot(t)
	if err := Extract(target, bytes.NewReader(archive.Bytes()), "", false, 1<<20); err != nil {
		t.Fatal(err)
	}
	header := tarGz(t, &tar.Header{Typeflag: tar.TypeReg, Name: "a.txt", Mode: 0o600, Size: 5})
	var truncated bytes.Buffer
	gz := gzip.NewWriter(&truncated)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: "out/big.bin", Mode: 0o600, Size: int64(len(big))})
	_, _ = tw.Write([]byte(big[:100]))
	_ = gz.Close()
	if err := Extract(target, bytes.NewReader(truncated.Bytes()), "", false, 1<<20); err == nil {
		t.Fatal("truncated archive accepted")
	}
	if err := Extract(target, bytes.NewReader(header), "", false, 1<<20); !errors.Is(err, errRejected) {
		t.Fatal("different content accepted", err)
	}
	nested := tarGz(t, &tar.Header{Typeflag: tar.TypeReg, Name: "f", Size: 1}, &tar.Header{Typeflag: tar.TypeReg, Name: "f/x", Size: 1})
	if err := Extract(target, bytes.NewReader(nested), "", false, 1<<20); !errors.Is(err, errRejected) {
		t.Fatal("file under a file accepted", err)
	}
}
