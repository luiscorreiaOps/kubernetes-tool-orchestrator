package workspace

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func request(argv ...string) Request {
	return Request{Argv: argv, Deadline: time.Now().Add(5 * time.Second).UnixMilli()}
}

func TestFilesAndCommandsPersistWithoutInheritedCredentials(t *testing.T) {
	dir := t.TempDir()
	r := request()
	r.Operation = "import"
	r.Files = map[string][]byte{"input.txt": []byte("first")}
	if _, err := Handle(t.Context(), dir, r); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WORKSPACE_TEST_CREDENTIAL", "private-value")
	result, err := Handle(t.Context(), dir, request("/bin/sh", "-c", "cat input.txt; printf second > output.txt; printf '%s' \"${WORKSPACE_TEST_CREDENTIAL-unset}\""))
	if err != nil || result.ExitCode != 0 || result.Stdout != "firstunset" {
		t.Fatal(result, err)
	}
	r = request()
	r.Operation = "export"
	r.Paths = []string{"output.txt"}
	result, err = Handle(t.Context(), dir, r)
	if err != nil || string(result.Files["output.txt"]) != "second" {
		t.Fatal(result, err)
	}
	if _, err = Handle(t.Context(), t.TempDir(), r); err == nil {
		t.Fatal("other workspace read a file")
	}
	if _, err = Handle(t.Context(), dir, Request{Operation: "import", Files: map[string][]byte{"output.txt": []byte("overwrite")}, Deadline: r.Deadline}); err == nil {
		t.Fatal("overwrote existing artifact")
	}
}

func TestRequestEnvelopeRejectsTraversalAndAmbiguity(t *testing.T) {
	for _, raw := range []string{`{`, `{"argv":["echo"],"argv":["other"]}`, `{"argv":["echo"],"unknown":1}`, `{"argv":[1]}`, `{"operation":"other"}`, `{"argv":[]}`} {
		if _, err := Decode([]byte(raw)); err == nil {
			t.Fatal(raw)
		}
	}
	for _, r := range []Request{
		{Argv: []string{"x"}, CWD: "../other"}, {Argv: []string{"a\x00"}}, {Argv: []string{strings.Repeat("x", 16385)}},
		{Argv: make([]string, 33)}, {Argv: []string{"x"}, Paths: []string{"x"}},
		{Operation: "import"}, {Operation: "import", Files: map[string][]byte{"../x": nil}},
		{Operation: "import", Files: map[string][]byte{"/x": nil}}, {Operation: "import", Files: map[string][]byte{"a\\b": nil}},
		{Operation: "import", Files: map[string][]byte{"x": make([]byte, MaxFileBytes+1)}},
		{Operation: "export"}, {Operation: "export", Paths: []string{".."}},
		{Operation: "export", Paths: []string{"x"}, CWD: "."},
	} {
		if err := r.Validate(); err == nil {
			t.Fatal(r.Operation, r.CWD)
		}
	}
	raw, _ := json.Marshal(request("echo", "data"))
	if _, err := Decode(raw); err != nil {
		t.Fatal(err)
	}
	r := Request{Operation: "import", Files: map[string][]byte{}}
	for i := range MaxFiles + 1 {
		r.Files[strings.Repeat("x", i+1)] = nil
	}
	if r.Validate() == nil {
		t.Fatal("too many files")
	}
}

func TestFileIsolationAndBounds(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "private"), []byte("do not export"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "escape")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "private"), filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"escape/private", "link", "missing", "."} {
		r := request()
		r.Operation = "export"
		r.Paths = []string{name}
		if _, err := Handle(t.Context(), dir, r); err == nil {
			t.Fatal(name)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "large"), make([]byte, MaxFileBytes+1), 0600); err != nil {
		t.Fatal(err)
	}
	r := request()
	r.Operation = "export"
	r.Paths = []string{"large"}
	if _, err := Handle(t.Context(), dir, r); err == nil {
		t.Fatal("oversized export")
	}
	r = request()
	r.Operation = "import"
	r.Files = map[string][]byte{"escape/new": []byte("x")}
	if _, err := Handle(t.Context(), dir, r); err == nil {
		t.Fatal("escaped import")
	}
	for _, deadline := range []int64{0, time.Now().Add(2*time.Minute + time.Second*10).UnixMilli()} {
		r = request("echo")
		r.Deadline = deadline
		if _, err := Handle(t.Context(), dir, r); err == nil {
			t.Fatal("unbounded lease")
		}
	}
	if _, err := Handle(t.Context(), filepath.Join(dir, "missing"), request("echo")); err == nil {
		t.Fatal("missing root")
	}
	if _, err := Handle(t.Context(), dir, Request{}); err == nil {
		t.Fatal("invalid request")
	}
	r = request("/bin/pwd")
	r.CWD = "missing"
	if _, err := Handle(t.Context(), dir, r); err == nil {
		t.Fatal("missing cwd")
	}
	r.CWD = "."
	if out, err := Handle(t.Context(), dir, r); err != nil || out.ExitCode != 0 {
		t.Fatal(out, err)
	}
}

func TestImportStorageFailure(t *testing.T) {
	previous := writeImportedFile
	t.Cleanup(func() { writeImportedFile = previous })
	writeImportedFile = func(file *os.File, _ []byte) error { _ = file.Close(); return errors.New("storage full") }
	r := request()
	r.Operation = "import"
	r.Files = map[string][]byte{"input": []byte("data")}
	if _, err := Handle(t.Context(), t.TempDir(), r); err == nil {
		t.Fatal("storage failure accepted")
	}
}

func TestProcessOutcomesAreBounded(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		args []string
		code int
	}{{[]string{"/bin/sh", "-c", "exit 7"}, 7}, {[]string{"/nonexistent-workspace-command"}, 126}} {
		out, err := Handle(t.Context(), dir, request(tc.args...))
		if err != nil || out.ExitCode != tc.code {
			t.Fatal(out, err)
		}
	}
	out, err := Handle(t.Context(), dir, request("/bin/sh", "-c", "printf '%09000d' 1; printf error >&2"))
	if err != nil || !out.Truncated || len(out.Stdout) != MaxOutputBytes || out.Stderr != "error" {
		t.Fatal(len(out.Stdout), out, err)
	}
	// A background descendant holding stdout open must not turn a successful
	// command into a start failure.
	started := time.Now()
	out, err = Handle(t.Context(), dir, request("/bin/sh", "-c", "sleep 30 & echo started"))
	if err != nil || out.ExitCode != 0 || out.Stdout != "started\n" || time.Since(started) > 900*time.Millisecond {
		t.Fatal(out, err, time.Since(started))
	}
	r := request("/bin/sh", "-c", "sleep 30")
	r.Deadline = time.Now().Add(30 * time.Millisecond).UnixMilli()
	out, err = Handle(t.Context(), dir, r)
	if err != nil || out.ExitCode != 124 {
		t.Fatal(out, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	out, err = Handle(ctx, dir, request("/bin/sh", "-c", "echo no"))
	if err != nil || out.ExitCode != 124 {
		t.Fatal(out, err)
	}
}

type failedIO struct{}

func (failedIO) Read([]byte) (int, error)  { return 0, errors.New("unavailable") }
func (failedIO) Write([]byte) (int, error) { return 0, errors.New("unavailable") }

func TestProgramProtocol(t *testing.T) {
	dir := t.TempDir()
	if code := Program(t.Context(), []string{"--healthcheck"}, dir, nil, io.Discard); code != 0 {
		t.Fatal(code)
	}
	for _, args := range [][]string{nil, {"--serve", "bad"}, {"--serve", "10"}, {"--serve", "3601"}} {
		if code := Program(t.Context(), args, dir, nil, io.Discard); code != 64 {
			t.Fatal(code)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if code := Program(ctx, []string{"--serve", "60"}, dir, nil, io.Discard); code != 0 {
		t.Fatal(code)
	}
	if code := Program(t.Context(), []string{"--request"}, dir, failedIO{}, io.Discard); code != 65 {
		t.Fatal(code)
	}
	if code := Program(t.Context(), []string{"--request"}, dir, strings.NewReader("{}"), io.Discard); code != 65 {
		t.Fatal(code)
	}
	raw, _ := json.Marshal(request("/bin/sh", "-c", "printf ok"))
	var output bytes.Buffer
	if code := Program(t.Context(), []string{"--request"}, dir, bytes.NewReader(raw), &output); code != 0 {
		t.Fatal(code)
	}
	if !strings.Contains(output.String(), `"stdout":"ok"`) {
		t.Fatal(output.String())
	}
	if code := Program(t.Context(), []string{"--request"}, dir, bytes.NewReader(raw), failedIO{}); code != 74 {
		t.Fatal(code)
	}
	output.Reset()
	if code := Program(t.Context(), []string{"--request"}, dir+"/missing", bytes.NewReader(raw), &output); code != 0 {
		t.Fatal(code)
	}
	if !strings.Contains(output.String(), `"error_code":"workspace_rejected"`) {
		t.Fatal(output.String())
	}
}

func TestDetachedDescendantCannotHoldTheResult(t *testing.T) {
	if _, err := exec.LookPath("setsid"); err != nil {
		t.Skip("setsid not installed")
	}
	original := outputDrainLimit
	outputDrainLimit = 50 * time.Millisecond
	t.Cleanup(func() { outputDrainLimit = original })
	started := time.Now()
	out, err := Handle(t.Context(), t.TempDir(), request("/bin/sh", "-c", "setsid sleep 2 & sleep 0.2; echo started"))
	if err != nil || out.ExitCode != 0 || out.Stdout != "started\n" || time.Since(started) > time.Second {
		t.Fatal(out, err, time.Since(started))
	}
}

func TestOutputPipeFailures(t *testing.T) {
	original := newPipe
	t.Cleanup(func() { newPipe = original })
	for _, failAt := range []int{1, 2} {
		calls := 0
		newPipe = func() (*os.File, *os.File, error) {
			calls++
			if calls == failAt {
				return nil, nil, errors.New("no descriptors")
			}
			return original()
		}
		out, err := Handle(t.Context(), t.TempDir(), request("/bin/sh", "-c", "echo hidden"))
		if err != nil || out.ExitCode != 126 || out.Stdout != "" {
			t.Fatal(failAt, out, err)
		}
	}
}
