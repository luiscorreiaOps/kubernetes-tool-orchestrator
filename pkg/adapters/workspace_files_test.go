package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/workspace"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"golang.org/x/net/websocket"
)

func filesFixture(t *testing.T) *workspaceFixture {
	t.Helper()
	f := newWorkspaceFixture(t)
	if err := normalizeCLIConfig(&f.cli.Config); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestWorkspaceFilesRoundTripBinaryAndShareTheCommandWorkspace(t *testing.T) {
	f := filesFixture(t)
	d := workspaceDefinition()
	payload := bytes.Repeat([]byte{0, 0xff, '+', '5', '5', '1', '1', '9', '8', '7', '6', '5', '4', '3', '2', '@'}, 10_000)
	if err := f.cli.UploadWorkspaceFile(t.Context(), testSubject, d, "in/deck.pptx", int64(len(payload)), bytes.NewReader(payload), false); err != nil {
		t.Fatal(err)
	}
	out, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh", "-c", "wc -c < in/deck.pptx > out.txt"}})
	if err != nil || out.ExitCode != 0 {
		t.Fatal(out, err)
	}
	var downloaded bytes.Buffer
	if err := f.cli.DownloadWorkspaceFile(t.Context(), testSubject, d, "in/deck.pptx", &downloaded); err != nil || !bytes.Equal(downloaded.Bytes(), payload) {
		t.Fatal("binary content changed", err)
	}
	listing, err := f.cli.ListWorkspaceFiles(t.Context(), testSubject, d)
	var parsed workspace.Listing
	if err != nil || json.Unmarshal(listing, &parsed) != nil || len(parsed.Entries) != 2 {
		t.Fatal(string(listing), err)
	}
	other := testSubject
	other.SessionID = "another-chat"
	if err := f.cli.DownloadWorkspaceFile(t.Context(), other, d, "in/deck.pptx", io.Discard); orchestrator.Code(err) != "invalid_arguments" {
		t.Fatal("file visible from another chat", err)
	}
}

type shortReader struct{ data []byte }

func (r *shortReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestWorkspaceFileRejections(t *testing.T) {
	f := filesFixture(t)
	d := workspaceDefinition()
	if err := f.cli.UploadWorkspaceFile(t.Context(), testSubject, d, "a.txt", 2, strings.NewReader("hi"), false); err != nil {
		t.Fatal(err)
	}
	if err := f.cli.UploadWorkspaceFile(t.Context(), testSubject, d, "a.txt", 2, strings.NewReader("hi"), false); orchestrator.Code(err) != "invalid_arguments" {
		t.Fatal("existing file replaced", err)
	}
	if err := f.cli.UploadWorkspaceFile(t.Context(), testSubject, d, "a.txt", 3, strings.NewReader("hey"), true); err != nil {
		t.Fatal("replace refused", err)
	}
	var replaced bytes.Buffer
	if err := f.cli.DownloadWorkspaceFile(t.Context(), testSubject, d, "a.txt", &replaced); err != nil || replaced.String() != "hey" {
		t.Fatal("replace not applied", replaced.String(), err)
	}
	if err := f.cli.UploadWorkspaceFile(t.Context(), testSubject, d, "cut.bin", 10, &shortReader{data: []byte("12345")}, false); orchestrator.Code(err) != "invalid_arguments" {
		t.Fatal("interrupted upload accepted", err)
	}
	if err := f.cli.DownloadWorkspaceFile(t.Context(), testSubject, d, "cut.bin", io.Discard); orchestrator.Code(err) != "invalid_arguments" {
		t.Fatal("partial upload kept", err)
	}
	f.cli.Config.Workspace.MaxFileBytes = 1
	if err := f.cli.DownloadWorkspaceFile(t.Context(), testSubject, d, "a.txt", io.Discard); orchestrator.Code(err) != "invalid_arguments" {
		t.Fatal("download over the limit", err)
	}
	f.cli.Config.Workspace.AllowFiles = false
	if _, err := f.cli.ListWorkspaceFiles(t.Context(), testSubject, d); orchestrator.Code(err) != "forbidden" {
		t.Fatal("files served while disabled", err)
	}
}

func TestWorkspaceFileLimit(t *testing.T) {
	f := filesFixture(t)
	if limit, ok := f.cli.WorkspaceFileLimit(workspaceDefinition()); !ok || limit != defaultWorkspaceFileBytes {
		t.Fatal(limit, ok)
	}
	f.cli.Config.Workspace.MaxFileBytes = 1 << 20
	if limit, _ := f.cli.WorkspaceFileLimit(workspaceDefinition()); limit != 1<<20 {
		t.Fatal(limit)
	}
	for _, d := range []orchestrator.Definition{{Target: "http", RemoteName: "approved"}, {Target: "cli", RemoteName: "unknown"}} {
		if _, ok := f.cli.WorkspaceFileLimit(d); ok {
			t.Fatal(d)
		}
	}
	c := workspaceConfig()
	for _, size := range []int64{-1, workspace.MaxTransferBytes + 1} {
		c.Workspace.MaxFileBytes = size
		if validateWorkspaceConfig(c) == nil {
			t.Fatal(size)
		}
	}
}

func TestWorkspaceExitCodeParsing(t *testing.T) {
	for raw, want := range map[string]int{
		`{"status":"Success"}`: 0,
		`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"Other","message":"x"},{"reason":"ExitCode","message":"65"}]}}`: 65,
	} {
		if code, err := workspaceExitCode([]byte(raw)); err != nil || code != want {
			t.Fatal(raw, code, err)
		}
	}
	for _, raw := range []string{`not json`, `{"status":"Failure","reason":"InternalError"}`, `{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"999"}]}}`} {
		if _, err := workspaceExitCode([]byte(raw)); err == nil {
			t.Fatal(raw)
		}
	}
}

type failingOutput struct{}

func (failingOutput) Write([]byte) (int, error) { return 0, errors.New("client gone") }

func TestWorkspaceStreamOutputFailures(t *testing.T) {
	f := filesFixture(t)
	d := workspaceDefinition()
	if err := f.cli.UploadWorkspaceFile(t.Context(), testSubject, d, "a.txt", 5, strings.NewReader("hello"), false); err != nil {
		t.Fatal(err)
	}
	if err := f.cli.DownloadWorkspaceFile(t.Context(), testSubject, d, "a.txt", failingOutput{}); orchestrator.Code(err) != "unavailable" {
		t.Fatal(err)
	}
	f.frames = [][]byte{append([]byte{1}, bytes.Repeat([]byte("x"), 10)...)}
	f.cli.Config.Workspace.MaxFileBytes = 4
	if err := f.cli.DownloadWorkspaceFile(t.Context(), testSubject, d, "a.txt", io.Discard); orchestrator.Code(err) != "unavailable" {
		t.Fatal("output over the bound accepted", err)
	}
	f.frames = [][]byte{append([]byte{1}, []byte("not a listing")...), append([]byte{3}, []byte(`{"status":"Success"}`)...)}
	if _, err := f.cli.ListWorkspaceFiles(t.Context(), testSubject, d); orchestrator.Code(err) != "execution_failed" {
		t.Fatal("invalid listing accepted", err)
	}
	f.frames = [][]byte{append([]byte{3}, []byte(`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"74"}]}}`)...)}
	if _, err := f.cli.ListWorkspaceFiles(t.Context(), testSubject, d); orchestrator.Code(err) != "unavailable" || !strings.Contains(err.Error(), "exit 74") {
		t.Fatal("storage failure not reported", err)
	}
}

func TestWorkspaceTransferTimeoutAndLockFailures(t *testing.T) {
	f := filesFixture(t)
	d := workspaceDefinition()
	started := make(chan struct{})
	f.pause, f.pauseStarted = make(chan struct{}), started
	t.Cleanup(func() { close(f.pause) })
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := f.cli.UploadWorkspaceFile(ctx, testSubject, d, "slow", 1, strings.NewReader("x"), false); orchestrator.Code(err) != "timeout" {
		t.Fatal(err)
	}
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		if strings.Contains(r.URL.Path, "/leases") && r.Method == "POST" {
			return 409, `{}`, nil
		}
		return 200, `{"spec":{"holderIdentity":"someone-else"},"metadata":{"uid":"u"}}`, nil
	})
	k.Config = workspaceConfig()
	if err := k.UploadWorkspaceFile(t.Context(), testSubject, d, "x", 1, strings.NewReader("x"), false); orchestrator.Code(err) != "overloaded" {
		t.Fatal("transfer ran during a command", err)
	}
	k = fakeCLI(func(r *http.Request) (int, string, error) {
		switch {
		case r.Method == "DELETE":
			return 500, `{}`, nil
		case strings.Contains(r.URL.Path, "/leases"):
			return 201, `{"metadata":{"uid":"lock-uid"}}`, nil
		default:
			return 403, `{}`, nil
		}
	})
	k.Config = workspaceConfig()
	if err := k.UploadWorkspaceFile(t.Context(), testSubject, d, "x", 1, strings.NewReader("x"), false); orchestrator.Code(err) != "unavailable" {
		t.Fatal("pod failure not reported", err)
	}
}

func TestWorkspaceLockReleaseFailureIsReported(t *testing.T) {
	f := filesFixture(t)
	d := workspaceDefinition()
	if err := f.cli.UploadWorkspaceFile(t.Context(), testSubject, d, "a", 1, strings.NewReader("a"), false); err != nil {
		t.Fatal(err)
	}
	original := f.cli.Client.Transport
	f.cli.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == "DELETE" && strings.Contains(r.URL.Path, "workspace-command-") {
			return nil, errors.New("api offline")
		}
		return original.RoundTrip(r)
	})
	if err := f.cli.DownloadWorkspaceFile(t.Context(), testSubject, d, "a", io.Discard); err == nil {
		t.Fatal("lock left behind silently")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWorkspaceInputSendFailures(t *testing.T) {
	f := filesFixture(t)
	d := workspaceDefinition()
	original := sendWorkspaceFrame
	t.Cleanup(func() { sendWorkspaceFrame = original })
	for _, failOn := range []byte{0, 255} {
		sendWorkspaceFrame = func(connection *websocket.Conn, value any) error {
			if frame, _ := value.([]byte); len(frame) > 0 && frame[0] == failOn {
				return errors.New("stream closed")
			}
			return original(connection, value)
		}
		if err := f.cli.UploadWorkspaceFile(t.Context(), testSubject, d, "f"+string(rune('a'+failOn%26)), 1, strings.NewReader("x"), false); orchestrator.Code(err) != "unavailable" {
			t.Fatal(failOn, err)
		}
	}
}

func TestWorkspaceCommandRunnerExitFailure(t *testing.T) {
	f := filesFixture(t)
	f.frames = [][]byte{append([]byte{3}, []byte(`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"65"}]}}`)...)}
	if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh", "-c", "true"}}); err == nil {
		t.Fatal("runner failure accepted as a command result")
	}
}

func TestWorkspaceMetricsCountLifecycleAndTransfers(t *testing.T) {
	f := filesFixture(t)
	d := workspaceDefinition()
	if err := f.cli.UploadWorkspaceFile(t.Context(), testSubject, d, "a.bin", 4, strings.NewReader("data"), false); err != nil {
		t.Fatal(err)
	}
	if err := f.cli.DownloadWorkspaceFile(t.Context(), testSubject, d, "a.bin", io.Discard); err != nil {
		t.Fatal(err)
	}
	f.cli.WorkspaceCommand = func(context.Context, string, []byte) ([]byte, error) { return nil, errors.New("stream lost") }
	if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh", "-c", "true"}}); err == nil {
		t.Fatal("lost stream accepted")
	}
	var out bytes.Buffer
	f.cli.WriteMetrics(&out)
	for _, want := range []string{`event="created"} 1`, `event="reused"} 2`, `event="discarded"} 1`, `direction="upload"} 4`, `direction="download"} 4`, `cleanup_failures_total 0`} {
		if !strings.Contains(out.String(), want) {
			t.Fatal("missing", want, out.String())
		}
	}
}
