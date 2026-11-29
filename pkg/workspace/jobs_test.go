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
	"strconv"
	"testing"
	"time"
)

// TestMain lets the test binary act as the workspace runtime when a test
// starts it as a detached background supervisor.
func TestMain(m *testing.M) {
	if os.Getenv("KTO_TEST_WORKSPACE_RUNTIME") == "1" {
		os.Exit(Program(context.Background(), os.Args[1:], "", os.Stdin, os.Stdout))
	}
	os.Exit(m.Run())
}

func jobsFixture(t *testing.T) (string, string) {
	t.Helper()
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("KTO_TEST_WORKSPACE_RUNTIME", "1")
	workspace := t.TempDir()
	return workspace, jobsDirectory()
}

func runRequest(t *testing.T, directory string, r Request) Result {
	t.Helper()
	raw, _ := json.Marshal(r)
	var out bytes.Buffer
	if code := Program(t.Context(), []string{"--request"}, directory, bytes.NewReader(raw), &out); code != 0 {
		t.Fatal(code)
	}
	var result Result
	if err := json.Unmarshal(out.Bytes(), &result); err != nil {
		t.Fatal(out.String(), err)
	}
	return result
}

func recordJob(t *testing.T, jobs, id string, deadline time.Time, result *Result) {
	t.Helper()
	if err := os.MkdirAll(jobs, 0o700); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(jobRequest{Argv: []string{"true"}, Dir: "/", Deadline: deadline.UnixMilli()})
	if err := os.WriteFile(filepath.Join(jobs, id+".request"), encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	if result != nil {
		encoded, _ = json.Marshal(result)
		if err := os.WriteFile(filepath.Join(jobs, id+".result"), encoded, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBackgroundCommandOutlivesTheStartingCall(t *testing.T) {
	directory, _ := jobsFixture(t)
	if err := os.Mkdir(filepath.Join(directory, "repo"), 0o700); err != nil {
		t.Fatal(err)
	}
	started := runRequest(t, directory, Request{Operation: "start", Argv: []string{"/bin/sh", "-c", "sleep 0.2; pwd; echo late >&2; exit 3"}, CWD: "repo", Deadline: time.Now().Add(30 * time.Second).UnixMilli()})
	if !started.Running || !jobID.MatchString(started.Job) || started.ErrorCode != "" {
		t.Fatal(started)
	}
	var status Result
	for range 100 {
		status = runRequest(t, directory, Request{Operation: "status", Job: started.Job, Deadline: time.Now().Add(10 * time.Second).UnixMilli()})
		if !status.Running {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if status.Running || status.Job != started.Job || status.ExitCode != 3 || status.Stdout != filepath.Join(directory, "repo")+"\n" || status.Stderr != "late\n" {
		t.Fatal(status)
	}
	again := runRequest(t, directory, Request{Operation: "status", Job: started.Job, Deadline: time.Now().Add(10 * time.Second).UnixMilli()})
	if again.ExitCode != 3 || again.Running {
		t.Fatal("a finished result must be readable again", again)
	}
}

func TestBackgroundCommandHitsItsDeadline(t *testing.T) {
	directory, jobs := jobsFixture(t)
	started := runRequest(t, directory, Request{Operation: "start", Argv: []string{"sleep", "30"}, Deadline: time.Now().Add(300 * time.Millisecond).UnixMilli()})
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(filepath.Join(jobs, started.Job+".result")); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	status, err := jobStatus(started.Job)
	if err != nil || status.ExitCode != 124 || status.Running {
		t.Fatal(status, err)
	}
}

func TestBackgroundStatusStates(t *testing.T) {
	_, jobs := jobsFixture(t)
	recordJob(t, jobs, "aaaaaaaaaaaaaaaa", time.Now().Add(time.Minute), nil)
	recordJob(t, jobs, "bbbbbbbbbbbbbbbb", time.Now().Add(-time.Minute), nil)
	if r, err := jobStatus("aaaaaaaaaaaaaaaa"); err != nil || !r.Running || r.Job != "aaaaaaaaaaaaaaaa" {
		t.Fatal(r, err)
	}
	if r, err := jobStatus("bbbbbbbbbbbbbbbb"); err != nil || r.ErrorCode != ErrorJobLost || r.ExitCode != 125 {
		t.Fatal(r, err)
	}
	if r, err := jobStatus("cccccccccccccccc"); err != nil || r.ErrorCode != ErrorUnknownJob {
		t.Fatal(r, err)
	}
	if err := os.WriteFile(filepath.Join(jobs, "aaaaaaaaaaaaaaaa.result"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := jobStatus("aaaaaaaaaaaaaaaa"); err == nil {
		t.Fatal("invalid result accepted")
	}
	if err := os.WriteFile(filepath.Join(jobs, "bbbbbbbbbbbbbbbb.request"), bytes.Repeat([]byte("x"), maxJobResult+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if r, _ := jobStatus("bbbbbbbbbbbbbbbb"); r.ErrorCode != ErrorUnknownJob {
		t.Fatal("an oversized record must not be read", r)
	}
}

func TestBackgroundLimitsAndPruning(t *testing.T) {
	directory, jobs := jobsFixture(t)
	finished := &Result{ExitCode: 0}
	for i, id := range []string{"1111111111111111", "2222222222222222", "3333333333333333", "4444444444444444", "5555555555555555", "6666666666666666"} {
		recordJob(t, jobs, id, time.Now().Add(time.Minute), finished)
		old := time.Now().Add(time.Duration(i-10) * time.Minute)
		if err := os.Chtimes(filepath.Join(jobs, id+".request"), old, old); err != nil {
			t.Fatal(err)
		}
	}
	recordJob(t, jobs, "7777777777777777", time.Now().Add(-time.Minute), nil)
	recordJob(t, jobs, "8888888888888888", time.Now().Add(time.Minute), nil)
	for _, stray := range []string{"notes.txt", "short.request"} {
		if err := os.WriteFile(filepath.Join(jobs, stray), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	started := runRequest(t, directory, Request{Operation: "start", Argv: []string{"true"}, Deadline: time.Now().Add(5 * time.Second).UnixMilli()})
	if !started.Running {
		t.Fatal(started)
	}
	if _, err := os.Stat(filepath.Join(jobs, "1111111111111111.request")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("the oldest finished job must be pruned", err)
	}
	if len(listJobs(jobs)) != maxKeptJobs {
		t.Fatal(listJobs(jobs))
	}
	if limited := runRequest(t, directory, Request{Operation: "start", Argv: []string{"true"}, Deadline: time.Now().Add(5 * time.Second).UnixMilli()}); limited.ErrorCode != ErrorBackgroundLimit || limited.Running {
		t.Fatal("more than two running jobs accepted", limited)
	}
}

func TestBackgroundStartFailures(t *testing.T) {
	directory, jobs := jobsFixture(t)
	start := func() Result {
		return runRequest(t, directory, Request{Operation: "start", Argv: []string{"true"}, Deadline: time.Now().Add(5 * time.Second).UnixMilli()})
	}
	restore := func(f func()) { t.Cleanup(f) }
	originalID, originalExecutable, originalSpawn := newJobID, executable, spawnDetached
	restore(func() { newJobID, executable, spawnDetached = originalID, originalExecutable, originalSpawn })

	newJobID = func() string { return "dddddddddddddddd" }
	if err := os.MkdirAll(filepath.Join(jobs, "dddddddddddddddd.request"), 0o700); err != nil {
		t.Fatal(err)
	}
	if r := start(); r.ErrorCode != "workspace_rejected" {
		t.Fatal("unrecorded job accepted", r)
	}
	newJobID = randomJobID
	executable = func() (string, error) { return "", errors.New("no self") }
	if r := start(); r.ErrorCode != "workspace_rejected" {
		t.Fatal(r)
	}
	executable = originalExecutable
	spawnDetached = func(*exec.Cmd) error { return errors.New("spawn failed") }
	if r := start(); r.ErrorCode != "workspace_rejected" {
		t.Fatal(r)
	}
	if entries, _ := os.ReadDir(jobs); len(entries) != 1 {
		t.Fatal("failed starts must not leave records", entries)
	}
	t.Setenv("TMPDIR", filepath.Join(directory, "file"))
	if err := os.WriteFile(filepath.Join(directory, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if r := start(); r.ErrorCode != "workspace_rejected" {
		t.Fatal(r)
	}
}

func TestSuperviseFailures(t *testing.T) {
	_, jobs := jobsFixture(t)
	if code := Program(t.Context(), []string{"--supervise", "../x"}, "", nil, nil); code != 65 {
		t.Fatal(code)
	}
	if code := supervise(t.Context(), "eeeeeeeeeeeeeeee"); code != 65 {
		t.Fatal("missing request", code)
	}
	recordJob(t, jobs, "ffffffffffffffff", time.Now().Add(5*time.Second), nil)
	if err := os.MkdirAll(filepath.Join(jobs, "ffffffffffffffff.result", "busy"), 0o700); err != nil {
		t.Fatal(err)
	}
	if code := supervise(t.Context(), "ffffffffffffffff"); code != 74 {
		t.Fatal("result not stored must fail", code)
	}
	if _, err := os.Stat(filepath.Join(jobs, "ffffffffffffffff.result.tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("temporary result left behind", err)
	}
}

func TestBackgroundRequestValidation(t *testing.T) {
	directory, _ := jobsFixture(t)
	far := time.Now().Add(time.Hour).UnixMilli()
	for name, r := range map[string]Request{
		"job on run":  {Argv: []string{"true"}, Job: "aaaaaaaaaaaaaaaa", Deadline: far},
		"bad job id":  {Operation: "status", Job: "../../etc", Deadline: far},
		"status argv": {Operation: "status", Job: "aaaaaaaaaaaaaaaa", Argv: []string{"x"}, Deadline: far},
	} {
		raw, _ := json.Marshal(r)
		if code := Program(t.Context(), []string{"--request"}, directory, bytes.NewReader(raw), io.Discard); code != 65 {
			t.Fatal(name, code)
		}
	}
	for name, r := range map[string]Request{
		"start too long":  {Operation: "start", Argv: []string{"true"}, Deadline: time.Now().Add((MaxBackgroundSeconds + 30) * time.Second).UnixMilli()},
		"start no dir":    {Operation: "start", Argv: []string{"true"}, CWD: "missing", Deadline: time.Now().Add(time.Minute).UnixMilli()},
		"run past 2 mins": {Argv: []string{"true"}, Deadline: time.Now().Add(5 * time.Minute).UnixMilli()},
	} {
		if r := runRequest(t, directory, r); r.ErrorCode != "workspace_rejected" {
			t.Fatal(name, r)
		}
	}
}

func TestReapCollectsExitedChildren(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { reapChildren(ctx); close(done) }()
	time.Sleep(20 * time.Millisecond)
	child := exec.Command("true")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	pid := child.Process.Pid
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(filepath.Join("/proc", strconv.Itoa(pid))); errors.Is(err, os.ErrNotExist) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if _, err := os.Stat(filepath.Join("/proc", strconv.Itoa(pid))); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("exited child was not reaped", err)
	}
	reap()
}
