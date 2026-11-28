package main

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func idleArgs(offset time.Duration) []string {
	return []string{"--await-assignment", "--idle-deadline-unix-ms", strconv.FormatInt(time.Now().Add(offset).UnixMilli(), 10)}
}

func assignment(argv string, offset time.Duration) []byte {
	return []byte(`{"deadline_unix_ms":` + strconv.FormatInt(time.Now().Add(offset).UnixMilli(), 10) + `,"argv":` + argv + `}`)
}

func useAssignment(t *testing.T, read func(string) ([]byte, error)) {
	oldRead, oldPause := readAssignment, pause
	t.Cleanup(func() { readAssignment, pause = oldRead, oldPause })
	readAssignment = read
	pause = func(time.Duration) {}
}

func TestAwaitAssignmentRejectsInvalidIdleWindows(t *testing.T) {
	for _, args := range [][]string{
		{"--await-assignment"},
		{"--await-assignment", "--other", "1"},
		{"--await-assignment", "--idle-deadline-unix-ms", "x"},
		idleArgs(-time.Second),
		idleArgs(time.Hour),
	} {
		if _, _, _, e := awaitAssignment(args); e == nil {
			t.Fatal(args)
		}
	}
}

func TestAwaitAssignmentRunsOnlyAValidatedAssignment(t *testing.T) {
	calls := 0
	useAssignment(t, func(string) ([]byte, error) {
		calls++
		if calls < 3 {
			return []byte("\n"), nil
		}
		return assignment(`["echo","ready"]`, 5*time.Second), nil
	})
	argv, deadline, idle, e := awaitAssignment(idleArgs(time.Minute))
	if e != nil || idle || strings.Join(argv, " ") != "echo ready" || !deadline.After(time.Now()) {
		t.Fatal(argv, idle, e)
	}
	for _, content := range [][]byte{
		[]byte(`{"argv":["echo"],"deadline_unix_ms":1,"image":"other"}`),
		[]byte(`{"argv":[],"deadline_unix_ms":1}`),
		[]byte(strings.Repeat("x", maximumAssignmentBytes+1)),
		assignment(`["echo"]`, -time.Second),
		assignment(`["echo"]`, time.Hour),
	} {
		useAssignment(t, func(string) ([]byte, error) { return content, nil })
		if _, _, _, e := awaitAssignment(idleArgs(time.Minute)); e == nil {
			t.Fatal(string(content[:min(len(content), 80)]))
		}
	}
}

func TestAwaitAssignmentEndsIdleWithoutCommand(t *testing.T) {
	useAssignment(t, func(string) ([]byte, error) { return nil, errors.New("absent") })
	pause = func(time.Duration) { time.Sleep(20 * time.Millisecond) }
	_, _, idle, e := awaitAssignment(idleArgs(60 * time.Millisecond))
	if e != nil || !idle {
		t.Fatal(idle, e)
	}
}

func TestReadAssignmentIsBounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "request")
	if e := os.WriteFile(path, []byte(strings.Repeat("y", maximumAssignmentBytes+100)), 0600); e != nil {
		t.Fatal(e)
	}
	content, e := readAssignment(path)
	if e != nil || len(content) != maximumAssignmentBytes+1 {
		t.Fatal(len(content), e)
	}
	if _, e = readAssignment(filepath.Join(t.TempDir(), "missing")); e == nil {
		t.Fatal("missing assignment accepted")
	}
}

func TestMainWarmModeRunsAssignmentOrExitsIdle(t *testing.T) {
	oldArgs, oldWrite, oldLimit, oldExit := os.Args, writeFile, setLimit, exitProcess
	t.Cleanup(func() { os.Args = oldArgs; writeFile = oldWrite; setLimit = oldLimit; exitProcess = oldExit })
	setLimit = func(int, *syscall.Rlimit) error { return nil }
	written := ""
	writeFile = func(_ string, b []byte, _ os.FileMode) error { written = string(b); return nil }
	code := -1
	exitProcess = func(value int) {
		if code == -1 {
			code = value
		}
	}
	useAssignment(t, func(string) ([]byte, error) { return assignment(`["echo","warm"]`, 5*time.Second), nil })
	os.Args = append([]string{"tool-orchestrator-session-runtime"}, idleArgs(time.Minute)...)
	main()
	if code != 0 || !strings.Contains(written, `"stdout":"warm"`) {
		t.Fatal(code, written)
	}
	code, written = -1, ""
	useAssignment(t, func(string) ([]byte, error) { return nil, errors.New("absent") })
	os.Args = append([]string{"tool-orchestrator-session-runtime"}, "--await-assignment", "--idle-deadline-unix-ms", strconv.FormatInt(time.Now().Add(30*time.Millisecond).UnixMilli(), 10))
	pause = func(time.Duration) { time.Sleep(10 * time.Millisecond) }
	main()
	if code != 0 || written != "" {
		t.Fatal(code, written)
	}
}
