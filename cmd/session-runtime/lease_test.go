package main

import (
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func leaseInput(command ...string) []string {
	return append([]string{"--deadline-unix-ms", strconv.FormatInt(time.Now().Add(time.Minute).UnixMilli(), 10), "--"}, command...)
}

func TestExecutionLeaseRejectsInvalidOrUnboundedInput(t *testing.T) {
	for _, input := range [][]string{
		nil, {"--", "echo"}, {"--deadline-unix-ms", "bad", "--", "echo"},
		{"--deadline-unix-ms", "1", "--", "echo"},
		{"--deadline-unix-ms", strconv.FormatInt(time.Now().Add(121*time.Second).UnixMilli(), 10), "--", "echo"},
		leaseInput("echo", strings.Repeat("x", 16385)), leaseInput("echo", "\x00"),
	} {
		if _, _, e := leaseArguments(input); e == nil {
			t.Fatal("invalid execution lease accepted")
		}
	}
	args, deadline, e := leaseArguments(leaseInput("echo", "hello"))
	if e != nil || len(args) != 2 || !deadline.After(time.Now()) {
		t.Fatal(args, deadline, e)
	}
}

func TestRuntimeDeadlineStopsReportingUnfinishedWork(t *testing.T) {
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	command := func([]string) (string, string, int) { close(started); <-release; close(finished); return "late", "", 0 }
	result := make(chan int, 1)
	go func() {
		_, _, code := runBeforeDeadline(nil, time.Now().Add(50*time.Millisecond), command)
		result <- code
	}()
	<-started
	if code := <-result; code != 124 {
		t.Fatal(code)
	}
	close(release)
	<-finished
}

func TestExpiredLeaseCannotStartWork(t *testing.T) {
	command := func([]string) (string, string, int) { t.Error("expired command started"); return "", "", 0 }
	deadline := time.Now().Add(-time.Second)
	if _, _, code := runBeforeDeadline(nil, deadline, command); code != 124 {
		t.Fatal(code)
	}
	if result := commandBeforeDeadline(nil, deadline, command); result.code != 124 {
		t.Fatal(result)
	}
	late := commandBeforeDeadline(nil, time.Now().Add(time.Millisecond), func([]string) (string, string, int) { time.Sleep(2 * time.Millisecond); return "late", "", 0 })
	if late.code != 124 {
		t.Fatal(late)
	}
}

func TestMainRejectsMissingLeaseWithoutExecuting(t *testing.T) {
	oldArgs, oldWrite, oldLimit, oldExit := os.Args, writeFile, setLimit, exitProcess
	t.Cleanup(func() { os.Args = oldArgs; writeFile = oldWrite; setLimit = oldLimit; exitProcess = oldExit })
	os.Args = []string{"tool-orchestrator-session-runtime", "--", "echo"}
	setLimit = func(int, *syscall.Rlimit) error { return nil }
	writeFile = func(string, []byte, os.FileMode) error { return nil }
	code := -1
	exitProcess = func(value int) { code = value }
	main()
	if code != 124 {
		t.Fatal(code)
	}
}
