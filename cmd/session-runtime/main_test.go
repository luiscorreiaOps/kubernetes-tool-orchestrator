package main

import (
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

type testWriter struct{ fail bool }

func (w testWriter) Write(b []byte) (int, error) {
	if w.fail {
		return 0, errors.New("disk full")
	}
	return len(b), nil
}
func (testWriter) Close() error { return nil }
func TestApprovedCommands(t *testing.T) {
	for _, test := range []struct {
		args []string
		exit int
	}{{nil, 64}, {[]string{"echo", "hello"}, 0}, {[]string{"sha256", "hello"}, 0}, {[]string{"sleep"}, 64}, {[]string{"sleep", "bad"}, 64}, {[]string{"sleep", "0"}, 0}, {[]string{"fail"}, 17}, {[]string{"flood"}, 0}, {[]string{"disk"}, 64}, {[]string{"disk", "bad"}, 64}, {[]string{"/bin/sh", "-c", "evil"}, 126}} {
		_, _, code := run(test.args)
		if code != test.exit {
			t.Fatal(test.args, code)
		}
	}
	original := createFile
	t.Cleanup(func() { createFile = original })
	// Exercise the real filesystem provider without writing outside the workspace.
	if f, e := createFile(t.TempDir() + "/file"); e != nil {
		t.Fatal(e)
	} else {
		_ = f.Close()
	}
	createFile = func(string) (io.WriteCloser, error) { return nil, errors.New("read-only") }
	if _, _, code := run([]string{"disk", "100"}); code != 1 {
		t.Fatal(code)
	}
	createFile = func(string) (io.WriteCloser, error) { return testWriter{fail: true}, nil }
	if _, _, code := run([]string{"disk", "100"}); code != 28 {
		t.Fatal(code)
	}
	createFile = func(string) (io.WriteCloser, error) { return testWriter{}, nil }
	if _, _, code := run([]string{"disk", "100"}); code != 0 {
		t.Fatal(code)
	}
}
func TestProbeTargetsUseClusterServiceAddress(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "172.20.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	if got := probeTargets()["kubernetes_api"]; got != "172.20.0.1:443" {
		t.Fatal(got)
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	if got := probeTargets()["kubernetes_api"]; got != "10.96.0.1:443" {
		t.Fatal(got)
	}
}
func TestFixedNetworkProbe(t *testing.T) {
	old := dialTCP
	t.Cleanup(func() { dialTCP = old })
	dialTCP = func(string, string, time.Duration) (net.Conn, error) { return nil, errors.New("blocked") }
	if out, _, _ := run([]string{"network_probe"}); strings.Contains(out, "true") {
		t.Fatal(out)
	}
	dialTCP = func(string, string, time.Duration) (net.Conn, error) {
		a, b := net.Pipe()
		_ = b.Close()
		return a, nil
	}
	if out, _, _ := run([]string{"network_probe"}); strings.Contains(out, "false") {
		t.Fatal(out)
	}
}
func TestProbeAndMainBoundaries(t *testing.T) {
	oldWrite, oldSet, oldExit, oldArgs := writeFile, setLimit, exitProcess, os.Args
	t.Cleanup(func() { writeFile = oldWrite; setLimit = oldSet; exitProcess = oldExit; os.Args = oldArgs })
	t.Setenv("AWS_FAKE_TEST", "not-a-credential")
	out, _, code := run([]string{"probe"})
	if code != 0 || !strings.Contains(out, "true") {
		t.Fatal(out, code)
	}
	setLimit = func(int, *syscall.Rlimit) error { return nil }
	writeFile = func(string, []byte, os.FileMode) error { return nil }
	exit := -1
	exitProcess = func(code int) { exit = code }
	os.Args = []string{"tool-orchestrator-session-runtime", "--healthcheck"}
	main()
	if exit != 0 {
		t.Fatal("static executable self-test failed")
	}
	os.Args = []string{"tool-orchestrator-session-runtime", "--deadline-unix-ms", strconv.FormatInt(time.Now().Add(time.Minute).UnixMilli(), 10), "--", "echo", "token=sensitive"}
	main()
	if exit != 0 {
		t.Fatal(exit)
	}
	os.Args = []string{"tool-orchestrator-session-runtime", "--deadline-unix-ms", strconv.FormatInt(time.Now().Add(time.Minute).UnixMilli(), 10), "--", "fail"}
	main()
	if exit != 17 {
		t.Fatal(exit)
	}
	writeFile = func(string, []byte, os.FileMode) error { return errors.New("no result volume") }
	main()
	if exit != 125 {
		t.Fatal(exit)
	}
	setLimit = func(int, *syscall.Rlimit) error { return errors.New("not permitted") }
	main()
	if exit != 125 {
		t.Fatal(exit)
	}
}

func TestBoundaryProbeUsesOnlyFixedTargets(t *testing.T) {
	oldUID, oldNamespace, oldMount, oldLimit := changeUID, createNamespace, mountFilesystem, setLimit
	t.Cleanup(func() {
		changeUID = oldUID
		createNamespace = oldNamespace
		mountFilesystem = oldMount
		setLimit = oldLimit
	})
	changeUID = func(uid int) error {
		if uid != 0 {
			t.Fatal("unexpected UID")
		}
		return syscall.EPERM
	}
	createNamespace = func(flags int) error {
		if flags != syscall.CLONE_NEWUSER {
			t.Fatal("unexpected namespace")
		}
		return syscall.EPERM
	}
	mountFilesystem = func(source, target, kind string, flags uintptr, data string) error {
		if source != "none" || target != "/work" || kind != "tmpfs" || flags != 0 || data != "size=4096" {
			t.Fatal("unexpected mount")
		}
		return syscall.EPERM
	}
	setLimit = func(resource int, limit *syscall.Rlimit) error {
		if resource != 6 || limit.Cur != 64 || limit.Max != 64 {
			t.Fatal("unexpected process limit")
		}
		return syscall.EPERM
	}
	out, _, code := run([]string{"boundary_probe"})
	if code != 0 || strings.Contains(out, "false") {
		t.Fatal(out, code)
	}
}
