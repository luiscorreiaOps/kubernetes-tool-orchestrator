// The reference image contains ONLY this executable: no shell, interpreter,
// package manager, cloud SDK or subprocess execution facility.
//
// Command tool-orchestrator-session-runtime is the single executable inside KTO
// CLI session pods.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/sandbox"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

var createFile = func(path string) (io.WriteCloser, error) { return os.Create(path) }
var writeFile = os.WriteFile
var statFile = os.Stat
var getLimit = syscall.Getrlimit
var setLimit = syscall.Setrlimit
var exitProcess = os.Exit
var dialTCP = net.DialTimeout
var changeUID = syscall.Setuid
var createNamespace = syscall.Unshare
var mountFilesystem = syscall.Mount

func boundaryProbe() string {
	// Fixed probes only: callers cannot supply a syscall number, mount, or UID.
	checks := map[string]bool{
		"uid_change_denied":              changeUID(0) != nil,
		"user_namespace_creation_denied": createNamespace(syscall.CLONE_NEWUSER) != nil,
		"mount_denied":                   mountFilesystem("none", "/work", "tmpfs", 0, "size=4096") != nil,
		"process_limit_raise_denied":     setLimit(6, &syscall.Rlimit{Cur: 64, Max: 64}) != nil,
	}
	encoded, _ := json.Marshal(checks)
	return string(encoded)
}

func run(args []string) (string, string, int) {
	if len(args) == 0 {
		return "", "command required", 64
	}
	switch args[0] {
	case "echo":
		return strings.Join(args[1:], " "), "", 0
	case "sha256":
		return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(args[1:], " ")))), "", 0
	case "sleep":
		return sleepCommand(args)
	case "fail":
		return "", "approved command failure", 17
	case "flood":
		return strings.Repeat("x", 65536), strings.Repeat("y", 65536), 0
	case "disk":
		return diskCommand(args)
	case "probe":
		return environmentProbe(args)
	case "network_probe":
		return networkProbe(args)
	case "boundary_probe":
		return boundaryProbe(), "", 0
	default:
		return "", "executable not in image allowlist", 126
	}
}
func sleepCommand(args []string) (string, string, int) {
	if len(args) != 2 {
		return "", "sleep requires seconds", 64
	}
	seconds, e := strconv.Atoi(args[1])
	if e != nil || seconds < 0 || seconds > 120 {
		return "", "invalid duration", 64
	}
	time.Sleep(time.Duration(seconds) * time.Second)
	return "done", "", 0
}

func diskCommand(args []string) (string, string, int) {
	if len(args) != 2 {
		return "", "disk requires bytes", 64
	}
	size, e := strconv.Atoi(args[1])
	if e != nil || size < 0 || size > 32<<20 {
		return "", "invalid disk probe size", 64
	}
	f, e := createFile("/work/probe")
	if e != nil {
		return "", "workspace unavailable", 1
	}
	defer func() { _ = f.Close() }()
	block := make([]byte, 65536)
	for written := 0; written < size; {
		n, e := f.Write(block)
		written += n
		if e != nil {
			return fmt.Sprintf("written=%d", written), "disk limit reached", 28
		}
	}
	return "written", "", 0
}

func environmentProbe(args []string) (string, string, int) {
	_, sa := statFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
	rootErr := writeFile("/root-write-probe", []byte("probe"), 0600)
	hasCloudIdentity := false
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "AWS_") || strings.HasPrefix(entry, "AZURE_") || strings.HasPrefix(entry, "GOOGLE_") || strings.HasPrefix(entry, "GCLOUD_") || strings.HasPrefix(entry, "OCI_") {
			hasCloudIdentity = true
		}
	}
	var limits syscall.Rlimit
	_ = getLimit(6, &limits)
	result, _ := json.Marshal(map[string]any{"service_account_token_present": sa == nil, "cloud_credential_environment_present": hasCloudIdentity, "root_read_only": rootErr != nil, "nproc_soft": limits.Cur, "uid": os.Getuid()})
	return string(result), "", 0
}

// probeTargets returns fixed destinations. The Kubernetes API address comes from
// the kubelet-injected service variables, so the probe checks the real cluster
// (kind, EKS, or other) instead of one distribution's default service CIDR.
func probeTargets() map[string]string {
	api := "10.96.0.1:443"
	if host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT"); host != "" && port != "" {
		api = net.JoinHostPort(host, port)
	}
	return map[string]string{"kubernetes_api": api, "cloud_metadata": "169.254.169.254:80", "public_internet": "1.1.1.1:443"}
}

func networkProbe(args []string) (string, string, int) {
	results := map[string]bool{}
	for name, address := range probeTargets() {
		connection, e := dialTCP("tcp", address, 250*time.Millisecond)
		results[name] = e == nil
		if e == nil {
			_ = connection.Close()
		}
	}
	encoded, _ := json.Marshal(results)
	return string(encoded), "", 0
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--healthcheck" {
		_, _, code := run([]string{"sha256", "self-test"})
		exitProcess(code)
		return
	}
	// RLIMIT_NPROC complements the node's podPidsLimit; the reference binary
	// never spawns subprocesses. No shell/exec path is reachable from argv.
	if e := setLimit(6, &syscall.Rlimit{Cur: 32, Max: 32}); e != nil {
		exitProcess(125)
		return
	}
	var args []string
	var deadline time.Time
	var leaseError error
	if len(os.Args) > 1 && os.Args[1] == "--await-assignment" {
		var idle bool
		args, deadline, idle, leaseError = awaitAssignment(os.Args[1:])
		if idle {
			// An unassigned warm pod ends quietly; it never ran a command.
			exitProcess(0)
			return
		}
	} else {
		args, deadline, leaseError = leaseArguments(os.Args[1:])
	}
	out, stderr, code := "", "", 124
	if leaseError != nil {
		stderr = leaseError.Error()
	} else {
		out, stderr, code = runBeforeDeadline(args, deadline, run)
	}
	if e := writeFile("/result/termination.json", sandbox.Encode(out, stderr, code, 1024, nil), 0600); e != nil {
		exitProcess(125)
		return
	}
	// The controller reads termination status; container logs contain no output.
	exitProcess(code)
}
