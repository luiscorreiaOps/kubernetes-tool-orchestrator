package workspace

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

// Program has no listening socket and receives commands only over authenticated
// Kubernetes exec. The serving process never writes command output to pod logs.
func Program(ctx context.Context, args []string, directory string, input io.Reader, output io.Writer) int {
	if len(args) == 1 && args[0] == "--healthcheck" {
		return 0
	}
	if len(args) == 2 && args[0] == "--serve" {
		seconds, err := strconv.Atoi(args[1])
		if err != nil || seconds < 60 || seconds > 3600 {
			return 64
		}
		lease, cancel := context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
		defer cancel()
		// As the container's first process, the lease holder also reaps the
		// background supervisors and escaped descendants reparented to it.
		go reapChildren(lease)
		<-lease.Done()
		return 0
	}
	if len(args) == 2 && args[0] == "--supervise" {
		return supervise(ctx, args[1])
	}
	if isTransfer(args) {
		return transfer(args, directory, input, output)
	}
	if isSnapshot(args) {
		return snapshot(args, directory, input, output)
	}
	if len(args) != 1 || args[0] != "--request" {
		return 64
	}
	raw, err := io.ReadAll(io.LimitReader(input, MaxRequestBytes+1))
	if err != nil {
		return 65
	}
	request, err := Decode(raw)
	if err != nil {
		return 65
	}
	result, err := Handle(ctx, directory, request)
	if err != nil {
		// The request reached a healthy runner and was rejected in a controlled
		// way. A normal command result preserves the workspace and exposes no
		// filesystem paths or downstream exception text.
		result = Result{ExitCode: 1, ErrorCode: "workspace_rejected"}
	}
	if json.NewEncoder(output).Encode(result) != nil {
		return 74
	}
	return 0
}

// reapChildren collects exited children on every SIGCHLD until ctx ends, so
// finished background supervisors do not accumulate as zombies.
func reapChildren(ctx context.Context) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGCHLD)
	defer signal.Stop(signals)
	for {
		select {
		case <-ctx.Done():
			return
		case <-signals:
			reap()
		}
	}
}

func reap() {
	for {
		var status syscall.WaitStatus
		if pid, err := syscall.Wait4(-1, &status, syscall.WNOHANG, nil); pid <= 0 || err != nil {
			return
		}
	}
}
