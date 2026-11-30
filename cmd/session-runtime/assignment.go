package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/sandbox"
	"io"
	"os"
	"strconv"
	"time"
)

// A warm session pod starts with no owner and no command. The controller writes
// exactly one assignment into a pod annotation, which the kubelet projects into
// this read-only downward API file. The pod has no network access, so the file
// is the only input channel; it cannot be rewritten after admission.
const assignmentPath = "/assignment/request"
const maximumAssignmentBytes = 20 << 10
const maximumIdleWindow = 300 * time.Second
const assignmentPoll = 25 * time.Millisecond

var readAssignment = func(path string) ([]byte, error) {
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(io.LimitReader(f, maximumAssignmentBytes+1))
}
var pause = time.Sleep

// awaitAssignment returns lease-validated argv, or idle=true when the idle
// window ended without an assignment.
func awaitAssignment(args []string) (argv []string, deadline time.Time, idle bool, err error) {
	if len(args) != 3 || args[0] != "--await-assignment" || args[1] != "--idle-deadline-unix-ms" {
		return nil, time.Time{}, false, fmt.Errorf("bounded idle window required")
	}
	milliseconds, e := strconv.ParseInt(args[2], 10, 64)
	idleDeadline := time.UnixMilli(milliseconds)
	if e != nil || !idleDeadline.After(time.Now()) || idleDeadline.After(time.Now().Add(maximumIdleWindow+time.Minute)) {
		return nil, time.Time{}, false, fmt.Errorf("idle window expired or outside allowed range")
	}
	for {
		content, e := readAssignment(assignmentPath)
		if e == nil && len(bytes.TrimSpace(content)) > 0 {
			argv, deadline, err = decodeAssignment(content)
			return argv, deadline, false, err
		}
		// One final read after the idle deadline closes the race with a late
		// assignment; the controller also stops assigning five seconds earlier.
		if !time.Now().Before(idleDeadline) {
			return nil, time.Time{}, true, nil
		}
		pause(assignmentPoll)
	}
}

func decodeAssignment(content []byte) ([]string, time.Time, error) {
	if len(content) > maximumAssignmentBytes {
		return nil, time.Time{}, fmt.Errorf("assignment exceeds envelope")
	}
	var assignment struct {
		DeadlineUnixMS int64    `json:"deadline_unix_ms"`
		Argv           []string `json:"argv"`
	}
	decoder := json.NewDecoder(bytes.NewReader(content))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&assignment) != nil || len(assignment.Argv) == 0 || len(assignment.Argv) > 32 {
		return nil, time.Time{}, fmt.Errorf("invalid assignment")
	}
	// The same lease validation as a cold session: bounded window and argv.
	return leaseArguments(append([]string{sandbox.DeadlineFlag, strconv.FormatInt(assignment.DeadlineUnixMS, 10), "--"}, assignment.Argv...))
}
