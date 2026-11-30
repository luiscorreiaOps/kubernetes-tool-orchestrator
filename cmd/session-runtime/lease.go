package main

import (
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/sandbox"
	"strconv"
	"strings"
	"time"
)

func leaseArguments(args []string) ([]string, time.Time, error) {
	if len(args) < 4 || len(args) > 35 || args[0] != sandbox.DeadlineFlag || args[2] != "--" {
		return nil, time.Time{}, fmt.Errorf("bounded execution lease required")
	}
	milliseconds, e := strconv.ParseInt(args[1], 10, 64)
	if e != nil {
		return nil, time.Time{}, fmt.Errorf("invalid execution lease")
	}
	deadline := time.UnixMilli(milliseconds)
	now := time.Now()
	if !deadline.After(now) || deadline.After(now.Add(120*time.Second)) {
		return nil, time.Time{}, fmt.Errorf("execution lease expired or outside allowed window")
	}
	size := 0
	for _, arg := range args[3:] {
		size += len(arg)
		if strings.ContainsRune(arg, 0) {
			return nil, time.Time{}, fmt.Errorf("invalid argument")
		}
	}
	if size > 16384 {
		return nil, time.Time{}, fmt.Errorf("argument envelope exceeded")
	}
	return args[3:], deadline, nil
}

type commandResult struct {
	out, stderr string
	code        int
}

func runBeforeDeadline(args []string, deadline time.Time, command func([]string) (string, string, int)) (string, string, int) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return "", "execution lease expired", 124
	}
	result := make(chan commandResult, 1)
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	go func() { result <- commandBeforeDeadline(args, deadline, command) }()
	select {
	case completed := <-result:
		return completed.out, completed.stderr, completed.code
	case <-timer.C:
		return "", "execution deadline reached", 124
	}
}

func commandBeforeDeadline(args []string, deadline time.Time, command func([]string) (string, string, int)) commandResult {
	if !time.Now().Before(deadline) {
		return commandResult{"", "execution lease expired", 124}
	}
	out, stderr, code := command(args)
	if time.Now().After(deadline) {
		return commandResult{"", "execution deadline reached", 124}
	}
	return commandResult{out, stderr, code}
}
