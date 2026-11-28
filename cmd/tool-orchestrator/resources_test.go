package main

import (
	"context"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"os"
	"path/filepath"
	"testing"
)

func TestServiceMemoryTargetsAreFinite(t *testing.T) {
	for _, value := range []int{0, 32, 96, 8192} {
		target, e := memoryTarget(orchestrator.ServiceConfig{MemoryTargetMiB: value})
		if e != nil || target <= 0 || target > 8192<<20 {
			t.Fatal(target, e)
		}
	}
	for _, value := range []int{-1, 31, 8193} {
		if _, e := memoryTarget(orchestrator.ServiceConfig{MemoryTargetMiB: value}); e == nil {
			t.Fatal("unbounded target")
		}
	}
	file := filepath.Join(t.TempDir(), "config.json")
	if e := os.WriteFile(file, []byte(`{"memory_target_mib":-1}`), 0600); e != nil {
		t.Fatal(e)
	}
	if e := run(context.Background(), []string{file}); e == nil {
		t.Fatal("invalid process budget")
	}
}
