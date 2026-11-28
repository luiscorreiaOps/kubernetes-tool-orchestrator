package main

import (
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func memoryTarget(c orchestrator.ServiceConfig) (int64, error) {
	target := c.MemoryTargetMiB
	if target == 0 {
		target = 96
	}
	if target < 32 || target > 8192 {
		return 0, fmt.Errorf("memory_target_mib must be between 32 and 8192")
	}
	return int64(target) << 20, nil
}
