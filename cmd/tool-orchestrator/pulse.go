package main

import (
	"context"
	"encoding/json"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// modeTargets are the fixed target aliases of the single-target modes.
var modeTargets = map[string]struct {
	alias string
	info  pulse.TargetInfo
}{"cli-controller": {"cli", pulse.TargetInfo{Kind: pulse.KindCLI}}, "internet-tools": {"internet", pulse.TargetInfo{Kind: pulse.KindInternet}}}

// configuredPulse builds the optional operational-health registry. Targets
// come from the `targets` block, or from the mode's fixed target alias.
func configuredPulse(c orchestrator.ServiceConfig) (*pulse.Registry, error) {
	if c.Pulse == nil || !c.Pulse.Enabled {
		return nil, nil
	}
	targets := map[string]pulse.TargetInfo{}
	if target, ok := modeTargets[c.Mode]; ok {
		targets[target.alias] = target.info
	}
	if len(c.Targets) > 0 {
		var configured map[string]adapters.Target
		if e := json.Unmarshal(c.Targets, &configured); e != nil {
			return nil, e
		}
		for alias, t := range configured {
			targets[alias] = pulse.TargetInfo{Kind: t.Kind, URL: t.URL}
		}
	}
	if url, ok := standardTarget(c); ok {
		targets[orchestrator.StandardTargetAlias] = pulse.TargetInfo{Kind: pulse.KindTool, URL: url}
	}
	if url, ok := scheduleTarget(c); ok {
		targets[orchestrator.ScheduleTargetAlias] = pulse.TargetInfo{Kind: pulse.KindTool, URL: url}
	}
	lister, e := adapters.NewMCPToolLister(c.Outbound)
	if e != nil {
		return nil, e
	}
	return pulse.New(c.Pulse, pulse.Options{Outbound: c.Outbound, Targets: targets, MCP: lister})
}

func pulseBackground(registry *pulse.Registry) func(context.Context) {
	if registry == nil {
		return nil
	}
	return registry.Run
}
