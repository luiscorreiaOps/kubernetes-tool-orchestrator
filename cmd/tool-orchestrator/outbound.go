package main

import (
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func inheritOutbound(c orchestrator.ServiceConfig) orchestrator.ServiceConfig {
	if !c.Outbound.Configured() {
		return c
	}
	ports := []*json.RawMessage{&c.Registry, &c.Auth, &c.Credentials, &c.Policy, &c.DispatchGuard, &c.InternetPolicy, &c.TaskPolicy}
	for _, port := range ports {
		*port = providerOutbound(*port, c.Outbound, true)
	}
	return c
}

func providerOutbound(raw json.RawMessage, fallback egress.Config, upstream bool) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	p, e := parse(raw)
	if e != nil {
		return raw
	} // The original provider parser reports invalid input.
	p.Outbound = p.Outbound.Or(fallback)
	if p.Kind == "kubernetes" && upstream {
		p.Upstream = providerOutbound(p.Upstream, p.Outbound, false)
	}
	encoded, _ := json.Marshal(p)
	return encoded
}
