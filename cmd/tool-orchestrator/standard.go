package main

import (
	"fmt"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/standard"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// configuredStandards enables GetStandard (tool-api mode only): the profiles
// and the client of the isolated validator service.
func configuredStandards(c orchestrator.ServiceConfig) (*standard.Service, error) {
	if len(c.Standards) == 0 {
		return nil, nil
	}
	if c.Mode != "tool-api" {
		return nil, fmt.Errorf("standards is available in tool-api mode only")
	}
	var config standard.Config
	if e := strictUnmarshal(c.Standards, &config); e != nil {
		return nil, fmt.Errorf("invalid standards: %w", e)
	}
	if _, e := orchestrator.ReadScheduleToken(config.ServiceTokenFile); e != nil {
		return nil, fmt.Errorf("standards.service_token_file must hold a token of 32 to 4096 bytes")
	}
	return standard.New(config, c.Outbound, c.Environment)
}

// standardTarget adds the Pulse target of the validator calls.
func standardTarget(c orchestrator.ServiceConfig) (string, bool) {
	var config standard.Config
	if c.Mode != "tool-api" || len(c.Standards) == 0 || strictUnmarshal(c.Standards, &config) != nil {
		return "", false
	}
	return config.ValidatorURL, true
}
