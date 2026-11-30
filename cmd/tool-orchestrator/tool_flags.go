package main

import (
	"fmt"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/catalog/toolflags"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

type toolFlagsConfig struct {
	Kind          string   `json:"kind"`
	Environment   string   `json:"environment"`
	Directory     string   `json:"directory,omitempty"`
	RefreshMS     int      `json:"refresh_ms,omitempty"`
	RequiredTools []string `json:"required_tools,omitempty"`
	Endpoint      string   `json:"endpoint,omitempty"`
	TokenEnv      string   `json:"token_env,omitempty"`
	TokenFile     string   `json:"token_file,omitempty"`
}

func configuredToolFlags(c orchestrator.ServiceConfig) (orchestrator.ToolFlags, []string, error) {
	if len(c.ToolFlags) == 0 {
		return nil, nil, nil
	}
	var config toolFlagsConfig
	if len(c.ToolFlags) > 64<<10 || toolflags.Decode(c.ToolFlags, &config) != nil || !orchestrator.ValidText(config.Environment, 128) || len(config.RequiredTools) > orchestrator.MaxTools {
		return nil, nil, fmt.Errorf("invalid tool flag configuration")
	}
	seen := map[string]bool{}
	for _, id := range config.RequiredTools {
		if !orchestrator.ValidText(id, 128) || seen[id] {
			return nil, nil, fmt.Errorf("invalid required flag tool")
		}
		seen[id] = true
	}
	switch config.Kind {
	case "file":
		if config.Endpoint != "" || config.TokenEnv != "" || config.TokenFile != "" {
			return nil, nil, fmt.Errorf("file flags cannot configure a remote")
		}
		refresh := config.RefreshMS
		if refresh == 0 {
			refresh = 250
		}
		source, err := toolflags.NewFileSource(config.Directory, config.Environment, time.Duration(refresh)*time.Millisecond)
		return source, config.RequiredTools, err
	case "http":
		if config.Directory != "" || config.RefreshMS != 0 || (config.TokenEnv == "") == (config.TokenFile == "") {
			return nil, nil, fmt.Errorf("HTTP flags require one service credential and no file refresh")
		}
		source, err := remote(providerConfig{Kind: "http", Endpoint: config.Endpoint, TokenEnv: config.TokenEnv, TokenFile: config.TokenFile, Outbound: c.Outbound})
		if err != nil {
			return nil, nil, err
		}
		return &adapters.RemoteToolFlags{Remote: source, Environment: config.Environment}, config.RequiredTools, nil
	default:
		return nil, nil, fmt.Errorf("tool flags kind must be file or http")
	}
}
