package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
	"time"
)

func configuredPolicies(config orchestrator.ServiceConfig) (orchestrator.Policy, orchestrator.CacheAuthorizer, *orchestrator.CacheOptions, error) {
	var policy orchestrator.Policy
	var cacheAuthorizer orchestrator.CacheAuthorizer
	if len(config.Policy) > 0 {
		p, e := parse(config.Policy)
		if e != nil {
			return nil, nil, nil, e
		}
		if p.Kind != "http" {
			return nil, nil, nil, fmt.Errorf("policy kind must be http")
		}
		provider, e := remote(p)
		if e != nil {
			return nil, nil, nil, e
		}
		policy, cacheAuthorizer = provider, provider
	}
	cache, e := configuredCache(config.ResultCache)
	return policy, cacheAuthorizer, cache, e
}

func configuredCache(config *orchestrator.CacheConfig) (*orchestrator.CacheOptions, error) {
	if config == nil || !config.Enabled {
		return nil, nil
	}
	if config.TTLSeconds < 0 || config.TTLSeconds > 30 {
		return nil, fmt.Errorf("cache lifetime exceeds supported envelope")
	}
	entries, bytes, seconds := config.Entries, config.Bytes, config.TTLSeconds
	if entries == 0 {
		entries = 128
	}
	if bytes == 0 {
		bytes = 1 << 20
	}
	if seconds == 0 {
		seconds = 5
	}
	return &orchestrator.CacheOptions{Entries: entries, Bytes: bytes, TTL: time.Duration(seconds) * time.Second}, nil
}

func configuredDispatchGuard(raw json.RawMessage) (orchestrator.DispatchGuard, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	p, err := parseDispatchGuard(raw)
	if err != nil {
		return nil, err
	}
	if p.Kind != "http" {
		return nil, fmt.Errorf("dispatch guard kind must be http")
	}
	service, err := remote(p)
	if err != nil {
		return nil, err
	}
	return &adapters.DispatchGuard{Remote: service, RequireWriteApproval: p.RequireWriteApproval, RequireDurableAudit: p.RequireDurableAudit}, nil
}

func parseDispatchGuard(raw json.RawMessage) (providerConfig, error) {
	var p providerConfig
	if _, err := jsonlimit.Decode(raw, jsonlimit.Limits{Bytes: 64 << 10, Depth: 16, Nodes: 4096, Collection: 512, NumberBytes: 32, Exponent: 0}); err != nil {
		return p, fmt.Errorf("invalid dispatch guard configuration")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&p) != nil {
		return p, fmt.Errorf("invalid dispatch guard fields")
	}
	return p, nil
}
