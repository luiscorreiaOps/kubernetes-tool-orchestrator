package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/inbox"
	"io"
	"os"
)

func attachInbox(c orchestrator.ServiceConfig, server *orchestrator.Server) error {
	if c.Mode != "durable-coordinator" || len(c.DurableInbox) > 16<<10 {
		return fmt.Errorf("durable inbox requires a separate coordinator profile")
	}
	var config inbox.Config
	decoder := json.NewDecoder(bytes.NewReader(c.DurableInbox))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&config) != nil {
		return fmt.Errorf("invalid durable inbox configuration")
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return fmt.Errorf("unexpected trailing inbox configuration")
	}
	key, e := inboxKey(config.KeyFile)
	if e != nil {
		return e
	}
	defer clear(key)
	journal, e := inbox.OpenFileJournal(config.Directory, key)
	if e != nil {
		return e
	}
	service, e := inbox.New(server.Core, journal, config)
	if e != nil {
		_ = journal.Close()
		return e
	}
	server.InvocationHandler = service.Handle
	server.ExtraMetrics = combineMetrics(server.ExtraMetrics, service.Metrics)
	server.Background = combineBackground(server.Background, service.Run)
	server.Cleanup = func() { _ = service.Close() }
	return nil
}

func inboxKey(path string) ([]byte, error) {
	file, e := os.Open(path)
	if e != nil {
		return nil, fmt.Errorf("inbox encryption key unavailable")
	}
	defer func() { _ = file.Close() }()
	key, e := io.ReadAll(io.LimitReader(file, 33))
	if e != nil || len(key) != 32 {
		clear(key)
		return nil, fmt.Errorf("inbox encryption key must contain exactly 32 bytes")
	}
	return key, nil
}
