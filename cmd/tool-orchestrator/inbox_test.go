package main

import (
	"context"
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/inbox"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func inboxConfig(t *testing.T) (orchestrator.ServiceConfig, inbox.Config) {
	t.Helper()
	config := configFixture(t)
	directory := t.TempDir()
	if e := os.Chmod(directory, 0700); e != nil {
		t.Fatal(e)
	}
	key := filepath.Join(t.TempDir(), "inbox.key")
	if e := os.WriteFile(key, make([]byte, 32), 0600); e != nil {
		t.Fatal(e)
	}
	settings := inbox.Config{Directory: directory, KeyFile: key, Capacity: 16, RetentionSeconds: 60}
	config.Mode = "durable-coordinator"
	config.DurableInbox = raw(settings)
	return config, settings
}

func TestDurableCoordinatorBootstrapAndCleanup(t *testing.T) {
	config, _ := inboxConfig(t)
	handler, e := build(config)
	if e != nil {
		t.Fatal(e)
	}
	server := handler.(*orchestrator.Server)
	if server.InvocationHandler == nil || server.Cleanup == nil || server.Background == nil {
		t.Fatal("coordinator not wired")
	}
	previous := listenTCP
	t.Cleanup(func() { listenTCP = previous })
	listenTCP = func(string, string) (net.Listener, error) { return failedListener{}, nil }
	if e = runService(context.Background(), ":0", server); e == nil {
		t.Fatal("listener error hidden")
	}
	handler, e = build(config)
	if e != nil {
		t.Fatal("writer lock not released", e)
	}
	handler.(*orchestrator.Server).Cleanup()
	handler.(*orchestrator.Server).Core.Close()
}

func TestDurableCoordinatorRejectsUnsafeConfiguration(t *testing.T) {
	config, settings := inboxConfig(t)
	for _, mutate := range []func(*orchestrator.ServiceConfig){
		func(c *orchestrator.ServiceConfig) { c.DurableInbox = nil },
		func(c *orchestrator.ServiceConfig) { c.Mode = "tool-api" },
		func(c *orchestrator.ServiceConfig) {
			c.DurableInbox = json.RawMessage(strings.Repeat("x", (16<<10)+1))
		},
		func(c *orchestrator.ServiceConfig) { c.DurableInbox = json.RawMessage(`{"unknown":true}`) },
		func(c *orchestrator.ServiceConfig) {
			c.DurableInbox = append(append([]byte{}, c.DurableInbox...), []byte(` {}`)...)
		},
		func(c *orchestrator.ServiceConfig) {
			variant := settings
			variant.KeyFile = "/does-not-exist"
			c.DurableInbox = raw(variant)
		},
		func(c *orchestrator.ServiceConfig) {
			variant := settings
			variant.Directory = "/does-not-exist"
			c.DurableInbox = raw(variant)
		},
		func(c *orchestrator.ServiceConfig) {
			variant := settings
			variant.Capacity = 0
			c.DurableInbox = raw(variant)
		},
	} {
		variant := config
		mutate(&variant)
		if h, e := build(variant); e == nil {
			h.(*orchestrator.Server).Cleanup()
			h.(*orchestrator.Server).Core.Close()
			t.Fatal("unsafe coordinator configuration")
		}
	}
	if _, e := inboxKey(t.TempDir()); e == nil {
		t.Fatal("directory accepted as key")
	}
	for _, body := range [][]byte{nil, make([]byte, 31), make([]byte, 33)} {
		if e := os.WriteFile(settings.KeyFile, body, 0600); e != nil {
			t.Fatal(e)
		}
		if _, e := inboxKey(settings.KeyFile); e == nil {
			t.Fatal("wrong key size")
		}
	}
}
