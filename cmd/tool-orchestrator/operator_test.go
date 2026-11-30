package main

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/catalog/operator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestOptionalCatalogBootstrapDoesNotAffectDefaultMode(t *testing.T) {
	old := newCatalogSource
	t.Cleanup(func() { newCatalogSource = old })
	var sourceCalls atomic.Int32
	newCatalogSource = func(string) (*operator.KubernetesSource, error) {
		sourceCalls.Add(1)
		return nil, errors.New("not configured")
	}
	c := configFixture(t)
	if _, e := build(c); e != nil || sourceCalls.Load() != 0 {
		t.Fatal("default mode acquired Kubernetes credentials", e)
	}
	upstream := c.Registry
	catalogConfig := operator.Config{Namespace: "catalog", TenantID: "tenant-a", RefreshSeconds: 2}
	c.Registry = raw(providerConfig{Kind: "kubernetes", Catalog: catalogConfig, Upstream: upstream})
	if _, e := build(c); e == nil || sourceCalls.Load() != 1 {
		t.Fatal("enabled catalog hid Kubernetes setup error", e)
	}
	newCatalogSource = func(string) (*operator.KubernetesSource, error) {
		return &operator.KubernetesSource{API: "%", Token: func() (string, error) { return "test", nil }}, nil
	}
	handler, e := build(c)
	if e != nil {
		t.Fatal(e)
	}
	server := handler.(*orchestrator.Server)
	if server.Background == nil || server.Ready == nil || server.Ready() {
		t.Fatal("catalog reconciliation was not wired to readiness/lifecycle")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	server.Background(ctx)
	for _, upstream := range []json.RawMessage{json.RawMessage(`{`), raw(providerConfig{Kind: "kubernetes"})} {
		if _, _, _, e = registryProvider(providerConfig{Kind: "kubernetes", Catalog: catalogConfig, Upstream: upstream}); e == nil {
			t.Fatal("invalid upstream accepted")
		}
	}
}

func TestCombinedControllersAreJoinedAndCanceled(t *testing.T) {
	var count atomic.Int32
	work := func(ctx context.Context) { count.Add(1); <-ctx.Done() }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, fn := range []func(context.Context){combineBackground(work, nil), combineBackground(nil, work), combineBackground(work, work)} {
		fn(ctx)
	}
	if count.Load() != 4 {
		t.Fatal("controller lifecycle was not joined", count.Load())
	}
}

func TestCatalogAuditReportsQuarantinedDefinitions(t *testing.T) {
	now := time.Now().UTC()
	clean := catalogAuditEvents(operator.Event{Component: "catalog", Outcome: "catalog_applied", Definitions: 3}, now)
	if len(clean) != 1 || clean[0].ResourceCount != 3 {
		t.Fatal(clean)
	}
	rejected := catalogAuditEvents(operator.Event{Component: "catalog", Outcome: "catalog_applied", Definitions: 2, Rejected: 1}, now)
	if len(rejected) != 2 || rejected[1].Outcome != "catalog_quarantined" || rejected[1].ResourceCount != 1 {
		t.Fatal(rejected)
	}
}
