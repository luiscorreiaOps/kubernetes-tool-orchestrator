package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func inventoryBody(items []sessionMetadata, next string) string {
	rows := make([]map[string]any, 0, len(items))
	for _, item := range items {
		rows = append(rows, map[string]any{"metadata": item})
	}
	b, _ := json.Marshal(map[string]any{"metadata": map[string]string{"continue": next}, "items": rows})
	return string(b)
}
func inventoryPod() sessionMetadata {
	owner := sessionOwner(testSubject)
	return sessionMetadata{Name: "tool-orchestrator-session-" + owner + "-0", UID: "old-uid", Created: time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), Labels: map[string]string{sessionOwnerLabel: owner}}
}

func TestInventoryRejectsMalformedOrExcessiveResponses(t *testing.T) {
	for _, body := range []string{`{`, `{"metadata":{}}`, inventoryBody(make([]sessionMetadata, 17), ""), inventoryBody(nil, strings.Repeat("x", 1025))} {
		k := fakeCLI(func(*http.Request) (int, string, error) { return 200, body, nil })
		if _, e := k.ReconcileOnce(t.Context()); e == nil {
			t.Fatal("invalid inventory accepted")
		}
	}
	for _, status := range []int{403, 500} {
		k := fakeCLI(func(*http.Request) (int, string, error) { return status, `{}`, nil })
		if _, e := k.ReconcileOnce(t.Context()); e == nil {
			t.Fatal("inventory denial ignored")
		}
	}
	k := fakeCLI(func(*http.Request) (int, string, error) { return 0, "", errors.New("offline") })
	if _, e := k.ReconcileOnce(t.Context()); e == nil {
		t.Fatal("inventory network failure ignored")
	}
}

func TestInventoryReclaimsOnlyExpiredOwnedUIDs(t *testing.T) {
	for _, change := range []func(*sessionMetadata){func(p *sessionMetadata) { p.Name = "../other" }, func(p *sessionMetadata) { p.Labels[sessionOwnerLabel] = "other" }, func(p *sessionMetadata) { p.UID = "" }} {
		pod := inventoryPod()
		change(&pod)
		k := fakeCLI(func(*http.Request) (int, string, error) { return 200, inventoryBody([]sessionMetadata{pod}, ""), nil })
		if _, e := k.ReconcileOnce(t.Context()); e == nil {
			t.Fatal("unverified inventory ownership accepted")
		}
	}
	old, fresh := inventoryPod(), inventoryPod()
	fresh.Created = time.Now().UTC().Format(time.RFC3339)
	deleted := 0
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		if r.Method == "DELETE" {
			assertDeleteUID(t, r, "old-uid")
			deleted++
			return 200, `{}`, nil
		}
		if r.Header.Get("Accept") != "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1" {
			t.Fatal("inventory fetched full pod objects")
		}
		if r.URL.Query().Get("continue") == "" {
			return 200, inventoryBody([]sessionMetadata{old}, "next-page"), nil
		}
		return 200, inventoryBody([]sessionMetadata{fresh}, ""), nil
	})
	count, e := k.ReconcileOnce(t.Context())
	if e != nil || count != 1 || deleted != 1 {
		t.Fatal(count, deleted, e)
	}
}

func TestInventoryPaginationHasAHardCeiling(t *testing.T) {
	requests := 0
	k := fakeCLI(func(*http.Request) (int, string, error) { requests++; return 200, inventoryBody(nil, "next"), nil })
	if _, e := k.ReconcileOnce(t.Context()); e == nil {
		t.Fatal("unbounded inventory pagination")
	}
	if requests != 16 {
		t.Fatal("unexpected inventory request budget", requests)
	}
}

func TestMaintenanceLogsOnlyUsefulControlledEvents(t *testing.T) {
	for _, kind := range []string{"idle", "failure", "reclaimed"} {
		t.Run(kind, func(t *testing.T) { checkMaintenanceEvent(t, kind) })
	}
	k := fakeCLI(func(*http.Request) (int, string, error) { return 200, inventoryBody(nil, ""), nil })
	k.reconcileRound(t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	k.Reconcile(ctx)
	k.reconcileRound(ctx)
}

func checkMaintenanceEvent(t *testing.T, kind string) {
	var events []MaintenanceEvent
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		if kind == "failure" {
			return 500, `{}`, nil
		}
		if r.Method == "DELETE" {
			return 200, `{}`, nil
		}
		if kind == "reclaimed" {
			return 200, inventoryBody([]sessionMetadata{inventoryPod()}, ""), nil
		}
		return 200, inventoryBody(nil, ""), nil
	})
	k.Maintenance = func(event MaintenanceEvent) { events = append(events, event) }
	k.reconcileRound(t.Context())
	if kind == "idle" {
		if len(events) != 0 {
			t.Fatal("idle reconciliation logged noise")
		}
		return
	}
	if len(events) != 1 || events[0].Component != "cli-reconciler" {
		t.Fatal(events)
	}
	if kind == "reclaimed" && events[0].Reclaimed != 1 {
		t.Fatal(events)
	}
}

func TestReconcilerRespondsToTicksAndShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := make(chan struct{}, 2)
	ticks := make(chan time.Time, 1)
	done := make(chan struct{})
	k := fakeCLI(func(*http.Request) (int, string, error) { calls <- struct{}{}; return 200, inventoryBody(nil, ""), nil })
	go func() { defer close(done); k.reconcileLoop(ctx, ticks) }()
	waitForReconcileCall(t, calls)
	ticks <- time.Now()
	waitForReconcileCall(t, calls)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reconciler ignored shutdown")
	}
}
func waitForReconcileCall(t *testing.T, calls <-chan struct{}) {
	t.Helper()
	select {
	case <-calls:
	case <-time.After(time.Second):
		t.Fatal("reconciler did not run")
	}
}
