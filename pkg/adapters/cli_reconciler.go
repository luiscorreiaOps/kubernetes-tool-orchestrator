package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const inventoryPageSize = 16
const inventoryMaxPages = 16
const reconcileInterval = 10 * time.Second

type MaintenanceEvent struct {
	Component  string `json:"component"`
	Outcome    string `json:"outcome"`
	Reclaimed  int    `json:"reclaimed"`
	DurationMS int64  `json:"duration_ms"`
}

var sessionNamePattern = regexp.MustCompile(`^tool-orchestrator-session-([a-f0-9]{32})-[0-7]$`)

func (k *KubernetesCLI) Reconcile(ctx context.Context) {
	var group sync.WaitGroup
	if k.leaseMode() {
		warm := time.NewTicker(warmMaintenanceInterval)
		defer warm.Stop()
		group.Go(func() { k.warmLoop(ctx, warm.C) })
	}
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	k.reconcileLoop(ctx, ticker.C)
	group.Wait()
}

func (k *KubernetesCLI) reconcileLoop(ctx context.Context, ticks <-chan time.Time) {
	for {
		if ctx.Err() != nil {
			return
		}
		k.reconcileRound(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticks:
		}
	}
}

func (k *KubernetesCLI) reconcileRound(ctx context.Context) {
	start := time.Now()
	work, cancel := context.WithTimeout(ctx, k.reconcileBudget())
	defer cancel()
	count, e := k.ReconcileOnce(work)
	if ctx.Err() != nil || k.Maintenance == nil {
		return
	}
	if e != nil {
		k.Maintenance(MaintenanceEvent{"cli-reconciler", "session_inventory_failed", count, time.Since(start).Milliseconds()})
		return
	}
	if count > 0 {
		k.Maintenance(MaintenanceEvent{"cli-reconciler", "stale_sessions_reclaimed", count, time.Since(start).Milliseconds()})
	}
}

func (k *KubernetesCLI) ReconcileOnce(ctx context.Context) (int, error) {
	if k.Config.Workspace != nil {
		return k.reconcileWorkspaces(ctx)
	}
	count, err := k.reconcilePodsOnce(ctx)
	if err != nil {
		return count, err
	}
	if k.Config.ExecutionBackend == "job" {
		jobs, err := k.reconcileJobsOnce(ctx)
		return count + jobs, err
	}
	if k.leaseMode() {
		leases, err := k.reconcileLeasesOnce(ctx)
		return count + leases, err
	}
	return count, nil
}

func (k *KubernetesCLI) reconcilePodsOnce(ctx context.Context) (int, error) {
	return reconcileInventory(ctx, k.sessionInventory, k.reclaimInventory, "session inventory ownership invalid", "session inventory exceeds supported ceiling")
}

// reconcileInventory walks at most inventoryMaxPages pages of one inventory and
// reclaims every verified stale object. Unverifiable objects are reported with
// ownershipMessage after the remaining verified objects were reclaimed.
func reconcileInventory(ctx context.Context, fetch func(context.Context, string) ([]sessionMetadata, string, error), reclaim func(context.Context, []sessionMetadata) (int, bool, error), ownershipMessage, ceilingMessage string) (int, error) {
	continuation := ""
	reclaimed := 0
	foreign := false
	for page := 0; page < inventoryMaxPages; page++ {
		items, next, e := fetch(ctx, continuation)
		if e != nil {
			return reclaimed, e
		}
		count, invalid, e := reclaim(ctx, items)
		reclaimed += count
		foreign = foreign || invalid
		if e != nil {
			return reclaimed, e
		}
		if next == "" {
			return reclaimed, inventoryOwnershipError(foreign, ownershipMessage)
		}
		continuation = next
	}
	return reclaimed, fmt.Errorf("%s", ceilingMessage)
}

func (k *KubernetesCLI) sessionInventory(ctx context.Context, continuation string) ([]sessionMetadata, string, error) {
	query := "?limit=16&labelSelector=app%3Dtool-orchestrator-session&continue=" + url.QueryEscape(continuation)
	status, body, e := k.api(ctx, "GET", query, nil)
	if e != nil {
		return nil, "", e
	}
	if status != 200 {
		return nil, "", fmt.Errorf("session inventory unavailable")
	}
	items, next, valid := decodeInventory(body)
	if !valid {
		return nil, "", fmt.Errorf("invalid or oversized session inventory")
	}
	return items, next, nil
}

// decodeInventory reads one PartialObjectMetadataList page. The API server
// encodes an empty page as "items": null, so null is an empty page; a response
// without an items field is still rejected.
func decodeInventory(body []byte) ([]sessionMetadata, string, bool) {
	var list struct {
		Metadata struct {
			Continue string `json:"continue"`
		} `json:"metadata"`
		Items json.RawMessage `json:"items"`
	}
	var rows []struct {
		Metadata sessionMetadata `json:"metadata"`
	}
	if json.Unmarshal(body, &list) != nil || len(list.Items) == 0 || json.Unmarshal(list.Items, &rows) != nil || len(rows) > inventoryPageSize || len(list.Metadata.Continue) > 1024 {
		return nil, "", false
	}
	items := make([]sessionMetadata, 0, len(rows))
	for _, row := range rows {
		items = append(items, row.Metadata)
	}
	return items, list.Metadata.Continue, true
}

// inventoryOwnershipError reports unverifiable objects after the remaining
// verified sessions were reclaimed. Such objects are never deleted.
func inventoryOwnershipError(foreign bool, message string) error {
	if foreign {
		return fmt.Errorf("%s", message)
	}
	return nil
}

func (k *KubernetesCLI) reclaimInventory(ctx context.Context, items []sessionMetadata) (int, bool, error) {
	count, foreign := 0, false
	for _, item := range items {
		removed, verified, e := k.reclaimInventoryItem(ctx, item)
		if !verified {
			// One unverifiable object must not stop recovery of every other session.
			foreign = true
			continue
		}
		if e != nil {
			return count, foreign, e
		}
		if removed {
			count++
		}
	}
	return count, foreign, nil
}

// reclaimInventoryItem reclaims one stale warm or session pod. verified is
// false for an object whose name, labels, or UID cannot be trusted.
func (k *KubernetesCLI) reclaimInventoryItem(ctx context.Context, item sessionMetadata) (removed, verified bool, err error) {
	if warm := warmNamePattern.FindStringSubmatch(item.Name); len(warm) == 2 && warm[1] == item.Labels[warmPoolLabel] && orchestrator.ValidText(item.UID, 128) {
		removed, err = k.reclaimWarmMetadata(ctx, item)
		return removed, true, err
	}
	match := sessionNamePattern.FindStringSubmatch(item.Name)
	if len(match) != 2 || match[1] != item.Labels[sessionOwnerLabel] || !orchestrator.ValidText(item.UID, 128) {
		return false, false, nil
	}
	removed, err = k.reclaimMetadata(ctx, item.Name, item.Labels[sessionOwnerLabel], item)
	return removed, true, err
}

// reconcileBudget bounds one reconcile round. Durable workspaces archive and
// store each reclaimed pod first, which needs more than the plain cleanup.
func (k *KubernetesCLI) reconcileBudget() time.Duration {
	if k.durable != nil {
		return durableReconcileBudget
	}
	return 5 * time.Second
}
