package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"time"
)

var workspaceName = regexp.MustCompile(`^workspace-[a-f0-9]{40}$`)
var workspaceLeaseName = regexp.MustCompile(`^workspace-(command-[a-f0-9]{40}|slot-[a-f0-9]{32}-[0-7])$`)

func (k *KubernetesCLI) reconcileWorkspaces(ctx context.Context) (int, error) {
	count := 0
	paths := []string{"/api/v1/namespaces/" + k.Config.Namespace + "/pods", "/apis/coordination.k8s.io/v1/namespaces/" + k.Config.Namespace + "/leases"}
	for kind, path := range paths {
		cursor := ""
		for page := range inventoryMaxPages {
			query := "?labelSelector=app%3D" + workspaceApp + "&limit=" + strconv.Itoa(inventoryPageSize)
			if cursor != "" {
				query += "&continue=" + url.QueryEscape(cursor)
			}
			status, raw, err := k.resourceAPI(ctx, "GET", path+query, nil)
			var list struct {
				Metadata struct {
					Continue string `json:"continue"`
				} `json:"metadata"`
				Items []workspaceObject `json:"items"`
			}
			if err != nil || status != 200 || json.Unmarshal(raw, &list) != nil || len(list.Items) > inventoryPageSize {
				return count, fmt.Errorf("workspace inventory unavailable")
			}
			for _, object := range list.Items {
				metadata := object.Metadata
				validName := workspaceName.MatchString(metadata.Name)
				if kind == 1 {
					validName = workspaceLeaseName.MatchString(metadata.Name)
				}
				expires, err := strconv.ParseInt(metadata.Annotations[workspaceExpires], 10, 64)
				if err != nil || !validName || metadata.UID == "" || metadata.Labels["app"] != workspaceApp {
					return count, fmt.Errorf("workspace inventory identity invalid")
				}
				if kind == 0 {
					idle, err := strconv.ParseInt(metadata.Annotations[workspaceIdle], 10, 64)
					if err != nil {
						return count, fmt.Errorf("workspace idle lease invalid")
					}
					expires = min(expires, idle)
				}
				if expires > time.Now().UnixMilli() {
					continue
				}
				release := func() {}
				if kind == 0 {
					var proceed bool
					if object, release, proceed = k.snapshotBeforeReclaim(ctx, object); !proceed {
						continue // a command holds the workspace; reclaim on a later pass
					}
				}
				preconditions := map[string]string{"uid": metadata.UID}
				if kind == 0 {
					metadata = object.Metadata
					preconditions["resourceVersion"] = metadata.ResourceVersion
				}
				status, _, err = k.resourceAPI(ctx, "DELETE", path+"/"+metadata.Name, map[string]any{"preconditions": preconditions})
				release()
				if err == nil && status == 409 {
					continue
				}
				if err != nil || (status != 200 && status != 202 && status != 404) {
					k.metrics.cleanupFailures.Add(1)
					return count, fmt.Errorf("workspace cleanup failed")
				}
				count++
				if kind == 0 {
					k.metrics.reclaimed.Add(1)
					slot := sessionReservation{Name: metadata.Annotations[workspaceSlot], UID: metadata.Annotations[workspaceSlotUID]}
					if !workspaceLeaseName.MatchString(slot.Name) || slot.UID == "" {
						return count, fmt.Errorf("workspace slot identity invalid")
					}
					if err := k.deleteWorkspaceLease(ctx, slot); err != nil {
						return count, err
					}
				}
			}
			cursor = list.Metadata.Continue
			if cursor == "" {
				break
			}
			if page == inventoryMaxPages-1 || len(cursor) > 2048 {
				return count, fmt.Errorf("workspace inventory exceeds envelope")
			}
		}
	}
	return count, nil
}
