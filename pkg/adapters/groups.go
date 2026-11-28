package adapters

import (
	"context"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"sort"
)

func (b *snapshotBuilder) addGroups(t RegisteredTool) error {
	if len(t.Groups) > orchestrator.MaxGroupsPerTool {
		return fmt.Errorf("tool group count exceeded")
	}
	seen := map[string]bool{}
	for _, group := range t.Groups {
		if !orchestrator.ValidText(group, orchestrator.MaxGroupBytes) || seen[group] {
			return fmt.Errorf("invalid or duplicate tool group")
		}
		seen[group] = true
		key := [2]string{t.TenantID, group}
		b.groups[key] = append(b.groups[key], t.Definition.ID)
		b.bytes += len(group) + len(t.Definition.ID)
	}
	count := 0
	for key := range b.groups {
		if key[0] == t.TenantID {
			count++
		}
	}
	if count > orchestrator.MaxGroupsPerTenant {
		return fmt.Errorf("tenant group count exceeded")
	}
	return nil
}

func (r *MemoryRegistry) Groups(ctx context.Context, s orchestrator.Subject) ([]orchestrator.ToolGroup, error) {
	// Authorization is checked even when this adapter is called without Core.
	if _, e := r.Bindings(ctx, s); e != nil {
		return nil, e
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := []orchestrator.ToolGroup{}
	for key, ids := range r.groups {
		if key[0] == s.TenantID {
			out = append(out, orchestrator.ToolGroup{ID: key[1], ToolIDs: append([]string(nil), ids...)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}
