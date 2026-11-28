package orchestrator

import "context"

// ToolGroup is organization metadata projected onto the current individual
// bindings. A group never grants execution or exposes an entire MCP server.
type ToolGroup struct {
	ID      string   `json:"id"`
	ToolIDs []string `json:"tool_ids"`
}
type GroupRegistry interface {
	Groups(context.Context, Subject) ([]ToolGroup, error)
}

func (c *Core) Groups(ctx context.Context, s Subject) ([]ToolGroup, error) {
	bindings, e := c.bindings(ctx, s)
	if e != nil {
		return nil, e
	}
	registry, ok := c.options.Registry.(GroupRegistry)
	if !ok {
		return []ToolGroup{}, nil
	}
	groups, e := registry.Groups(ctx, s)
	if e != nil {
		return nil, fail(codeUnavailable, "tool groups unavailable")
	}
	if len(groups) > MaxGroupsPerTenant {
		return nil, fail(codeLimitExceeded, "tool group limit exceeded")
	}
	out := make([]ToolGroup, 0, len(groups))
	seen := map[string]bool{}
	for _, group := range groups {
		if !ValidText(group.ID, MaxGroupBytes) || seen[group.ID] || len(group.ToolIDs) > MaxToolsPerTenant {
			return nil, fail(codeLimitExceeded, "invalid tool group envelope")
		}
		seen[group.ID] = true
		if filtered := boundGroup(group, bindings); len(filtered.ToolIDs) > 0 {
			out = append(out, filtered)
		}
	}
	return out, nil
}

// boundGroup keeps only the group's tools that are bound to the current agent,
// without duplicates and in the group's order.
func boundGroup(group ToolGroup, bindings AgentBindings) ToolGroup {
	filtered := ToolGroup{ID: group.ID, ToolIDs: []string{}}
	tools := map[string]bool{}
	for _, id := range group.ToolIDs {
		if _, ok := bound(bindings, id); ok && !tools[id] {
			filtered.ToolIDs = append(filtered.ToolIDs, id)
			tools[id] = true
		}
	}
	return filtered
}
