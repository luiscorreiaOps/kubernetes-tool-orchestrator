package orchestrator

import (
	"context"
	"strings"
	"unicode"
)

// nativeToolPrefix is reserved for KTO's own meta-tools. A catalog tool whose
// ID or name falls under it is never listed, discovered, granted or executed,
// whatever registry it comes from, so a catalog entry can never be mistaken
// for, or confused with, a native tool.
const nativeToolPrefix = "tool_orchestrator"

// ReservedToolName reports whether name is in the native namespace, ignoring
// case, surrounding spaces and the separators "-", "." and " ".
func ReservedToolName(name string) bool {
	normalized := strings.Map(func(r rune) rune {
		switch r {
		case '-', '.', ' ':
			return '_'
		}
		return unicode.ToLower(r)
	}, strings.TrimSpace(name))
	return strings.HasPrefix(normalized, nativeToolPrefix)
}

func reservedEntry(e Entry) bool { return ReservedToolName(e.ID) || ReservedToolName(e.Name) }

// nativeNamespaceGuard applies the reservation to every registry answer.
type nativeNamespaceGuard struct{ registry Registry }

func (g nativeNamespaceGuard) Bindings(ctx context.Context, s Subject) (AgentBindings, error) {
	b, e := g.registry.Bindings(ctx, s)
	if e != nil {
		return b, e
	}
	tools := make([]Binding, 0, len(b.Tools))
	for _, binding := range b.Tools {
		if !ReservedToolName(binding.ToolID) {
			tools = append(tools, binding)
		}
	}
	b.Tools = tools
	return b, nil
}

func (g nativeNamespaceGuard) Metadata(ctx context.Context, s Subject, ids []string) ([]Entry, error) {
	entries, e := g.registry.Metadata(ctx, s, ids)
	if e != nil {
		return entries, e
	}
	kept := make([]Entry, 0, len(entries))
	for _, entry := range entries {
		if !reservedEntry(entry) {
			kept = append(kept, entry)
		}
	}
	return kept, nil
}

func (g nativeNamespaceGuard) Definition(ctx context.Context, s Subject, id string) (Definition, error) {
	if ReservedToolName(id) {
		return Definition{}, errReservedToolName
	}
	d, e := g.registry.Definition(ctx, s, id)
	if e == nil && reservedEntry(d.Entry) {
		return Definition{}, errReservedToolName
	}
	return d, e
}

var errReservedToolName = fail(codeForbidden, "tool names starting with tool_orchestrator are reserved for native tools")
