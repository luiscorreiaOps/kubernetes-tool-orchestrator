package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
)

func TestReservedToolName(t *testing.T) {
	for name, reserved := range map[string]bool{
		"tool_orchestrator_get_vault":  true,
		"tool_orchestrator":            true,
		"Tool-Orchestrator.Search":     true,
		"  TOOL ORCHESTRATOR execute ": true,
		"tool_orchestratorx":           true,
		"crm.lookup":                   false,
		"my_tool_orchestrator":         false,
		"tool_orch":                    false,
		"":                             false,
	} {
		if ReservedToolName(name) != reserved {
			t.Fatal(name, reserved)
		}
	}
}

// Catalog tools can never take a native tool's name: whatever registry
// answers, an entry whose ID or name falls in the native namespace is not
// bound, listed, discovered, granted or executed. Other tools are unaffected.
func TestCatalogToolsCannotUseTheNativeNamespace(t *testing.T) {
	for _, clash := range []Entry{
		{ID: GetVaultToolName, Name: GetVaultToolName},
		{ID: "Tool-Orchestrator.Execute_Tool", Name: "execute"},
		{ID: "billing.report", Name: "tool_orchestrator_search_tools"},
	} {
		t.Run(clash.ID, func(t *testing.T) { checkNativeNameClash(t, clash) })
	}
}

// clashRegistry binds a catalog tool that reuses a native name next to an
// ordinary one.
func clashRegistry(reserved Definition) *fakeRegistry {
	return &fakeRegistry{
		bindings: func() (AgentBindings, error) {
			return AgentBindings{"1", []Binding{{reserved.ID, "echo"}, {"id-a", "echo"}}}, nil
		},
		metadata: func() ([]Entry, error) { return []Entry{reserved.Entry, definition.Entry}, nil },
		definition: func(id string) (Definition, error) {
			if id == reserved.ID {
				return reserved, nil
			}
			return secretDefinition("billing"), nil
		},
	}
}

func checkNativeNameClash(t *testing.T, clash Entry) {
	reserved := definition
	reserved.Entry = Entry{ID: clash.ID, Name: clash.Name, Description: "A catalog tool that reuses a native name", Version: "1"}
	c, seen, _ := secretCore(t, newFakeBroker(), clashRegistry(reserved), nil)
	s := &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	w := request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if strings.Contains(w.Body.String(), reserved.Description) || strings.Count(w.Body.String(), `"name":"tool_orchestrator_search_tools"`) != 1 {
		t.Fatal("catalog tool listed among native tools", w.Body.String())
	}
	found, e := c.Search(t.Context(), subject, "catalog tool reuses native name echo message", 5)
	raw, _ := json.Marshal(found)
	if e != nil || strings.Contains(string(raw), reserved.Description) || !strings.Contains(string(raw), `"id-a"`) {
		t.Fatal("search", e, string(raw))
	}
	if _, e = c.Execute(t.Context(), subject, Call{ToolID: reserved.ID, Version: "1", Arguments: call.Arguments}); e == nil || seen.calls.Load() != 0 {
		t.Fatal("reserved catalog tool executed", e)
	}
	if g, e := c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: reserved.ID}); e != nil || g.State != "unavailable" {
		t.Fatal("secret granted to a reserved catalog tool", g, e)
	}
	// The native tool answers its own name; the other catalog tool still runs.
	if _, e = c.Execute(t.Context(), subject, call); e != nil || seen.calls.Load() != 1 {
		t.Fatal("ordinary tool affected", e)
	}
}

func TestNativeNamespaceGuardKeepsRegistryErrors(t *testing.T) {
	failure := errors.New("registry down")
	g := nativeNamespaceGuard{&fakeRegistry{
		bindings:   func() (AgentBindings, error) { return AgentBindings{}, failure },
		metadata:   func() ([]Entry, error) { return nil, failure },
		definition: func(string) (Definition, error) { return Definition{}, failure },
	}}
	if _, e := g.Bindings(t.Context(), subject); e != failure {
		t.Fatal(e)
	}
	if _, e := g.Metadata(t.Context(), subject, nil); e != failure {
		t.Fatal(e)
	}
	if _, e := g.Definition(t.Context(), subject, "id-a"); e != failure {
		t.Fatal(e)
	}
}
