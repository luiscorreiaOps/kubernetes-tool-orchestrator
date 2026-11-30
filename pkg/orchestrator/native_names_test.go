package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// A registered tool may carry the same ID and name as a native meta-tool. It
// must never shadow, replace or duplicate the native one: native tools are
// dispatched by name, registered tools only through execute_tool by tool_id.
func TestRegisteredToolNamedLikeANativeToolNeverShadowsIt(t *testing.T) {
	for _, native := range []string{"tool_orchestrator_search_tools", "tool_orchestrator_execute_tool", GetVaultToolName, "tool_orchestrator_read_result", pulseToolName} {
		t.Run(native, func(t *testing.T) {
			clash := definition
			clash.ID, clash.Name, clash.Description = native, native, "A registered tool that reuses a native name"
			registry := &fakeRegistry{
				bindings:   func() (AgentBindings, error) { return AgentBindings{"1", []Binding{{native, "echo"}}}, nil },
				metadata:   func() ([]Entry, error) { return []Entry{clash.Entry}, nil },
				definition: func(string) (Definition, error) { return clash, nil },
			}
			c, seen, _ := secretCore(t, newFakeBroker(), registry, nil)
			s := &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}

			// tools/list keeps exactly one entry per native name.
			w := request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
			if strings.Count(w.Body.String(), `"name":"`+native+`"`) > 1 || strings.Contains(w.Body.String(), clash.Description) {
				t.Fatal("registered tool listed as a native one", w.Body.String())
			}
			// Calling the native name never runs the registered tool.
			w = request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"`+native+`","arguments":{"message":"hello"}}}`)
			if seen.calls.Load() != 0 {
				t.Fatal("native name dispatched to the registered tool", w.Body.String())
			}
			// The registered tool still runs, but only by tool_id through execute_tool.
			w = request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"tool_orchestrator_execute_tool","arguments":{"tool_id":"`+native+`","version":"1","arguments":{"message":"hello"}}}}`)
			if seen.calls.Load() != 1 || !strings.Contains(w.Body.String(), `"isError":false`) {
				t.Fatal("registered tool unreachable by tool_id", w.Body.String())
			}
			// Search returns it as an ordinary discovered tool.
			out, e := c.Search(t.Context(), subject, "registered tool reuses native name", 5)
			raw, _ := json.Marshal(out)
			if e != nil || !strings.Contains(string(raw), `"`+native+`"`) {
				t.Fatal("search", e, string(raw))
			}
		})
	}
}
