package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

func schemaOf(t *testing.T, mcp *probeMCP, name string, limits pulse.MCPListLimits) (json.RawMessage, error) {
	t.Helper()
	server := httptest.NewServer(mcp)
	defer server.Close()
	lister, _ := NewMCPToolLister(egress.Config{})
	return lister.ToolSchema(context.Background(), server.URL, http.Header{}, name, limits)
}

func TestToolSchemaFindsTheListedSchemaAcrossPages(t *testing.T) {
	pages := func(_ int, cursor string) string {
		if cursor == "" {
			return `"result":{"tools":[{"name":"search","inputSchema":{"type":"object"}}],"nextCursor":"p2"}`
		}
		return `"result":{"tools":[{"name":"report","inputSchema":{"type":"object","properties":{"month":{"type":"string"}}}}]}`
	}
	mcp := &probeMCP{version: "2025-06-18", session: "s-1", toolList: pages}
	schema, err := schemaOf(t, mcp, "report", defaultListLimits)
	if err != nil || string(schema) != `{"type":"object","properties":{"month":{"type":"string"}}}` || !strings.Contains(mcp.log(), "DELETE@s-1") {
		t.Fatal(string(schema), err, mcp.log())
	}
	if _, err = schemaOf(t, &probeMCP{version: "2025-06-18", toolList: pages}, "missing", defaultListLimits); err == nil {
		t.Fatal("unlisted tool found")
	}
	onePage := defaultListLimits
	onePage.Pages = 1
	if _, err = schemaOf(t, &probeMCP{version: "2025-06-18", toolList: pages}, "report", onePage); err == nil {
		t.Fatal("tool beyond the page limit found")
	}
}

func TestToolSchemaFailures(t *testing.T) {
	for name, mcp := range map[string]*probeMCP{
		"initialize":  {version: "2025-06-18", status: map[string]int{"initialize": 500}, toolList: twoPages},
		"version":     {version: "1999-01-01", session: "s", toolList: twoPages},
		"initialized": {version: "2025-06-18", session: "s", status: map[string]int{"notifications/initialized": 500}, toolList: twoPages},
		"list":        {version: "2025-06-18", status: map[string]int{"tools/list": 500}, toolList: twoPages},
		"garbage":     {version: "2025-06-18", toolList: func(int, string) string { return `"error":{"code":-1}` }},
	} {
		if _, err := schemaOf(t, mcp, "search", defaultListLimits); err == nil {
			t.Fatal(name)
		}
	}
}
