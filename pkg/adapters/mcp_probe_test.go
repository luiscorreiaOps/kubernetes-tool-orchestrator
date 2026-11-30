package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

type probeMCP struct {
	mu       sync.Mutex
	seen     []string
	version  string
	session  string
	status   map[string]int
	toolList func(page int, cursor string) string
	plain    bool
}

func (p *probeMCP) record(entry string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seen = append(p.seen, entry)
}

func (p *probeMCP) log() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.Join(p.seen, ",")
}

func (p *probeMCP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete {
		p.record("DELETE@" + r.Header.Get("Mcp-Session-Id"))
		return
	}
	var call struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params struct {
			Cursor string `json:"cursor"`
		} `json:"params"`
	}
	_ = json.NewDecoder(r.Body).Decode(&call)
	p.record(call.Method + "@" + r.Header.Get("X-Key"))
	if status := p.status[call.Method]; status != 0 {
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(status)
		return
	}
	if p.session != "" {
		w.Header().Set("Mcp-Session-Id", p.session)
	}
	switch call.Method {
	case "initialize":
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":%q}}`, call.ID, p.version)
	case "tools/list":
		p.answerList(w, call.ID, call.Params.Cursor)
	default:
		w.WriteHeader(http.StatusAccepted)
	}
}

func (p *probeMCP) answerList(w http.ResponseWriter, id json.RawMessage, cursor string) {
	body := p.toolList(len(strings.Split(p.log(), "tools/list"))-1, cursor)
	if cursor == "" && !p.plain {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%s,%s}\n\n", id, body)
		return
	}
	_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,%s}`, id, body)
}

func twoPages(_ int, cursor string) string {
	if cursor == "" {
		return `"result":{"tools":[{"name":"search"},{"name":"fetch"}],"nextCursor":"page-2"}`
	}
	return `"result":{"tools":[{"name":"report"}]}`
}

var defaultListLimits = pulse.MCPListLimits{PageBytes: pulse.DefaultMCPPageBytes, TotalBytes: pulse.DefaultMCPTotalBytes, Pages: pulse.DefaultMCPPages, Tools: pulse.DefaultMCPTools}

func listToolsWithin(t *testing.T, mcp *probeMCP, limits pulse.MCPListLimits) (pulse.MCPToolList, error) {
	t.Helper()
	server := httptest.NewServer(mcp)
	defer server.Close()
	lister, e := NewMCPToolLister(egress.Config{})
	if e != nil {
		t.Fatal(e)
	}
	return lister.ListTools(context.Background(), server.URL, http.Header{"X-Key": {"k"}}, limits)
}

func listTools(t *testing.T, mcp *probeMCP) ([]string, error) {
	t.Helper()
	list, e := listToolsWithin(t, mcp, defaultListLimits)
	if list.Truncated {
		t.Fatal("unexpected truncation")
	}
	return list.Names, e
}

func TestMCPToolListerListsPagesAndCloses(t *testing.T) {
	mcp := &probeMCP{version: "2025-06-18", session: "session-1", toolList: twoPages}
	names, e := listTools(t, mcp)
	if e != nil || strings.Join(names, ",") != "search,fetch,report" {
		t.Fatal(names, e)
	}
	if mcp.log() != "initialize@k,notifications/initialized@k,tools/list@k,tools/list@k,DELETE@session-1" {
		t.Fatal(mcp.log())
	}
	stateless := &probeMCP{version: "2025-03-26", toolList: twoPages}
	if _, e = listTools(t, stateless); e != nil || strings.Contains(stateless.log(), "DELETE") || strings.Contains(stateless.log(), "tools/call") {
		t.Fatal(stateless.log(), e)
	}
}

func TestMCPToolListerFailures(t *testing.T) {
	cases := []*probeMCP{
		{version: "2024-11-05", toolList: twoPages},
		{version: "2025-11-25", status: map[string]int{"notifications/initialized": 500}, toolList: twoPages},
		{version: "2025-11-25", status: map[string]int{"tools/list": 500}, toolList: twoPages},
		{version: "2025-11-25", toolList: func(int, string) string { return `"error":{"code":-1}` }},
		{version: "2025-11-25", toolList: func(int, string) string { return `"result":{"tools":[{"name":""}]}` }},
	}
	for i, mcp := range cases {
		if _, e := listTools(t, mcp); e == nil {
			t.Fatal("accepted failing server", i, mcp.log())
		}
	}
}

// toolPage returns a tools/list result with count tools, padded to about size
// bytes, and an optional next cursor.
func toolPage(count, size int, next string) string {
	tools := strings.TrimSuffix(strings.Repeat(`{"name":"x"},`, count), ",")
	page := `"result":{"tools":[` + tools + `],"pad":"` + strings.Repeat("x", max(size-len(tools), 0)) + `"`
	if next != "" {
		page += `,"nextCursor":"` + next + `"`
	}
	return page + "}"
}

func TestMCPToolListerAcceptsOneLargePage(t *testing.T) {
	mcp := &probeMCP{version: "2025-11-25", toolList: func(int, string) string { return toolPage(3000, 3<<20, "") }}
	limits := defaultListLimits
	limits.PageBytes = 4 << 20
	list, e := listToolsWithin(t, mcp, limits)
	if e != nil || list.Truncated || len(list.Names) != 3000 {
		t.Fatal(len(list.Names), list.Truncated, e)
	}
}

func TestMCPToolListerTruncatesInsteadOfFailing(t *testing.T) {
	small := pulse.MCPListLimits{PageBytes: 64 << 10, TotalBytes: 96 << 10, Pages: 3, Tools: 5}
	cases := []struct {
		name   string
		limits pulse.MCPListLimits
		pages  func(int, string) string
		names  int
	}{
		{"oversize page", defaultListLimits, func(int, string) string { return toolPage(1, pulse.DefaultMCPPageBytes+1, "") }, 0},
		{"oversize second page", small, func(_ int, cursor string) string {
			if cursor == "" {
				return toolPage(2, 100, "next")
			}
			return toolPage(1, 70<<10, "")
		}, 2},
		{"total bytes", small, func(int, string) string { return toolPage(1, 50<<10, "again") }, 1},
		{"total bytes used up", pulse.MCPListLimits{PageBytes: 64 << 10, TotalBytes: len(`{"jsonrpc":"2.0","id":2,` + toolPage(1, 300, "again") + `}`), Pages: 3, Tools: 5}, func(int, string) string { return toolPage(1, 300, "again") }, 1},
		{"tools in last page", small, func(int, string) string { return toolPage(6, 100, "") }, 5},
		{"tools with a cursor", small, func(int, string) string { return toolPage(5, 100, "again") }, 5},
		{"pages", small, func(int, string) string { return toolPage(1, 100, "again") }, 3},
	}
	for _, tc := range cases {
		list, e := listToolsWithin(t, &probeMCP{version: "2025-11-25", toolList: tc.pages, plain: true}, tc.limits)
		if e != nil || !list.Truncated || len(list.Names) != tc.names {
			t.Fatal(tc.name, len(list.Names), list.Truncated, e)
		}
	}
	exact := &probeMCP{version: "2025-11-25", toolList: func(int, string) string { return toolPage(5, 100, "") }}
	if list, e := listToolsWithin(t, exact, small); e != nil || list.Truncated || len(list.Names) != 5 {
		t.Fatal("a list that fits exactly is complete", list, e)
	}
}

func TestMCPToolListerTransportFailures(t *testing.T) {
	_, e := listTools(t, &probeMCP{status: map[string]int{"initialize": 503}})
	status, ok := e.(*MCPStatusError)
	if !ok || status.HTTPStatus() != 503 || status.Error() != "MCP server answered 503" {
		t.Fatal(e)
	}
	if _, e = listTools(t, &probeMCP{status: map[string]int{"initialize": 302}}); e == nil {
		t.Fatal("followed a redirect")
	}
	lister, _ := NewMCPToolLister(egress.Config{})
	if _, e = lister.ListTools(context.Background(), "%zz", nil, defaultListLimits); e == nil {
		t.Fatal("invalid endpoint")
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	if _, e = lister.ListTools(context.Background(), closed.URL, nil, defaultListLimits); e == nil {
		t.Fatal("closed endpoint")
	}
	if _, e = NewMCPToolLister(egress.Config{ProxyURL: "ftp://proxy"}); e == nil {
		t.Fatal("invalid outbound policy")
	}
}

func TestServicePeersAddresses(t *testing.T) {
	peers := &ServicePeers{Service: "peers.tools.svc", Port: 8080, Lookup: func(context.Context, string) ([]string, error) {
		return []string{"10.0.0.1", "not-an-ip", "fd00::1"}, nil
	}}
	if got := strings.Join(peers.Addresses(context.Background()), ","); got != "10.0.0.1:8080,[fd00::1]:8080" {
		t.Fatal(got)
	}
	peers.Lookup = func(context.Context, string) ([]string, error) { return nil, fmt.Errorf("no answer") }
	if peers.Addresses(context.Background()) != nil {
		t.Fatal("addresses after a failed lookup")
	}
}
