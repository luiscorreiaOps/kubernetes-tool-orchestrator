package adapters

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// streamingMCPServer answers initialize with the given protocol version and
// tools/call as a Streamable HTTP event stream preceded by a notification.
func streamingMCPServer(t *testing.T, version string, seen *[]string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&call)
		*seen = append(*seen, call.Method+"@"+r.Header.Get("MCP-Protocol-Version"))
		switch call.Method {
		case "initialize":
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":%q}}`, call.ID, version)
		case "tools/call":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			_, _ = fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{}}\n\n: keep-alive\nevent: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":%s,\ndata: \"result\":{\"content\":[{\"type\":\"text\",\"text\":\"streamed\"}]}}\n\n", call.ID)
		default:
			w.WriteHeader(http.StatusAccepted)
		}
	}))
}

func TestMCPNegotiatesVersionAndReadsEventStream(t *testing.T) {
	var seen []string
	server := streamingMCPServer(t, "2025-06-18", &seen)
	defer server.Close()
	x, e := NewProxyExecutor(map[string]Target{"gw": {Kind: "mcp", URL: server.URL}})
	if e != nil {
		t.Fatal(e)
	}
	d := orchestrator.Definition{Entry: orchestrator.Entry{Version: "1"}, Target: "gw", RemoteName: "tickets___search"}
	out, e := x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), "")
	if e != nil || !strings.Contains(string(out), "streamed") {
		t.Fatal(string(out), e)
	}
	if strings.Join(seen, ",") != "initialize@"+orchestrator.MCPProtocolVersion+",notifications/initialized@2025-06-18,tools/call@2025-06-18" {
		t.Fatal(seen)
	}
	var unsupported []string
	old := streamingMCPServer(t, "2024-11-05", &unsupported)
	defer old.Close()
	x, _ = NewProxyExecutor(map[string]Target{"gw": {Kind: "mcp", URL: old.URL}})
	if _, e = x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), ""); e == nil {
		t.Fatal("unsupported MCP protocol version accepted")
	}
}

func TestEventStreamResponseIsBounded(t *testing.T) {
	for name, stream := range map[string]string{
		"no response":      "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\"}\n\n",
		"not json":         "data: not-json\n\n",
		"oversized line":   "data: " + strings.Repeat("x", 4096) + "\n\n",
		"empty":            "",
		"trailing invalid": "data: {\"jsonrpc\":\"2.0\"}",
	} {
		if _, e := readEventStreamResponse(strings.NewReader(stream), 1024); e == nil {
			t.Fatal(name)
		}
	}
	got, e := readEventStreamResponse(strings.NewReader(`data: {"jsonrpc":"2.0","id":1,"error":{"code":-1}}`), 1024)
	if e != nil || !strings.Contains(string(got), `"error"`) {
		t.Fatal("final event without trailing blank line", string(got), e)
	}
	if isEventStream("text/event-stream;;") || isEventStream("application/json") || !isEventStream("text/event-stream") {
		t.Fatal("media type detection")
	}
	_ = io.EOF
}
