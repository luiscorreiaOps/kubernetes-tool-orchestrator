package adapters

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// mcpProbeToolNameSize bounds one listed tool name. Page, byte, and tool
// counts come from pulse.MCPListLimits.
const (
	mcpProbeToolNameSize = 128
	// mcpProbeControlBytes bounds the initialize answer.
	mcpProbeControlBytes = 256 << 10
)

// MCPStatusError is a non-2xx answer from an MCP server during a probe.
type MCPStatusError struct{ Status int }

func (e *MCPStatusError) Error() string { return "MCP server answered " + strconv.Itoa(e.Status) }

// HTTPStatus lets pulse map the answer to an outcome.
func (e *MCPStatusError) HTTPStatus() int { return e.Status }

// MCPToolLister checks an MCP Streamable HTTP server the way the executor talks
// to it: initialize with protocol negotiation, notifications/initialized, and
// bounded tools/list pages, then closes the session. It never calls tools/call.
type MCPToolLister struct {
	client *http.Client
}

// NewMCPToolLister builds a lister whose connections follow the outbound policy.
func NewMCPToolLister(outbound egress.Config) (*MCPToolLister, error) {
	policy, e := egress.New(outbound)
	if e != nil {
		return nil, e
	}
	transport := boundedTransport()
	transport.ResponseHeaderTimeout = 0 // the probe deadline bounds the exchange
	policy.Apply(transport)
	// The probe deadline bounds the exchange; the client timeout is a backstop.
	return &MCPToolLister{client: &http.Client{Timeout: 2 * pulse.MaxProbeTimeout, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

type mcpProbeSession struct {
	lister   *MCPToolLister
	endpoint string
	header   http.Header
	version  string
	session  string
}

// ListTools returns the tool names the server lists. The context bounds the
// whole exchange.
func (l *MCPToolLister) ListTools(ctx context.Context, endpoint string, header http.Header, limits pulse.MCPListLimits) (pulse.MCPToolList, error) {
	s, done, e := l.open(ctx, endpoint, header)
	if e != nil {
		return pulse.MCPToolList{}, e
	}
	defer done()
	return s.tools(ctx, limits)
}

// ToolSchema returns the inputSchema the server lists for name, reading at
// most limits pages and bytes. It fails when the tool is not listed within
// them.
func (l *MCPToolLister) ToolSchema(ctx context.Context, endpoint string, header http.Header, name string, limits pulse.MCPListLimits) (json.RawMessage, error) {
	s, done, e := l.open(ctx, endpoint, header)
	if e != nil {
		return nil, e
	}
	defer done()
	cursor, budget := "", limits.TotalBytes
	for page := range limits.Pages {
		b, e := s.post(ctx, rpcMessage(page+2, "tools/list", listParams(cursor)), min(limits.PageBytes, budget))
		if e != nil {
			return nil, e
		}
		budget -= len(b)
		listed, next, e := decodeToolList(b)
		if e != nil {
			return nil, e
		}
		for _, tool := range listed {
			if tool.Name == name {
				return tool.Schema, nil
			}
		}
		if cursor = next; cursor == "" || budget <= 0 {
			break
		}
	}
	return nil, fmt.Errorf("MCP tool %q not listed within the list limits", name)
}

// open initializes an MCP session; done closes it.
func (l *MCPToolLister) open(ctx context.Context, endpoint string, header http.Header) (*mcpProbeSession, func(), error) {
	s := &mcpProbeSession{lister: l, endpoint: endpoint, header: header}
	b, e := s.post(ctx, rpcMessage(1, "initialize", map[string]any{"protocolVersion": orchestrator.MCPProtocolVersion, "capabilities": map[string]any{}, "clientInfo": map[string]string{"name": mcpClientName, "version": "0.1.0"}}), mcpProbeControlBytes)
	if e != nil {
		return nil, nil, e
	}
	done := func() {
		if s.session != "" {
			s.close(ctx)
		}
	}
	version, supported := negotiatedMCPVersion(b)
	if !supported {
		done()
		return nil, nil, fmt.Errorf("unsupported MCP initialization")
	}
	s.version = version
	if _, e = s.post(ctx, rpcMessage(0, "notifications/initialized", nil), 0); e != nil {
		done()
		return nil, nil, e
	}
	return s, done, nil
}

// tools reads tools/list pages within limits. A page above the remaining byte
// budget, more tools than allowed, or a cursor after the last allowed page
// truncates the list instead of failing the probe.
func (s *mcpProbeSession) tools(ctx context.Context, limits pulse.MCPListLimits) (pulse.MCPToolList, error) {
	list := pulse.MCPToolList{Names: []string{}}
	cursor, budget := "", limits.TotalBytes
	for page := range limits.Pages {
		b, e := s.post(ctx, rpcMessage(page+2, "tools/list", listParams(cursor)), min(limits.PageBytes, budget))
		if orchestrator.AuditReason(e) == orchestrator.ReasonResponseTooLarge {
			list.Truncated = true
			return list, nil
		}
		if e != nil {
			return pulse.MCPToolList{}, e
		}
		budget -= len(b)
		listed, next, e := decodeToolList(b)
		if e != nil {
			return pulse.MCPToolList{}, e
		}
		room := limits.Tools - len(list.Names)
		for _, tool := range listed[:min(len(listed), room)] {
			list.Names = append(list.Names, tool.Name)
		}
		if cursor = next; len(listed) > room || budget <= 0 || (cursor != "" && len(list.Names) == limits.Tools) {
			break
		}
		if cursor == "" {
			return list, nil
		}
	}
	list.Truncated = true
	return list, nil
}

func listParams(cursor string) map[string]any {
	if cursor == "" {
		return map[string]any{}
	}
	return map[string]any{"cursor": cursor}
}

// rpcMessage builds a JSON-RPC request, or a notification when id is 0.
func rpcMessage(id int, method string, params any) map[string]any {
	message := map[string]any{rpcVersionKey: "2.0", "method": method}
	if id != 0 {
		message["id"] = id
	}
	if params != nil {
		message["params"] = params
	}
	return message
}

// listedTool is one tools/list entry: its name and input schema.
type listedTool struct {
	Name   string          `json:"name"`
	Schema json.RawMessage `json:"inputSchema"`
}

func decodeToolList(b []byte) ([]listedTool, string, error) {
	var out struct {
		Result struct {
			Tools      []listedTool `json:"tools"`
			NextCursor string       `json:"nextCursor"`
		} `json:"result"`
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(b, &out) != nil || len(out.Error) > 0 {
		return nil, "", fmt.Errorf("MCP tools/list failed")
	}
	for _, tool := range out.Result.Tools {
		if !orchestrator.ValidText(tool.Name, mcpProbeToolNameSize) {
			return nil, "", fmt.Errorf("MCP tool name invalid")
		}
	}
	return out.Result.Tools, out.Result.NextCursor, nil
}

func (s *mcpProbeSession) request(ctx context.Context, method string, body io.Reader) (*http.Request, error) {
	req, e := http.NewRequestWithContext(ctx, method, s.endpoint, body)
	if e != nil {
		return nil, e
	}
	for name, values := range s.header {
		req.Header[name] = values
	}
	req.Header.Set(contentTypeHeader, "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", cmp.Or(s.version, orchestrator.MCPProtocolVersion))
	if s.session != "" {
		req.Header.Set(mcpSessionHeader, s.session)
	}
	return req, nil
}

// post sends one JSON-RPC message and reads an answer of at most limit bytes.
// A notification (limit 0) has no answer body that matters, so it is not read.
func (s *mcpProbeSession) post(ctx context.Context, payload any, limit int) ([]byte, error) {
	encoded, _ := json.Marshal(payload)
	req, e := s.request(ctx, http.MethodPost, bytes.NewReader(encoded))
	if e != nil {
		return nil, e
	}
	resp, e := s.lister.client.Do(req)
	if e != nil {
		return nil, e
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, &MCPStatusError{Status: resp.StatusCode}
	}
	if session := resp.Header.Get(mcpSessionHeader); s.session == "" && session != "" {
		s.session = session
	}
	if limit == 0 {
		return nil, nil
	}
	return readBounded(resp, limit)
}

func (s *mcpProbeSession) close(ctx context.Context) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	req, _ := s.request(cleanup, http.MethodDelete, nil)
	if resp, e := s.lister.client.Do(req); e == nil {
		_ = resp.Body.Close()
	}
}
