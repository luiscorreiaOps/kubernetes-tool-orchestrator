package orchestrator

import (
	"bytes"
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/ratelimit"
)

const authorizationHeader = "Authorization"

func strictJSON(b []byte, value any) bool {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(value) != nil {
		return false
	}
	var extra any
	return d.Decode(&extra) == io.EOF
}

type Authenticator interface {
	Authenticate(context.Context, *http.Request) (Subject, error)
}
type AuthenticatorFunc func(context.Context, *http.Request) (Subject, error)

func (f AuthenticatorFunc) Authenticate(c context.Context, r *http.Request) (Subject, error) {
	return f(c, r)
}

type Server struct {
	// ScheduleCoordinator, when set, restricts this server to the schedule
	// coordinator role (GetSchedule only, service token required).
	ScheduleCoordinator *ScheduleCoordinator
	// PeerClient authenticates the dedicated HTTPS replication listener.
	PeerClient         *http.Client
	BatchEventsEnabled bool
	TraceContext       *TraceContextConfig
	Core               *Core
	Auth               Authenticator
	Ready              func() bool
	once               sync.Once
	requests           chan struct{}
	httpStats          *httpMetrics
	MetricsToken       func() string
	ExtraMetrics       func(io.Writer)
	Background         func(context.Context)
	TaskPolicies       TaskPolicySource
	InvocationHandler  func(http.ResponseWriter, *http.Request, Subject) bool
	Cleanup            func()
	// Limits holds the request-rate limits; nil selects the defaults.
	Limits *RequestLimits
}

func send(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func decode(w http.ResponseWriter, r *http.Request, value any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxRequestBodyBytes))
	d.DisallowUnknownFields()
	if e := d.Decode(value); e != nil {
		return requestDecodeError(e, "invalid request JSON")
	}
	var extra any
	if e := d.Decode(&extra); e != io.EOF {
		return requestDecodeError(e, "unexpected trailing JSON")
	}
	return nil
}

func requestDecodeError(e error, message string) error {
	var tooLarge *http.MaxBytesError
	if errors.As(e, &tooLarge) {
		return fail(codeLimitExceeded, "request body exceeds envelope")
	}
	return fail(codeInvalidArguments, message)
}
func respondError(w http.ResponseWriter, e error) {
	status := 400
	switch Code(e) {
	case codeLimitExceeded:
		status = 413
	case "length_required":
		status = 411
	case codeUnauthorized:
		status = 401
	case codeForbidden:
		status = 403
	case codeVersionConflict:
		status = 409
	case "not_found":
		status = 404
	case codeOverloaded:
		status = 429
		w.Header().Set("Retry-After", strconv.Itoa(ratelimit.RetryAfterSeconds(retryAfter(e))))
	case codeTimeout:
		status = 504
	case codeUnavailable, "internal", "invalid_schema":
		status = 503
	case "execution_failed":
		status = 502
	}
	send(w, status, map[string]string{"code": Code(e), "message": e.Error()})
}

// retryAfter returns the wait carried by an overloaded error, which Code
// already proved to be an *Error.
func retryAfter(e error) time.Duration {
	var failure *Error
	errors.As(e, &failure)
	return failure.RetryAfter
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.once.Do(s.initialize)
	started := time.Now()
	wrapped, recorder := record(w)
	defer func() { s.httpStats.observe(r.URL.Path, cmp.Or(recorder.status, http.StatusOK), time.Since(started)) }()
	s.serveHTTP(wrapped, r)
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if s.probe(w, r) || s.coordinatorGate(w, r) {
		return
	}
	select {
	case s.requests <- struct{}{}:
		defer func() { <-s.requests }()
	default:
		respondError(w, &Error{Code: codeOverloaded, Message: "HTTP concurrency limit reached", RetryAfter: time.Second})
		return
	}
	source := s.Limits.source(r)
	if r.URL.Path == "/metrics" && r.Method == http.MethodGet {
		s.metrics(w, r, source)
		return
	}
	if e := s.Limits.blocked(source); e != nil {
		respondError(w, e)
		return
	}
	if len(r.Header.Get(authorizationHeader)) > MaxRuntimeAuthorizationBytes {
		s.Limits.failed(source)
		respondError(w, fail(codeUnauthorized, "runtime credential exceeds envelope"))
		return
	}
	subject, r, e := s.admit(r, source)
	if e != nil {
		respondError(w, e)
		return
	}
	r = r.WithContext(withRequestTraceContext(r.Context(), r.Header, s.TraceContext))
	if traceID, _, _ := TraceContextIDs(r.Context()); traceID != "" {
		w.Header().Set("X-Tool-Trace-ID", traceID)
	}
	r = s.withSecretPeer(r)
	if s.InvocationHandler != nil && s.InvocationHandler(w, r, subject) {
		return
	}
	s.route(w, r, subject)
}

func (s *Server) initialize() {
	s.httpStats = newHTTPMetrics()
	s.requests = make(chan struct{}, MaxHTTPRequests)
	if s.Limits == nil {
		s.Limits, _ = NewRequestLimits(nil, nil)
	}
}

// admit verifies the caller under the identity concurrency bound, charges a
// failed authentication to its source, and applies the per-actor rate.
func (s *Server) admit(r *http.Request, source string) (Subject, *http.Request, error) {
	if !s.Limits.identity.TryAcquire() {
		return Subject{}, r, s.Limits.reject(limitIdentity, "identity verification capacity reached", time.Second)
	}
	subject, e := s.authenticate(r)
	if e == nil {
		r, e = withRequestAuthorization(r)
	}
	s.Limits.identity.Release()
	if Code(e) == codeUnauthorized {
		s.Limits.failed(source)
	}
	if e != nil {
		return Subject{}, r, e
	}
	return subject, r, s.Limits.admitActor(subject)
}

// probe answers the unauthenticated liveness and readiness endpoints.
func (s *Server) probe(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	switch r.URL.Path {
	case "/healthz":
		send(w, 200, map[string]string{fieldStatus: "ok"})
	case scheduleHealthRoute:
		if s.ScheduleCoordinator == nil {
			return false
		}
		s.scheduleHealth(w)
	case "/readyz":
		if s.Ready != nil && !s.Ready() {
			send(w, 503, map[string]string{fieldStatus: "registry unavailable"})
			return true
		}
		send(w, 200, map[string]string{fieldStatus: "ready"})
	default:
		return false
	}
	return true
}

// withRequestAuthorization binds a present runtime authorization header to the
// request context after verifying it.
func withRequestAuthorization(r *http.Request) (*http.Request, error) {
	authorization := r.Header.Get(authorizationHeader)
	if authorization == "" {
		return r, nil
	}
	ctx, e := WithVerifiedRuntimeAuthorization(r.Context(), authorization)
	if e != nil {
		return r, e
	}
	return r.WithContext(ctx), nil
}
func (s *Server) authenticate(r *http.Request) (Subject, error) {
	if s.Core == nil || s.Auth == nil {
		return Subject{}, fail(codeUnavailable, "service not configured")
	}
	subject, e := s.Auth.Authenticate(r.Context(), r)
	if e != nil || !subject.Valid() {
		return Subject{}, fail(codeUnauthorized, "verified runtime identity required")
	}
	if !matchesRequestedContext(subject, r) {
		return Subject{}, fail(codeUnauthorized, "requested execution context differs from verified identity")
	}
	if s.Ready != nil && !s.Ready() {
		return Subject{}, fail(codeUnavailable, "registry unavailable")
	}
	return subject, nil
}

func matchesRequestedContext(s Subject, r *http.Request) bool {
	expected := [...]struct{ header, value string }{
		{"X-Tenant-ID", s.TenantID}, {"X-Actor-ID", s.ActorID},
		{"X-Agent-ID", s.AgentID}, {"X-Session-ID", s.SessionID},
		{"X-Product-Agent-ID", s.AgentID}, {"X-Chat-Session-ID", s.SessionID}}
	for _, field := range expected {
		if requested := r.Header.Get(field.header); requested != "" && requested != field.value {
			return false
		}
	}
	return true
}
func (s *Server) route(w http.ResponseWriter, r *http.Request, subject Subject) {
	if r.URL.Path == workspaceFilesPath && (r.Method == http.MethodGet || r.Method == http.MethodPut) {
		s.workspaceFiles(w, r, subject)
		return
	}
	if r.Method == http.MethodGet {
		s.routeGet(w, r, subject)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(405)
		return
	}
	var e error
	switch r.URL.Path {
	case "/v1/tasks/execute":
		s.executeTaskPlan(w, r, subject)
		return
	case "/v1/search":
		e = s.search(w, r, subject)
	case "/v1/execute":
		e = s.execute(w, r, subject)
	case "/v1/get-vault":
		e = s.getVault(w, r, subject)
	case scheduleRoute:
		e = s.getSchedule(w, r, subject)
	case standardRoute:
		e = s.getStandard(w, r, subject)
	case "/v1/execute-batch/events":
		s.executeBatchEvents(w, r, subject)
		return
	case "/v1/execute-batch":
		e = s.executeBatch(w, r, subject)
	case "/v1/results/read":
		e = s.readLargeResult(w, r, subject)
	case secretRedeemPath:
		if !fromPeerListener(r.Context()) || !s.Core.SecretsEnabled() {
			http.NotFound(w, r)
			return
		}
		e = s.redeemForPeer(w, r, subject)
	case "/v1/pulse/report":
		e = s.pulseReport(w, r, subject)
	case "/mcp":
		s.rpc(w, r, subject)
		return
	default:
		http.NotFound(w, r)
		return
	}
	if e != nil {
		respondError(w, e)
	}
}

func (s *Server) routeGet(w http.ResponseWriter, r *http.Request, subject Subject) {
	switch r.URL.Path {
	case "/v1/groups":
		groups, e := s.Core.Groups(r.Context(), subject)
		if e != nil {
			respondError(w, e)
			return
		}
		send(w, 200, map[string]any{"groups": groups})
	case "/v1/catalog":
		out, e := s.Core.Index(r.Context(), subject)
		if e != nil {
			respondError(w, e)
			return
		}
		send(w, 200, map[string]any{fieldTools: out})
	case "/v1/pulse":
		s.pulseStatus(w, r)
	case "/v1/pulse/recommend":
		s.pulseRecommend(w, r)
	case "/v1/budget":
		s.budgetStatus(w, subject)
	default:
		w.WriteHeader(405)
	}
}

func (s *Server) search(w http.ResponseWriter, r *http.Request, subject Subject) error {
	var in struct {
		Query string `json:"query"`
		Limit int    `json:"limit"`
	}
	if e := decode(w, r, &in); e != nil {
		return e
	}
	if in.Limit == 0 {
		in.Limit = 3
	}
	out, e := s.Core.Search(r.Context(), subject, in.Query, in.Limit)
	if e != nil {
		return e
	}
	send(w, 200, map[string]any{fieldTools: out})
	return nil
}

func (s *Server) execute(w http.ResponseWriter, r *http.Request, subject Subject) error {
	var in Call
	if e := decode(w, r, &in); e != nil {
		return e
	}
	ctx, invocationID := withInvocation(r.Context())
	w.Header().Set("X-Tool-Invocation-ID", invocationID)
	out, e := s.Core.Execute(ctx, subject, in)
	if e != nil {
		return e
	}
	send(w, 200, map[string]any{"result": out})
	return nil
}

func (s *Server) executeBatch(w http.ResponseWriter, r *http.Request, subject Subject) error {
	var in struct {
		Calls []BatchCall `json:"calls"`
	}
	if e := decode(w, r, &in); e != nil {
		return e
	}
	out, e := s.Core.ExecuteBatch(r.Context(), subject, in.Calls)
	if e != nil {
		return e
	}
	send(w, 200, map[string]any{"results": out})
	return nil
}
func (s *Server) metrics(w http.ResponseWriter, r *http.Request, source string) {
	token := ""
	if s.MetricsToken != nil {
		token = s.MetricsToken()
	}
	if s.Core == nil || len(token) < 24 || len(token) > 256 || subtle.ConstantTimeCompare([]byte(r.Header.Get(authorizationHeader)), []byte("Bearer "+token)) != 1 {
		if e := s.Limits.blocked(source); e != nil {
			respondError(w, e)
			return
		}
		s.Limits.failed(source)
		respondError(w, fail(codeForbidden, "telemetry credential required"))
		return
	}
	if e := s.Limits.admitMetrics(); e != nil {
		respondError(w, e)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.Core.Metrics(w)
	s.Limits.writeMetrics(w)
	s.httpStats.write(w)
	if s.ExtraMetrics != nil {
		s.ExtraMetrics(w)
	}
}

// ModelTools returns two standard JSON-schema tool definitions. The wire shape
// is intentionally neutral; examples/bedrock_client.py maps it to Converse.
func ModelTools() []Discovered {
	return []Discovered{
		{Entry: Entry{Name: "tool_orchestrator_search_tools", Description: "Discover permitted tools for this task. Returns selected tool IDs, versions and input schemas. Search before execution."}, Schema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string","minLength":1},"limit":{"type":"integer","minimum":1,"maximum":5}},"required":["query"],"additionalProperties":false}`)},
		{Entry: Entry{Name: "tool_orchestrator_execute_tool", Description: "Execute a discovered tool with its exact tool_id and version, and arguments matching its input_schema. Identity is supplied by the runtime."}, Schema: json.RawMessage(`{"type":"object","properties":{"tool_id":{"type":"string"},"version":{"type":"string"},"arguments":{"type":"object"}},"required":["tool_id","version","arguments"],"additionalProperties":false}`)},
	}
}

// rpc is a JSON-response MCP facade. SSE, sampling and elicitation are outside
// this transport; replace this handler to support those capabilities.
func (s *Server) rpc(w http.ResponseWriter, r *http.Request, subject Subject) {
	var in struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
	}
	if e := decode(w, r, &in); e != nil {
		respondError(w, e)
		return
	}
	if in.JSONRPC != "2.0" {
		respondError(w, fail(codeInvalidArguments, "JSON-RPC 2.0 required"))
		return
	}
	if in.Method == "notifications/initialized" && len(in.ID) == 0 {
		w.WriteHeader(202)
		return
	}
	if len(in.ID) == 0 {
		respondError(w, fail(codeInvalidArguments, "request ID required"))
		return
	}
	var out any
	var e error
	switch in.Method {
	case "initialize":
		out = map[string]any{"protocolVersion": MCPProtocolVersion, "capabilities": map[string]any{fieldTools: map[string]any{}}, "serverInfo": map[string]string{"name": "tool-orchestrator", "version": "0.1.0"}}
	case "ping":
		out = map[string]any{}
	case "tools/list":
		tools := []any{}
		for _, t := range s.modelTools(r.Context(), subject) {
			tools = append(tools, map[string]any{"name": t.Name, "description": t.Description, "inputSchema": t.Schema})
		}
		out = map[string]any{fieldTools: tools}
	case "tools/call":
		out, e = s.rpcToolCall(r, subject, in.Params)
	default:
		e = fail(codeInvalidArguments, "unsupported method")
	}
	if e != nil {
		send(w, 200, map[string]any{"jsonrpc": "2.0", "id": in.ID, "error": map[string]any{"code": -32602, "message": e.Error(), "data": map[string]string{"code": Code(e)}}})
		return
	}
	send(w, 200, map[string]any{"jsonrpc": "2.0", "id": in.ID, "result": out})
}

func (s *Server) rpcToolCall(r *http.Request, subject Subject, params json.RawMessage) (any, error) {
	ctx := r.Context()
	var out any
	var e error
	var p struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if !strictJSON(params, &p) {
		return nil, fail(codeInvalidArguments, "invalid tool call")
	}
	switch p.Name {
	case "tool_orchestrator_search_tools":
		var a struct {
			Query string `json:"query"`
			Limit int    `json:"limit"`
		}
		if !strictJSON(p.Arguments, &a) {
			e = fail(codeInvalidArguments, "invalid search arguments")
			break
		}
		if a.Limit == 0 {
			a.Limit = 3
		}
		out, e = s.Core.Search(ctx, subject, a.Query, a.Limit)
	case "tool_orchestrator_execute_tool":
		var a Call
		if !strictJSON(p.Arguments, &a) {
			e = fail(codeInvalidArguments, "invalid execute arguments")
			break
		}
		out, e = s.Core.Execute(ctx, subject, a)
	case ReadResultToolName:
		out, e = s.rpcReadResult(r, subject, p.Arguments)
	case GetStandardToolName:
		var a StandardRequest
		if !strictJSON(p.Arguments, &a) {
			e = fail(codeInvalidArguments, "invalid get_standard arguments")
			break
		}
		out, e = s.Core.GetStandard(ctx, subject, a)
	case GetScheduleToolName:
		var a ScheduleRequest
		if !strictJSON(p.Arguments, &a) {
			e = fail(codeInvalidArguments, "invalid get_schedule arguments")
			break
		}
		out, e = s.scheduleCall(ctx, subject, a)
	case GetVaultToolName:
		var a VaultRequest
		if !strictJSON(p.Arguments, &a) {
			e = fail(codeInvalidArguments, "invalid get_vault arguments")
			break
		}
		out, e = s.Core.GetVault(ctx, subject, a)
	case pulseToolName:
		if e = s.Core.NativeToolAvailable(ctx, subject, pulseToolName); e == nil {
			out, e = s.rpcPulse(r, p.Arguments)
		}
	default:
		e = fail(codeInvalidArguments, "unknown meta tool")
	}
	if e == nil {
		b, _ := json.Marshal(out)
		out = map[string]any{"isError": false, "content": []any{map[string]string{"type": "text", "text": string(b)}}}
	}
	return out, e
}

// modelTools lists the meta-tools: the native tools that are enabled and not
// paused for this caller.
func (s *Server) modelTools(ctx context.Context, subject Subject) []Discovered {
	listed := s.allModelTools()
	tools := listed[:0]
	for _, tool := range listed {
		if s.nativeToolListed(ctx, subject, tool.Name) {
			tools = append(tools, tool)
		}
	}
	return tools
}

func (s *Server) allModelTools() []Discovered {
	tools := ModelTools()
	if s.Core.SecretsEnabled() {
		tools[1] = executeToolWithHandles()
		tools = append(tools, GetVaultTool())
	}
	if s.Core.LargeResultsEnabled() {
		tools = append(tools, ReadResultTool())
	}
	if s.Core.Pulse() != nil {
		tools = append(tools, PulseTool())
	}
	if s.Core.SchedulesEnabled() {
		tools = append(tools, GetScheduleTool())
	}
	if s.Core.StandardsEnabled() {
		tools = append(tools, GetStandardTool())
	}
	return tools
}

func (s *Server) rpcReadResult(r *http.Request, subject Subject, arguments json.RawMessage) (any, error) {
	var in ResultRead
	if !s.Core.LargeResultsEnabled() || !strictJSON(arguments, &in) {
		return nil, fail(codeInvalidArguments, "invalid read_result arguments")
	}
	return s.resultPage(r, subject, in)
}

// JSON response field names.
const (
	fieldStatus = "status"
	fieldTools  = "tools"
)
