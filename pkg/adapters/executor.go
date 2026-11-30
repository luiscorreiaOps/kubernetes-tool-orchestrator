package adapters

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/azure/entra"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

const (
	targetKindHTTP = "http"
	targetKindMCP  = "mcp"
	// targetKindToolOrchestrator is the Target.Kind of a private downstream
	// Kubernetes Tool Orchestrator component. The same identifier is announced
	// as the MCP client name during initialization.
	targetKindToolOrchestrator = "toolorchestrator"
	mcpClientName              = "kto"
)

type Target struct {
	PropagateTraceContext bool   `json:"propagate_trace_context,omitempty"`
	Kind                  string `json:"kind"`
	URL                   string `json:"url"`
	Concurrency           int    `json:"concurrency,omitempty"`
	// ForwardRuntimeAuthorization sends the caller's already verified runtime
	// bearer to a private downstream Kubernetes Tool Orchestrator component, such
	// as tool-orchestrator-cli-controller, which authenticates it independently.
	// It is valid only for the toolorchestrator kind and excludes a resolved tool
	// credential, so a shared per-user credential cannot impersonate another agent.
	ForwardRuntimeAuthorization bool `json:"forward_runtime_authorization,omitempty"`
	// CredentialHeaders names the headers that carry the resolved tool
	// credential (default ["Authorization"], sent as "Bearer <credential>").
	// Other names receive the raw credential, for example "X-User-Token" for a
	// gateway whose request interceptor reads the user's token from it.
	CredentialHeaders []string `json:"credential_headers,omitempty"`
	// AWSSigV4 signs every request to this target with the pod's workload
	// identity (IRSA or EKS Pod Identity), for example an MCP gateway with
	// AWS_IAM inbound authorization. Resolved tool credentials are still sent
	// in CredentialHeaders.
	AWSSigV4 *SigV4Target `json:"aws_sigv4,omitempty"`
	// AzureEntra adds a Microsoft Entra ID access token to every request,
	// obtained without a stored secret from the pod's Azure Workload Identity:
	// the application's own token or, with on_behalf_of, a token that acts as
	// the verified user.
	AzureEntra *EntraTarget `json:"azure_entra,omitempty"`
	// StreamResults hands an http target's result to the core as it arrives,
	// so a large result's first page returns before the whole body (requires
	// large results; the body must still be one JSON document).
	StreamResults bool `json:"stream_results,omitempty"`
	// SessionPool optionally reuses initialized MCP sessions (mcp kind only).
	SessionPool *SessionPool `json:"session_pool,omitempty"`
	// protocolVersion is the MCP version negotiated for one call.
	protocolVersion string
}

// EntraTarget selects the Entra token sent to a target.
type EntraTarget struct {
	// Scope is what the token is for, such as "<resource-app-id>/.default".
	Scope string `json:"scope"`
	// OnBehalfOf exchanges the caller's verified bearer, which must be an
	// Entra access token issued to this service's client ID, for a token that
	// acts as that user; otherwise the service's own token is used.
	OnBehalfOf bool `json:"on_behalf_of,omitempty"`
	// Header carries the token: "Authorization" (default, "Bearer <token>")
	// or another header name receiving the raw token.
	Header string `json:"header,omitempty"`
}

// SigV4Target is the signing scope of a target.
type SigV4Target struct {
	Service string `json:"service"`
	Region  string `json:"region"`
}

// awsEnvironment is where workload identity is read; tests replace it.
var awsEnvironment = awssig.Environment{}

// entraEnvironment is where Azure Workload Identity is read; tests replace it.
var entraEnvironment = entra.Environment{}

// ProxyExecutor talks to HTTP workers/proxies and MCP Streamable HTTP servers
// in JSON-response mode. SSE responses are explicitly unsupported.
type ProxyExecutor struct {
	targets     map[string]Target
	slots       map[string]chan struct{}
	client      *http.Client
	ids         atomic.Uint64
	resultLimit int
	// signers holds one workload-identity credential provider per region.
	signers map[string]*awssig.Provider
	// entra issues Entra tokens for targets with azure_entra.
	entra *entra.Provider
	// sessions holds the MCP session pool of targets that enable one.
	sessions map[string]*mcpSessions
}

// AllowLargeResults raises the response read limit so the core can page a
// large result instead of rejecting it. The limit stays finite.
func (x *ProxyExecutor) AllowLargeResults(limit int) error {
	if limit < orchestrator.MaxResultBytes || limit > orchestrator.MaxLargeResultBytes {
		return fmt.Errorf("large result limit exceeds supported envelope")
	}
	x.resultLimit = limit
	return nil
}

func (x *ProxyExecutor) readLimit() int {
	return max(x.resultLimit, orchestrator.MaxResultBytes)
}

func NewProxyExecutor(targets map[string]Target) (*ProxyExecutor, error) {
	return NewProxyExecutorWithEgress(targets, egress.Config{})
}

func NewProxyExecutorWithEgress(targets map[string]Target, outbound egress.Config) (*ProxyExecutor, error) {
	if len(targets) > orchestrator.MaxTargets {
		return nil, fmt.Errorf("target catalog exceeds envelope")
	}
	// Tools legitimately take longer than private control-plane providers to
	// produce response headers (queries, reports, CLI sessions). The per-call
	// context deadline and the client timeout bound them instead of the 2-second
	// provider header timeout.
	transport := boundedTransport()
	transport.ResponseHeaderTimeout = 0
	x := &ProxyExecutor{targets: map[string]Target{}, slots: map[string]chan struct{}{}, sessions: map[string]*mcpSessions{}, client: &http.Client{Timeout: time.Duration(orchestrator.MaxTimeoutSeconds) * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	for id, target := range targets {
		t, e := normalizeTarget(id, target)
		if e != nil {
			return nil, e
		}
		x.slots[id] = make(chan struct{}, t.Concurrency)
		x.targets[id] = t
		if t.SessionPool != nil {
			x.sessions[id] = newMCPSessions(*t.SessionPool)
		}
	}
	policy, e := egress.New(outbound)
	if e != nil {
		return nil, e
	}
	policy.Apply(x.client.Transport.(*http.Transport))
	// Credentials are requested through the same egress policy as targets.
	x.signers = map[string]*awssig.Provider{}
	for _, t := range x.targets {
		if t.AWSSigV4 == nil || x.signers[t.AWSSigV4.Region] != nil {
			continue
		}
		provider, e := awssig.FromEnvironment(x.client, t.AWSSigV4.Region, awsEnvironment)
		if e != nil {
			return nil, fmt.Errorf("aws_sigv4 target requires workload identity: %w", e)
		}
		x.signers[t.AWSSigV4.Region] = provider
	}
	for _, t := range x.targets {
		if t.AzureEntra == nil || x.entra != nil {
			continue
		}
		provider, e := entra.FromEnvironment(x.client, entraEnvironment)
		if e != nil {
			return nil, fmt.Errorf("azure_entra target requires Azure workload identity: %w", e)
		}
		x.entra = provider
	}
	return x, nil
}

// normalizeTarget validates one allowlisted target and applies the default
// concurrency.
func normalizeTarget(id string, t Target) (Target, error) {
	if invalidTargetEndpoint(id, t) {
		return t, fmt.Errorf("invalid allowlisted target")
	}
	if t.ForwardRuntimeAuthorization && t.Kind != targetKindToolOrchestrator {
		return t, fmt.Errorf("runtime authorization forwarding is limited to toolorchestrator targets")
	}
	if !validCredentialHeaders(t.CredentialHeaders) {
		return t, fmt.Errorf("invalid target credential headers")
	}
	if t.AWSSigV4 != nil && (t.Kind == targetKindToolOrchestrator || !strings.HasPrefix(t.URL, "https://") || !awssig.ValidScope(t.AWSSigV4.Service, t.AWSSigV4.Region)) {
		return t, fmt.Errorf("aws_sigv4 needs an https http or mcp target, a service and a region")
	}
	if e := validEntraTarget(t); e != nil {
		return t, e
	}
	if t.StreamResults && t.Kind != targetKindHTTP {
		return t, fmt.Errorf("stream_results is limited to http targets")
	}
	if !validSessionPool(t.Kind, t.SessionPool) {
		return t, fmt.Errorf("session_pool needs an mcp target, max_sessions 1-1024 and idle_seconds <= max_age_seconds <= 3600")
	}
	if len(t.CredentialHeaders) == 0 {
		t.CredentialHeaders = []string{authorizationHeader}
	}
	if t.Concurrency == 0 {
		t.Concurrency = 4
	}
	if t.Concurrency < 1 || t.Concurrency > 16 {
		return t, fmt.Errorf("target concurrency exceeds supported envelope")
	}
	return t, nil
}

func invalidTargetEndpoint(id string, t Target) bool {
	u, e := url.Parse(t.URL)
	return !orchestrator.ValidText(id, orchestrator.MaxIdentifierBytes) || len(t.URL) > 2048 || e != nil || u.Host == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") || !knownTargetKind(t.Kind)
}

func knownTargetKind(kind string) bool {
	return kind == targetKindHTTP || kind == targetKindMCP || kind == targetKindToolOrchestrator
}

func (x *ProxyExecutor) do(ctx context.Context, s orchestrator.Subject, t Target, credential, session, method string, payload any) ([]byte, string, error) {
	resp, e := x.send(ctx, s, t, credential, session, method, payload)
	if e != nil {
		return nil, "", e
	}
	defer func() { _ = resp.Body.Close() }()
	if method == http.MethodDelete {
		return nil, "", nil
	}
	b, e := x.readResponse(t, resp)
	if e != nil {
		return nil, "", e
	}
	return b, resp.Header.Get(mcpSessionHeader), nil
}

// send returns a successful response with its body unread.
func (x *ProxyExecutor) send(ctx context.Context, s orchestrator.Subject, t Target, credential, session, method string, payload any) (*http.Response, error) {
	req, body, e := newTargetRequest(ctx, s, t, credential, session, method, payload)
	if e != nil {
		return nil, e
	}
	if e = x.sign(ctx, req, body, t); e != nil {
		return nil, e
	}
	resp, e := x.client.Do(req)
	if e != nil {
		return nil, orchestrator.DownstreamError("unavailable", "downstream connection failed")
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		_ = resp.Body.Close()
		// The status tells pulse whether the target failed or rejected the
		// caller's own request; the audit reason stays downstream_rejected.
		return nil, orchestrator.WithDownstreamStatus(resp.StatusCode, orchestrator.DownstreamError(orchestrator.ReasonDownstreamRejected, "downstream rejected request"))
	}
	return resp, nil
}

// newTargetRequest builds one request to an allowlisted target with the
// verified context headers and, when present, the resolved credential.
func newTargetRequest(ctx context.Context, s orchestrator.Subject, t Target, credential, session, method string, payload any) (*http.Request, []byte, error) {
	var raw []byte
	var body io.Reader
	if payload != nil {
		b, e := json.Marshal(payload)
		if e != nil {
			return nil, nil, e
		}
		raw, body = b, bytes.NewReader(b)
	}
	req, e := http.NewRequestWithContext(ctx, method, t.URL, body)
	if e != nil {
		return nil, nil, e
	}
	setContextHeaders(ctx, req.Header, s, t, session)
	if credential != "" {
		setCredential(req.Header, t.CredentialHeaders, credential)
	}
	if e = injectSecretHeaders(ctx, req.Header, t); e != nil {
		return nil, nil, e
	}
	return req, raw, nil
}

// hopByHopHeaders are connection-level or framing headers a secret can never
// be injected into, in addition to reservedHeaders.
var hopByHopHeaders = map[string]bool{"Keep-Alive": true, "Proxy-Authorization": true, "Proxy-Authenticate": true, "Proxy-Connection": true, "Te": true, "Trailer": true, "Upgrade": true, "Cookie": true, "Set-Cookie": true, "Forwarded": true, "X-Forwarded-For": true, "X-Forwarded-Host": true, "X-Forwarded-Proto": true, "Content-Encoding": true, "Expect": true}

// secretHeaderAllowed reports whether a get_vault value may be injected into
// header name of target t: only http and mcp targets without a shared MCP
// session pool, never a reserved, hop-by-hop or signing header.
func secretHeaderAllowed(t Target, name string) error {
	canonical := http.CanonicalHeaderKey(name)
	switch {
	case t.Kind != targetKindHTTP && t.Kind != targetKindMCP:
		return fmt.Errorf("secrets are injected only into http or mcp targets")
	case t.SessionPool != nil:
		return fmt.Errorf("secrets are not injected into targets with a shared MCP session pool")
	case !credentialHeaderName.MatchString(name) || reservedHeaders[canonical] || hopByHopHeaders[canonical] || strings.HasPrefix(canonical, "X-Kto-"):
		return fmt.Errorf("secret header name is reserved or invalid")
	case t.AWSSigV4 != nil && (canonical == authorizationHeader || strings.HasPrefix(canonical, "X-Amz-")):
		return fmt.Errorf("secret header collides with aws_sigv4 signing")
	case t.AzureEntra != nil && canonical == http.CanonicalHeaderKey(cmp.Or(t.AzureEntra.Header, authorizationHeader)):
		return fmt.Errorf("secret header collides with the azure_entra token header")
	}
	return nil
}

// AcceptsSecretHeader reports whether the allowlisted target may receive a
// get_vault value in header name; the service checks every alias at startup.
func (x *ProxyExecutor) AcceptsSecretHeader(target, name string) error {
	t, ok := x.targets[target]
	if !ok {
		return fmt.Errorf("secret alias names an unknown target")
	}
	return secretHeaderAllowed(t, name)
}

// injectSecretHeaders adds the values the core resolved for this dispatch.
// A header that is not allowed for the target, or that is already set (for
// example by the resolved tool credential), refuses the request.
func injectSecretHeaders(ctx context.Context, header http.Header, t Target) error {
	for _, secret := range orchestrator.SecretHeaders(ctx) {
		if secretHeaderAllowed(t, secret.Name) != nil || header.Get(secret.Name) != "" {
			return &orchestrator.Error{Code: "unavailable", Message: "secret header injection refused"}
		}
		header.Set(secret.Name, string(secret.Value))
	}
	return nil
}

// sign adds the SigV4 signature for targets configured with aws_sigv4 and
// the Entra token for targets configured with azure_entra.
func (x *ProxyExecutor) sign(ctx context.Context, req *http.Request, body []byte, t Target) error {
	if t.AzureEntra != nil {
		return x.entraToken(ctx, req, *t.AzureEntra)
	}
	if t.AWSSigV4 == nil {
		return nil
	}
	credentials, e := x.signers[t.AWSSigV4.Region].Retrieve(ctx)
	if e != nil {
		return orchestrator.DownstreamError("unavailable", "cloud credentials unavailable")
	}
	return awssig.Sign(req, body, credentials, t.AWSSigV4.Region, t.AWSSigV4.Service, time.Now())
}

func setContextHeaders(ctx context.Context, header http.Header, s orchestrator.Subject, t Target, session string) {
	header.Set(contentTypeHeader, "application/json")
	header.Set("Accept", "application/json, text/event-stream")
	header.Set("X-Tenant-ID", s.TenantID)
	header.Set("X-Actor-ID", s.ActorID)
	header.Set("X-Agent-ID", s.AgentID)
	header.Set("X-Session-ID", s.SessionID)
	header.Set("X-Product-Agent-ID", s.AgentID)
	header.Set("X-Chat-Session-ID", s.SessionID)
	if t.PropagateTraceContext {
		orchestrator.InjectTraceParent(ctx, header)
	}
	if id := orchestrator.InvocationID(ctx); id != "" {
		header.Set("X-Tool-Invocation-ID", id)
	}
	if t.Kind == targetKindMCP {
		header.Set("MCP-Protocol-Version", cmp.Or(t.protocolVersion, orchestrator.MCPProtocolVersion))
	}
	if session != "" {
		header.Set(mcpSessionHeader, session)
	}
}

// readResponse reads a bounded JSON or, for MCP targets, event-stream body.
func (x *ProxyExecutor) readResponse(t Target, resp *http.Response) ([]byte, error) {
	// Only MCP Streamable HTTP defines event-stream answers.
	if isEventStream(resp.Header.Get(contentTypeHeader)) && t.Kind != targetKindMCP {
		return nil, orchestrator.DownstreamError(orchestrator.ReasonInvalidResult, "event-stream responses are supported only for MCP targets")
	}
	return readBounded(resp, x.readLimit())
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, e := c.r.Read(p)
	c.n += n
	return n, e
}

// errResponseTooLarge reports an answer above its read limit.
func errResponseTooLarge() error {
	return orchestrator.DownstreamError(orchestrator.ReasonResponseTooLarge, "downstream response too large")
}

// readBounded reads a JSON or event-stream answer of at most limit bytes. An
// answer above the limit fails with reason response_too_large, never with a
// partial body.
func readBounded(resp *http.Response, limit int) ([]byte, error) {
	counter := &countingReader{r: io.LimitReader(resp.Body, int64(limit)+1)}
	if isEventStream(resp.Header.Get(contentTypeHeader)) {
		b, e := readEventStreamResponse(counter, limit)
		if e != nil && counter.n > limit {
			return nil, errResponseTooLarge()
		}
		return b, e
	}
	b, e := io.ReadAll(counter)
	if e != nil || len(b) > limit {
		return nil, errResponseTooLarge()
	}
	return b, nil
}

// TargetKind reports the kind of an allowlisted target for audit events.
func (x *ProxyExecutor) TargetKind(target string) string {
	return x.targets[target].Kind
}

func (x *ProxyExecutor) Execute(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, credential string) (json.RawMessage, error) {
	t, ok := x.targets[d.Target]
	if !ok {
		return nil, fmt.Errorf("target not allowlisted")
	}
	select {
	case x.slots[d.Target] <- struct{}{}:
		defer func() { <-x.slots[d.Target] }()
	default:
		return nil, &orchestrator.Error{Code: "overloaded", Message: "execution target capacity reached"}
	}
	switch t.Kind {
	case targetKindHTTP:
		b, _, e := x.do(ctx, s, t, credential, "", http.MethodPost, map[string]any{"name": d.RemoteName, "arguments": args})
		return b, e
	case targetKindToolOrchestrator:
		return x.executeToolOrchestrator(ctx, s, t, d, args, credential)
	default:
		return x.executeMCP(ctx, s, t, d, args, credential)
	}
}

// StreamsResults reports whether a target's results may be streamed.
func (x *ProxyExecutor) StreamsResults(target string) bool {
	return x.targets[target].StreamResults
}

// ExecuteStream sends an http call and returns its body unread. The target's
// concurrency slot is held until the body is closed.
func (x *ProxyExecutor) ExecuteStream(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, credential string) (io.ReadCloser, error) {
	t, ok := x.targets[d.Target]
	if !ok || !t.StreamResults {
		return nil, fmt.Errorf("target not allowlisted for streaming")
	}
	select {
	case x.slots[d.Target] <- struct{}{}:
	default:
		return nil, &orchestrator.Error{Code: "overloaded", Message: "execution target capacity reached"}
	}
	release := func() { <-x.slots[d.Target] }
	resp, e := x.send(ctx, s, t, credential, "", http.MethodPost, map[string]any{"name": d.RemoteName, "arguments": args})
	if e != nil {
		release()
		return nil, e
	}
	return &slotBody{ReadCloser: resp.Body, release: release}, nil
}

// slotBody frees the target slot once, when the body is closed.
type slotBody struct {
	io.ReadCloser
	release func()
	once    sync.Once
}

func (b *slotBody) Close() error {
	e := b.ReadCloser.Close()
	b.once.Do(b.release)
	return e
}

func (x *ProxyExecutor) executeToolOrchestrator(ctx context.Context, s orchestrator.Subject, t Target, d orchestrator.Definition, args json.RawMessage, credential string) (json.RawMessage, error) {
	credential, e := forwardedCredential(ctx, t, credential)
	if e != nil {
		return nil, e
	}
	b, _, e := x.do(ctx, s, t, credential, "", http.MethodPost, orchestrator.Call{ToolID: d.RemoteName, Version: d.Version, Arguments: args})
	if e != nil {
		return nil, e
	}
	var result struct {
		Result json.RawMessage `json:"result"`
	}
	if json.Unmarshal(b, &result) != nil || len(result.Result) == 0 {
		return nil, orchestrator.DownstreamError(orchestrator.ReasonInvalidResult, "invalid downstream execution response")
	}
	return result.Result, nil
}

// forwardedCredential returns the credential sent to a toolorchestrator target:
// the caller's verified runtime bearer when forwarding is enabled, otherwise the
// resolved tool credential unchanged.
func forwardedCredential(ctx context.Context, t Target, credential string) (string, error) {
	if !t.ForwardRuntimeAuthorization {
		return credential, nil
	}
	if credential != "" {
		return "", fmt.Errorf("forwarded runtime authorization excludes tool credentials")
	}
	credential = strings.TrimPrefix(orchestrator.RuntimeAuthorization(ctx), "Bearer ")
	if credential == "" {
		return "", &orchestrator.Error{Code: "unauthorized", Message: "verified runtime bearer unavailable"}
	}
	return credential, nil
}

func (x *ProxyExecutor) executeMCP(ctx context.Context, s orchestrator.Subject, t Target, d orchestrator.Definition, args json.RawMessage, credential string) (json.RawMessage, error) {
	if x.sessions[d.Target] != nil {
		return x.executePooledMCP(ctx, s, t, d, args, credential)
	}
	session, version, e := x.openMCPSession(ctx, s, t, credential)
	if e != nil {
		return nil, e
	}
	// Without a pool each call owns its downstream session.
	if session != "" {
		defer x.closeMCPSession(ctx, s, t, credential, session)
	}
	t.protocolVersion = version
	return x.callMCPTool(ctx, s, t, d, args, credential, session)
}

// openMCPSession initializes a session and returns its ID ("" when the server
// keeps none) and the negotiated protocol version.
func (x *ProxyExecutor) openMCPSession(ctx context.Context, s orchestrator.Subject, t Target, credential string) (string, string, error) {
	b, session, e := x.do(ctx, s, t, credential, "", http.MethodPost, map[string]any{rpcVersionKey: "2.0", "id": x.ids.Add(1), rpcMethodKey: "initialize", "params": map[string]any{"protocolVersion": orchestrator.MCPProtocolVersion, "capabilities": map[string]any{}, "clientInfo": map[string]string{"name": mcpClientName, "version": "0.1.0"}}})
	if e != nil {
		return "", "", e
	}
	version, supported := negotiatedMCPVersion(b)
	if !supported {
		if session != "" {
			x.closeMCPSession(ctx, s, t, credential, session)
		}
		return "", "", orchestrator.DownstreamError(orchestrator.ReasonInvalidResult, "unsupported MCP initialization")
	}
	t.protocolVersion = version
	if _, _, e = x.do(ctx, s, t, credential, session, http.MethodPost, map[string]any{rpcVersionKey: "2.0", rpcMethodKey: "notifications/initialized"}); e != nil {
		if session != "" {
			x.closeMCPSession(ctx, s, t, credential, session)
		}
		return "", "", e
	}
	return session, version, nil
}

func (x *ProxyExecutor) callMCPTool(ctx context.Context, s orchestrator.Subject, t Target, d orchestrator.Definition, args json.RawMessage, credential, session string) (json.RawMessage, error) {
	b, _, e := x.do(ctx, s, t, credential, session, http.MethodPost, map[string]any{rpcVersionKey: "2.0", "id": x.ids.Add(1), rpcMethodKey: "tools/call", "params": map[string]any{"name": d.RemoteName, "arguments": args}})
	if e != nil {
		return nil, e
	}
	return decodeMCPToolResult(b)
}

func (x *ProxyExecutor) closeMCPSession(ctx context.Context, s orchestrator.Subject, t Target, credential, session string) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500000000)
	defer cancel()
	_, _, _ = x.do(cleanup, s, t, credential, session, http.MethodDelete, nil)
}

// supportedMCPVersions are the Streamable HTTP protocol revisions KTO speaks.
// The server's initialize answer selects one of them for the rest of the call.
var supportedMCPVersions = map[string]bool{orchestrator.MCPProtocolVersion: true, "2025-06-18": true, "2025-03-26": true}

func negotiatedMCPVersion(b []byte) (string, bool) {
	var initialized struct {
		Result struct {
			Version string `json:"protocolVersion"`
		} `json:"result"`
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(b, &initialized) != nil || len(initialized.Error) > 0 || !supportedMCPVersions[initialized.Result.Version] {
		return "", false
	}
	return initialized.Result.Version, true
}

func decodeMCPToolResult(b []byte) (json.RawMessage, error) {
	var out struct {
		Result json.RawMessage `json:"result"`
		Error  json.RawMessage `json:"error"`
	}
	if json.Unmarshal(b, &out) != nil {
		return nil, orchestrator.DownstreamError(orchestrator.ReasonDownstreamRejected, "MCP call failed")
	}
	// A JSON-RPC error or an isError result arrives inside a successful
	// answer: it rejects the call's arguments, not the target's health.
	if len(out.Error) > 0 {
		return nil, orchestrator.WithDownstreamStatus(http.StatusOK, orchestrator.DownstreamError(orchestrator.ReasonDownstreamRejected, "MCP call failed"))
	}
	var status struct {
		IsError bool `json:"isError"`
	}
	if json.Unmarshal(out.Result, &status) != nil {
		return nil, fmt.Errorf("MCP tool failed")
	}
	if status.IsError {
		return nil, orchestrator.WithDownstreamStatus(http.StatusOK, fmt.Errorf("MCP tool failed"))
	}
	return out.Result, nil
}

func boundedTransport() *http.Transport {
	return &http.Transport{MaxResponseHeaderBytes: orchestrator.MaxHeaderBytes, MaxConnsPerHost: orchestrator.MaxHTTPRequests, MaxIdleConns: orchestrator.MaxHTTPRequests, MaxIdleConnsPerHost: orchestrator.MaxHTTPRequests, IdleConnTimeout: 30 * time.Second, ResponseHeaderTimeout: 2 * time.Second, TLSHandshakeTimeout: 2 * time.Second}
}

const authorizationHeader = "Authorization"

var credentialHeaderName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9-]{0,63}$`)

// reservedHeaders carry verified context or transport framing and can never be
// overwritten with a credential.
var reservedHeaders = map[string]bool{"Traceparent": true, "Tracestate": true, "Baggage": true, "X-Tool-Trace-Id": true, "X-Tool-Batch-Id": true, contentTypeHeader: true, "Content-Length": true, "Accept": true, "Host": true, "Connection": true, "Transfer-Encoding": true, mcpSessionHeader: true, "Mcp-Protocol-Version": true,
	"X-Tenant-Id": true, "X-Actor-Id": true, "X-Agent-Id": true, "X-Session-Id": true, "X-Product-Agent-Id": true, "X-Chat-Session-Id": true, "X-Tool-Invocation-Id": true}

func validCredentialHeaders(names []string) bool {
	if len(names) > 4 {
		return false
	}
	seen := map[string]bool{}
	for _, name := range names {
		canonical := http.CanonicalHeaderKey(name)
		if !credentialHeaderName.MatchString(name) || reservedHeaders[canonical] || seen[canonical] {
			return false
		}
		seen[canonical] = true
	}
	return true
}

func setCredential(header http.Header, names []string, credential string) {
	for _, name := range names {
		if http.CanonicalHeaderKey(name) == authorizationHeader {
			header.Set(authorizationHeader, "Bearer "+credential)
			continue
		}
		header.Set(name, credential)
	}
}

func isEventStream(contentType string) bool {
	mediaType, _, e := mime.ParseMediaType(contentType)
	return e == nil && mediaType == "text/event-stream"
}

// readEventStreamResponse reads a Streamable HTTP SSE answer and returns the
// first JSON-RPC response (an object with result or error). Notifications and
// requests sent before it are skipped. The whole stream is byte-bounded and the
// request context bounds its duration.
func readEventStreamResponse(body io.Reader, limit int) ([]byte, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64<<10), limit+1)
	var data bytes.Buffer
	for scanner.Scan() {
		line := scanner.Text()
		if line != "" {
			if value, ok := strings.CutPrefix(line, "data:"); ok {
				data.WriteString(strings.TrimPrefix(value, " "))
				data.WriteByte('\n')
			}
			continue
		}
		if response, ok := jsonRPCResponse(data.Bytes()); ok {
			return response, nil
		}
		data.Reset()
	}
	if response, ok := jsonRPCResponse(data.Bytes()); ok && scanner.Err() == nil {
		return response, nil
	}
	return nil, orchestrator.DownstreamError(orchestrator.ReasonInvalidResult, "MCP event stream ended without a bounded response")
}

func jsonRPCResponse(data []byte) ([]byte, bool) {
	var message struct {
		Result json.RawMessage `json:"result"`
		Error  json.RawMessage `json:"error"`
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || json.Unmarshal(trimmed, &message) != nil || (len(message.Result) == 0 && len(message.Error) == 0) {
		return nil, false
	}
	return trimmed, true
}

// JSON-RPC field and MCP header names.
const (
	rpcMethodKey      = "method"
	mcpSessionHeader  = "Mcp-Session-Id"
	contentTypeHeader = "Content-Type"
	rpcVersionKey     = "jsonrpc"
)
