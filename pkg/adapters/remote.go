package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"
)

// Remote provides narrow HTTP integration ports for an existing identity,
// registry or credential service. It does not emulate any cloud API.
type Remote struct {
	Endpoint  string
	TokenEnv  string
	TokenFile string
	Client    *http.Client
	// Environment, when set, is sent as X-KTO-Environment so a shared
	// integration can answer per deployment environment.
	Environment string
}

func NewRemote(endpoint, tokenEnv string) (*Remote, error) {
	return NewRemoteWithEgress(endpoint, tokenEnv, egress.Config{})
}

func NewRemoteWithEgress(endpoint, tokenEnv string, outbound egress.Config) (*Remote, error) {
	u, e := url.Parse(endpoint)
	if len(endpoint) > 2048 || e != nil || u.Host == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, fmt.Errorf("invalid trusted integration endpoint")
	}
	policy, e := egress.New(outbound)
	if e != nil {
		return nil, e
	}
	transport := boundedTransport()
	policy.Apply(transport)
	return &Remote{Endpoint: strings.TrimSuffix(endpoint, "/"), TokenEnv: tokenEnv, Client: &http.Client{Timeout: 2 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

// NewRemoteWithCredentialFile reads a separately mounted service credential on
// each request. Atomic mount updates can rotate it without caching an old token.
func NewRemoteWithCredentialFile(endpoint, tokenFile string, outbound egress.Config) (*Remote, error) {
	if tokenFile == "" || len(tokenFile) > 4096 || strings.ContainsRune(tokenFile, 0) {
		return nil, fmt.Errorf("invalid integration credential file")
	}
	remote, err := NewRemoteWithEgress(endpoint, "", outbound)
	if err != nil {
		return nil, err
	}
	remote.TokenFile = tokenFile
	return remote, nil
}

func (r *Remote) serviceCredential() (string, error) {
	if r.TokenFile == "" {
		return os.Getenv(r.TokenEnv), nil
	}
	file, err := os.OpenFile(r.TokenFile, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", fmt.Errorf("integration credential file unavailable")
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0037 != 0 {
		return "", fmt.Errorf("integration credential file must be private and regular")
	}
	content, err := io.ReadAll(io.LimitReader(file, orchestrator.MaxServiceCredentialBytes+1))
	defer clear(content)
	if err != nil || len(content) > orchestrator.MaxServiceCredentialBytes {
		return "", fmt.Errorf("integration credential file exceeds envelope")
	}
	return strings.TrimSuffix(string(content), "\n"), nil
}

func (r *Remote) call(ctx context.Context, path string, input, output any, bearer string) error {
	if bearer == "" {
		bearer = orchestrator.RuntimeAuthorization(ctx)
	}
	return r.callWith(ctx, path, input, output, bearer)
}

// callWith sends runtime as the runtime proof; "" sends the service
// credential alone.
func (r *Remote) callWith(ctx context.Context, path string, input, output any, runtime string) error {
	b, e := json.Marshal(input)
	if e != nil {
		return fmt.Errorf("invalid integration request")
	}
	req, e := http.NewRequestWithContext(ctx, "POST", r.Endpoint+path, bytes.NewReader(b))
	if e != nil {
		return fmt.Errorf("invalid integration endpoint")
	}
	req.Header.Set(contentTypeHeader, "application/json")
	orchestrator.InjectTraceParent(ctx, req.Header)
	service, credentialError := r.serviceCredential()
	if credentialError != nil || service == "" || len(service) > orchestrator.MaxServiceCredentialBytes || strings.ContainsAny(service, "\r\n\x00") {
		return fmt.Errorf("integration service credential missing")
	}
	req.Header.Set("Authorization", "Bearer "+service)
	if runtime != "" {
		req.Header.Set("X-Runtime-Authorization", runtime)
	}
	if r.Environment != "" {
		req.Header.Set("X-KTO-Environment", r.Environment)
	}
	resp, e := r.Client.Do(req)
	if e != nil {
		return fmt.Errorf("integration unavailable")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 200 {
		return fmt.Errorf("integration request denied")
	}
	body, e := io.ReadAll(io.LimitReader(resp.Body, (256<<10)+1))
	if e != nil || len(body) > 256<<10 {
		return fmt.Errorf("integration response exceeds envelope")
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if d.Decode(output) != nil {
		return fmt.Errorf("invalid integration response")
	}
	if d.Decode(new(any)) != io.EOF {
		return fmt.Errorf("trailing integration response")
	}
	return nil
}
func (r *Remote) Authenticate(ctx context.Context, req *http.Request) (orchestrator.Subject, error) {
	var s orchestrator.Subject
	e := r.call(ctx, "/identity", map[string]string{"requested_agent_id": req.Header.Get("X-Product-Agent-ID"), "requested_session_id": req.Header.Get("X-Chat-Session-ID")}, &s, req.Header.Get("Authorization"))
	if e != nil || !s.Valid() {
		return s, fmt.Errorf("verified execution context unavailable")
	}
	return s, nil
}
func (r *Remote) Bindings(ctx context.Context, s orchestrator.Subject) (orchestrator.AgentBindings, error) {
	var out orchestrator.AgentBindings
	e := r.call(ctx, "/bindings", s, &out, "")
	return out, e
}
func (r *Remote) Metadata(ctx context.Context, s orchestrator.Subject, ids []string) ([]orchestrator.Entry, error) {
	var out []orchestrator.Entry
	e := r.call(ctx, "/metadata", map[string]any{subjectKey: s, "tool_ids": ids}, &out, "")
	return out, e
}
func (r *Remote) Definition(ctx context.Context, s orchestrator.Subject, id string) (orchestrator.Definition, error) {
	var out orchestrator.Definition
	e := r.call(ctx, "/definition", map[string]any{subjectKey: s, "tool_id": id}, &out, "")
	return out, e
}

func (r *Remote) ResolveTool(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition) (string, error) {
	return r.resolveTool(ctx, []orchestrator.Subject{s}, d, nil)
}

func (r *Remote) ResolveDelegated(ctx context.Context, chain []orchestrator.Subject, d orchestrator.Definition) (string, error) {
	return r.resolveTool(ctx, chain, d, nil)
}

// InvocationRemote extends the HTTP credential protocol for providers that
// issue single-use tickets tied to the finalized invocation.
type InvocationRemote struct{ *Remote }

func (r InvocationRemote) ResolveInvocation(ctx context.Context, chain []orchestrator.Subject, d orchestrator.Definition, args json.RawMessage) (string, error) {
	id := orchestrator.InvocationID(ctx)
	if id == "" || len(args) == 0 {
		return "", fmt.Errorf("invocation ID and arguments required")
	}
	return r.resolveTool(ctx, chain, d, map[string]any{"invocation_id": id, "arguments": args})
}

func (r *Remote) resolveTool(ctx context.Context, chain []orchestrator.Subject, d orchestrator.Definition, extra map[string]any) (string, error) {
	if orchestrator.RuntimeAuthorization(ctx) == "" {
		return "", fmt.Errorf("verified runtime credential proof unavailable")
	}
	if len(chain) == 0 || len(chain) > orchestrator.MaxTaskDepth+1 {
		return "", fmt.Errorf("invalid credential ancestry")
	}
	var out struct {
		Credential             string `json:"credential"`
		ToolBound              bool   `json:"tool_bound"`
		PermissionIntersection bool   `json:"permission_intersection"`
	}
	input := map[string]any{subjectKey: chain[len(chain)-1], "tool_id": d.ID, "tool_version": d.Version, "target_ref": d.Target, "remote_name": d.RemoteName, "secret_ref": d.SecretRef, "delegation": chain}
	for key, value := range extra {
		input[key] = value
	}
	e := r.call(ctx, "/credential", input, &out, "")
	if e != nil || out.Credential == "" || len(out.Credential) > orchestrator.MaxCredentialBytes || !out.ToolBound || (len(chain) > 1 && !out.PermissionIntersection) {
		return "", fmt.Errorf("tool-bound credential unavailable")
	}
	return out.Credential, nil
}

// Provider request field names.
const (
	subjectKey = "subject"
)
