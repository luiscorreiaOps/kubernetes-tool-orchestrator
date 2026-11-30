package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

// GetVault (tool_orchestrator_get_vault) grants the use of an operator-defined
// secret alias with one tool, never its value. A grant is an opaque, sealed,
// single-use handle bound to the verified subject, the tool, its version and
// target, and the alias. The model passes it in Call.SecretHandles; at dispatch
// the core redeems it, rechecks the registry grant, resolves the value just in
// time and hands it to the executor only as a request header for that target.
// The value is masked in the result as a call literal and never cached.

const (
	// GetVaultToolName is the meta-tool that requests a secret handle.
	GetVaultToolName = "tool_orchestrator_get_vault"
	// MaxSecretAliases bounds the aliases a registry grants per tool.
	MaxSecretAliases = 16
	// MaxSecretHandles bounds the handles passed with one call.
	MaxSecretHandles = 4
	// MaxSecretHandleBytes bounds one encoded handle.
	MaxSecretHandleBytes = 512
	// MaxSecretPurposeBytes bounds the free-text purpose kept (masked) in the
	// audit event; it equals MaxIdentifierBytes so AuditID keeps it whole.
	MaxSecretPurposeBytes = MaxIdentifierBytes
	// MaxSecretValueBytes bounds a resolved value; it also stays below the
	// large-result masking overlap so a streamed echo is always found.
	MaxSecretValueBytes = 8 << 10

	secretStateGranted     = "granted"
	secretStateUnavailable = "unavailable"
	secretUnavailable      = "secret handle unavailable"

	secretGrantComponent   = "secret-grant"
	secretConsumeComponent = "secret-consume"
	secretResolveComponent = "secret-resolve"
)

// SecretBroker is the trusted secret port. Implementations keep the operator
// alias catalog, seal and redeem handles and resolve values from a backend.
// Every error must be an *Error whose Reason is one of SecretReasons; values,
// handles and backend text never appear in an error.
type SecretBroker interface {
	// AdmitGrant applies the grant rate limits; zero admits the request.
	AdmitGrant(Subject, string) time.Duration
	// Grant checks the operator catalog (alias, tool, target) and seals a handle.
	Grant(context.Context, SecretBinding, string) (SecretGrant, error)
	// Redeem opens and consumes a handle (single use) and checks it was
	// granted for the binding; the alias comes from the handle.
	Redeem(context.Context, string, SecretBinding) (SecretClaim, error)
	// Resolve fetches the alias value just in time, as its injected header.
	Resolve(context.Context, string) (SecretHeader, error)
	// RequireAudit refuses grants and redemptions whose events cannot be reserved.
	RequireAudit() bool
}

// SecretBinding is what a handle is bound to. Alias is empty for Redeem.
type SecretBinding struct {
	Subject Subject
	ToolID  string
	Version string
	Target  string
	Alias   string
}

// SecretGrant is a sealed handle. HandleID is an audit fingerprint that grants
// nothing; Handle itself is never logged or audited.
type SecretGrant struct {
	Handle   string
	HandleID string
	Expires  time.Time
}

// SecretClaim is a redeemed handle.
type SecretClaim struct {
	Alias    string
	HandleID string
}

// SecretHeader is one resolved value, already formatted for its header. Value
// is zeroed (best effort) once the executor returns.
type SecretHeader struct {
	Name  string
	Value []byte
}

// SecretReasons is the closed set of audit reasons of secret events.
var SecretReasons = map[string]bool{
	"alias_not_granted": true, "alias_unknown": true, "tool_not_allowed": true, "target_not_allowed": true,
	"tool_unavailable": true, "handle_invalid": true, "handle_expired": true, "handle_replayed": true,
	"instance_mismatch": true, "binding_mismatch": true, "consumed_capacity": true, "delegated_context": true,
	"audit_unavailable": true, "header_conflict": true, "backend_unreachable": true, "backend_rejected": true,
	"backend_timeout": true, "backend_overloaded": true, "backend_auth_failed": true, "response_too_large": true,
	"response_invalid": true, "value_type_mismatch": true, "value_invalid": true, "owner_unavailable": true, reasonInternal: true,
}

// SecretError is the error a SecretBroker returns: unavailable, with reason.
func SecretError(reason string) error {
	return &Error{Code: codeUnavailable, Message: secretUnavailable, Reason: reason}
}

func secretReason(err error) string {
	var e *Error
	if errors.As(err, &e) && SecretReasons[e.Reason] {
		return e.Reason
	}
	return reasonInternal
}

var (
	secretAliasName = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,62}$`)
	// handleInText finds a handle placed where handles are never honored.
	handleInText = regexp.MustCompile(`kvh_[A-Za-z0-9_-]{16,}`)
)

// ValidSecretAlias reports whether name is a well-formed alias name.
func ValidSecretAlias(name string) bool { return secretAliasName.MatchString(name) }

// ValidSecretAliases reports whether a registry alias list is well formed.
func ValidSecretAliases(aliases []string) bool {
	if len(aliases) > MaxSecretAliases {
		return false
	}
	seen := map[string]bool{}
	for _, alias := range aliases {
		if !ValidSecretAlias(alias) || seen[alias] {
			return false
		}
		seen[alias] = true
	}
	return true
}

// grantsAlias reports whether the registry definition grants alias; a
// malformed list grants nothing.
func grantsAlias(d Definition, alias string) bool {
	if !ValidSecretAliases(d.SecretAliases) {
		return false
	}
	for _, granted := range d.SecretAliases {
		if granted == alias {
			return true
		}
	}
	return false
}

// VaultRequest is the get_vault input. The agent names an alias and a bound
// tool; it can never name a source, URL, path or header.
type VaultRequest struct {
	Alias   string `json:"alias"`
	ToolID  string `json:"tool_id"`
	Version string `json:"version,omitempty"`
	Purpose string `json:"purpose,omitempty"`
}

// VaultGrant is the get_vault answer: a handle and its state, never a value.
// Every refusal is the same {"state":"unavailable"}.
type VaultGrant struct {
	State     string `json:"state"`
	Handle    string `json:"handle,omitempty"`
	ExpiresAt string `json:"expires_at,omitempty"`
	ToolID    string `json:"tool_id,omitempty"`
	Version   string `json:"version,omitempty"`
	Alias     string `json:"alias,omitempty"`
}

var unavailableGrant = VaultGrant{State: secretStateUnavailable}

// secretMetrics counts grants and redemptions by outcome; no labels carry
// identities or aliases.
type secretMetrics struct {
	granted, refused, limited      atomic.Uint64
	redeemed, rejected, unresolved atomic.Uint64
}

// SecretsEnabled reports whether get_vault is configured.
func (c *Core) SecretsEnabled() bool { return c.options.Secrets != nil }

func (c *Core) secretAudit() bool {
	return c.options.Secrets.RequireAudit() || c.options.AuditRequired
}

// secretEmitter returns how one secret event is emitted. When audit is
// required it reserves capacity first and fails when none is available.
func (c *Core) secretEmitter() (func(Event), bool) {
	if c.options.Observer == nil {
		return func(Event) {}, true
	}
	if !c.secretAudit() {
		return c.options.Observer.Observe, true
	}
	return c.options.Observer.(AuditReserver).Reserve()
}

func (c *Core) secretEvent(ctx context.Context, component string, s Subject, b SecretBinding, handleID, outcome, reason string) Event {
	event := Event{Component: component, Timestamp: time.Now().UTC(), InvocationID: InvocationID(ctx), TenantID: AuditID(s.TenantID), ActorID: AuditID(s.ActorID), AgentID: AuditID(s.AgentID), SessionID: AuditID(s.SessionID), ToolID: AuditID(b.ToolID), Outcome: outcome, ErrorReason: reason, SecretHandleID: handleID}
	if b.Version != "" {
		event.Version = AuditID(b.Version)
	}
	if b.Target != "" {
		event.Target = AuditID(b.Target)
	}
	if b.Alias != "" {
		event.SecretAlias = AuditID(b.Alias)
	}
	event.TraceID, event.SpanID, event.ParentSpanID = TraceContextIDs(ctx)
	return event
}

// GetVault grants a single-use handle for alias with a bound tool. Every
// refusal after input validation, including a disabled feature, an unknown or
// ungranted alias, an unbound tool, an unavailable registry or audit, returns
// the same unavailable state, so the answer reveals nothing about existence.
func (c *Core) GetVault(ctx context.Context, s Subject, in VaultRequest) (VaultGrant, error) {
	if !s.Valid() {
		return VaultGrant{}, fail(codeUnauthorized, "verified tenant, actor, product agent and session required")
	}
	if !ValidSecretAlias(in.Alias) || !ValidText(in.ToolID, MaxIdentifierBytes) || (in.Version != "" && !ValidText(in.Version, MaxVersionBytes)) || (in.Purpose != "" && !ValidText(in.Purpose, MaxSecretPurposeBytes)) {
		return VaultGrant{}, fail(codeInvalidArguments, "alias and tool_id required; version and purpose are optional and bounded")
	}
	if c.options.Secrets == nil {
		return unavailableGrant, nil
	}
	if e := c.NativeToolAvailable(ctx, s, GetVaultToolName); e != nil {
		return VaultGrant{}, e
	}
	if wait := c.options.Secrets.AdmitGrant(s, in.Alias); wait > 0 {
		c.secretCounts.limited.Add(1)
		return VaultGrant{}, &Error{Code: codeOverloaded, Message: "secret grant rate reached", RetryAfter: wait}
	}
	ctx, _ = withInvocation(ctx)
	emit, ok := c.secretEmitter()
	if !ok {
		c.secretCounts.refused.Add(1)
		return unavailableGrant, nil
	}
	work, cancel := context.WithTimeout(ctx, c.options.Timeout)
	defer cancel()
	binding, grant, reason := c.grantSecret(work, s, in)
	event := c.secretEvent(ctx, secretGrantComponent, s, binding, grant.HandleID, secretStateGranted, reason)
	if in.Purpose != "" {
		event.Purpose = AuditID(in.Purpose)
	}
	if reason != "" {
		event.Outcome = secretStateUnavailable
		emit(event)
		c.secretCounts.refused.Add(1)
		return unavailableGrant, nil
	}
	emit(event)
	c.secretCounts.granted.Add(1)
	return VaultGrant{State: secretStateGranted, Handle: grant.Handle, ExpiresAt: grant.Expires.UTC().Format(time.RFC3339), ToolID: binding.ToolID, Version: binding.Version, Alias: binding.Alias}, nil
}

// grantSecret runs the same binding, definition, version, remote-name and
// feature-flag checks as an execution, then requires the registry grant for
// this subject and finally the operator catalog. It returns a refusal reason.
func (c *Core) grantSecret(ctx context.Context, s Subject, in VaultRequest) (SecretBinding, SecretGrant, string) {
	binding := SecretBinding{Subject: s, ToolID: in.ToolID, Version: in.Version, Alias: in.Alias}
	if in.Version == "" {
		d, e := c.registry.Definition(ctx, s, in.ToolID)
		if e != nil || !ValidText(d.Version, MaxVersionBytes) {
			return binding, SecretGrant{}, "tool_unavailable"
		}
		in.Version = d.Version
	}
	d, _, _, e := c.authorizedDefinition(ctx, s, Call{ToolID: in.ToolID, Version: in.Version})
	if e != nil {
		return binding, SecretGrant{}, "tool_unavailable"
	}
	binding.Version, binding.Target = d.Version, d.Target
	if !grantsAlias(d, in.Alias) {
		return binding, SecretGrant{}, "alias_not_granted"
	}
	grant, e := c.options.Secrets.Grant(ctx, binding, in.Purpose)
	if e != nil {
		return binding, SecretGrant{}, secretReason(e)
	}
	return binding, grant, ""
}

type secretHandlesKey struct{}
type secretHeadersKey struct{}

func secretHandles(ctx context.Context) []string {
	handles, _ := ctx.Value(secretHandlesKey{}).([]string)
	return handles
}

// withSecretHandles validates the handles of a call and keeps them in ctx for
// dispatch. Handles placed in the arguments are refused, never honored.
func (c *Core) withSecretHandles(ctx context.Context, call Call) (context.Context, error) {
	if len(call.SecretHandles) > MaxSecretHandles {
		return ctx, fail(codeInvalidArguments, "too many secret handles")
	}
	seen := map[string]bool{}
	for _, handle := range call.SecretHandles {
		if !ValidText(handle, MaxSecretHandleBytes) || seen[handle] {
			return ctx, fail(codeInvalidArguments, "secret handles must be distinct and bounded")
		}
		seen[handle] = true
	}
	if c.options.Secrets != nil && handleInText.Match(call.Arguments) {
		return ctx, fail(codeInvalidArguments, "secret handles belong in secret_handles, never in arguments")
	}
	if len(call.SecretHandles) > 0 && c.options.Secrets == nil {
		return ctx, &Error{Code: codeUnavailable, Message: secretUnavailable, Reason: codeUnavailable}
	}
	return context.WithValue(ctx, secretHandlesKey{}, append([]string(nil), call.SecretHandles...)), nil
}

// SecretHeaders returns the headers resolved for the current dispatch. Only
// a trusted executor of http or mcp targets reads them, to add them to that
// target's request; it must refuse them for any other kind.
func SecretHeaders(ctx context.Context) []SecretHeader {
	headers, _ := ctx.Value(secretHeadersKey{}).([]SecretHeader)
	return headers
}

// zeroSecrets clears resolved values (best effort: copies made by the HTTP
// stack or the runtime are outside this control).
func zeroSecrets(headers []SecretHeader) {
	for _, header := range headers {
		clear(header.Value)
	}
}

// secretLiterals are the per-call masking literals: each injected value and
// its JSON-escaped form, so a tool echoing it back is masked.
func secretLiterals(credential string, headers []SecretHeader) []string {
	literals := []string{credential}
	for _, header := range headers {
		value := string(header.Value)
		literals = append(literals, value)
		encoded, _ := json.Marshal(value)
		if escaped := string(encoded[1 : len(encoded)-1]); escaped != value {
			literals = append(literals, escaped)
		}
		if bearer, ok := strings.CutPrefix(value, "Bearer "); ok {
			literals = append(literals, bearer)
		}
	}
	return literals
}

// redeemSecrets redeems every handle of the call for this exact dispatch.
// Any failure refuses the call with one uniform error; handles already
// redeemed stay burned.
func (c *Core) redeemSecrets(ctx context.Context, s Subject, d Definition) ([]SecretHeader, error) {
	handles := secretHandles(ctx)
	if len(handles) == 0 {
		return nil, nil
	}
	refused := staged(ctx, StageCredential, &Error{Code: codeUnavailable, Message: secretUnavailable, Reason: codeUnavailable})
	binding := SecretBinding{Subject: s, ToolID: d.ID, Version: d.Version, Target: d.Target}
	if len(DelegationSubjects(ctx)) > 1 {
		// A delegated sub-agent never consumes a handle: it could otherwise use
		// an alias that one of its ancestors was not granted.
		c.refuseSecret(ctx, s, binding, "delegated_context")
		return nil, refused
	}
	headers := make([]SecretHeader, 0, len(handles))
	names := map[string]bool{}
	for _, handle := range handles {
		header, e := c.redeemSecret(ctx, s, d, binding, handle)
		if e == nil && names[http.CanonicalHeaderKey(header.Name)] {
			zeroSecrets([]SecretHeader{header})
			e = refused
		}
		if e != nil {
			zeroSecrets(headers)
			return nil, refused
		}
		names[http.CanonicalHeaderKey(header.Name)] = true
		headers = append(headers, header)
	}
	return headers, nil
}

func (c *Core) refuseSecret(ctx context.Context, s Subject, b SecretBinding, reason string) {
	c.secretCounts.rejected.Add(1)
	if emit, ok := c.secretEmitter(); ok {
		emit(c.secretEvent(ctx, secretConsumeComponent, s, b, "", "rejected", reason))
	}
}

// redeemSecret consumes one handle, rechecks that the current registry
// definition still grants its alias for the same version and target, and only
// then resolves the value. Each step is audited before the next runs.
func (c *Core) redeemSecret(ctx context.Context, s Subject, d Definition, binding SecretBinding, handle string) (SecretHeader, error) {
	emit, ok := c.secretEmitter()
	if !ok {
		c.secretCounts.rejected.Add(1)
		return SecretHeader{}, SecretError("audit_unavailable")
	}
	claim, e := c.redeemHandle(ctx, handle, binding)
	binding.Alias = claim.Alias
	if e == nil {
		current, lookup := c.registry.Definition(ctx, s, d.ID)
		if lookup != nil || current.Version != d.Version || current.Target != d.Target || !grantsAlias(current, claim.Alias) {
			e = SecretError("alias_not_granted")
		}
	}
	if e != nil {
		c.secretCounts.rejected.Add(1)
		emit(c.secretEvent(ctx, secretConsumeComponent, s, binding, claim.HandleID, "rejected", secretReason(e)))
		return SecretHeader{}, e
	}
	emit(c.secretEvent(ctx, secretConsumeComponent, s, binding, claim.HandleID, "consumed", ""))
	resolved, ok := c.secretEmitter()
	if !ok {
		c.secretCounts.unresolved.Add(1)
		return SecretHeader{}, SecretError("audit_unavailable")
	}
	started := time.Now()
	header, e := c.options.Secrets.Resolve(ctx, claim.Alias)
	// The resolve event carries the backend latency.
	event := c.secretEvent(ctx, secretResolveComponent, s, binding, claim.HandleID, "resolved", "")
	event.DurationMS = time.Since(started).Milliseconds()
	if e != nil {
		c.secretCounts.unresolved.Add(1)
		event.Outcome, event.ErrorReason = "failed", secretReason(e)
		resolved(event)
		return SecretHeader{}, e
	}
	c.secretCounts.redeemed.Add(1)
	resolved(event)
	return header, nil
}

func (c *Core) secretMetrics(w io.Writer) {
	if c.options.Secrets == nil {
		return
	}
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_secret_grants_total counter\ntool_orchestrator_secret_grants_total{outcome=\"granted\"} %d\ntool_orchestrator_secret_grants_total{outcome=\"unavailable\"} %d\ntool_orchestrator_secret_grants_total{outcome=\"rate_limited\"} %d\n"+
		"# TYPE tool_orchestrator_secret_redemptions_total counter\ntool_orchestrator_secret_redemptions_total{outcome=\"resolved\"} %d\ntool_orchestrator_secret_redemptions_total{outcome=\"rejected\"} %d\ntool_orchestrator_secret_redemptions_total{outcome=\"unresolved\"} %d\n",
		c.secretCounts.granted.Load(), c.secretCounts.refused.Load(), c.secretCounts.limited.Load(), c.secretCounts.redeemed.Load(), c.secretCounts.rejected.Load(), c.secretCounts.unresolved.Load())
}

// GetVaultTool is the meta-tool listed when secrets are configured.
func GetVaultTool() Discovered {
	return Discovered{Entry: Entry{Name: GetVaultToolName, Description: "Request permission to use a secret alias with one discovered tool. Returns an opaque single-use handle (never the secret) to pass in secret_handles of that tool's execution, or state unavailable. Use only aliases listed in the tool's secret_aliases."},
		Schema: json.RawMessage(`{"type":"object","properties":{"alias":{"type":"string","minLength":1,"maxLength":63},"tool_id":{"type":"string","minLength":1},"version":{"type":"string"},"purpose":{"type":"string","maxLength":128}},"required":["alias","tool_id"],"additionalProperties":false}`)}
}

// executeToolWithHandles is the execute meta-tool when secrets are configured.
func executeToolWithHandles() Discovered {
	tool := ModelTools()[1]
	tool.Description += " Pass handles from tool_orchestrator_get_vault in secret_handles, never in arguments."
	tool.Schema = json.RawMessage(`{"type":"object","properties":{"tool_id":{"type":"string"},"version":{"type":"string"},"arguments":{"type":"object"},"secret_handles":{"type":"array","items":{"type":"string"},"maxItems":4,"uniqueItems":true}},"required":["tool_id","version","arguments"],"additionalProperties":false}`)
	return tool
}

func (s *Server) getVault(w http.ResponseWriter, r *http.Request, subject Subject) error {
	var in VaultRequest
	if e := decode(w, r, &in); e != nil {
		return e
	}
	out, e := s.Core.GetVault(r.Context(), subject, in)
	if e != nil {
		return e
	}
	send(w, 200, out)
	return nil
}
