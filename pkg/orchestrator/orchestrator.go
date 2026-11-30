// Package orchestrator is the core of KTO (Kubernetes Tool Orchestrator): tenant-scoped
// lazy tool discovery and bounded execution. Foundation-model calls, routing, RAG and
// memory stay in the agent runtime.
//
// Project: https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator
package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/xeipuuv/gojsonschema"
)

// Subject MUST come from verified server-side authentication, never model input.
// AgentID is a product-agent registry ID, not an AWS Bedrock Agent ID.
type Subject struct {
	TenantID  string `json:"tenant_id"`
	ActorID   string `json:"actor_id"`
	AgentID   string `json:"agent_id"`
	SessionID string `json:"session_id"`
}

func (s Subject) Valid() bool {
	return ValidText(s.TenantID, MaxIdentifierBytes) && ValidText(s.ActorID, MaxIdentifierBytes) && ValidText(s.AgentID, MaxIdentifierBytes) && ValidText(s.SessionID, MaxIdentifierBytes)
}

type Binding struct {
	ToolID string `json:"tool_id"`
	// RemoteName narrows an MCP binding to one tool, never the whole server.
	RemoteName string `json:"remote_name"`
}
type AgentBindings struct {
	Revision string    `json:"revision"`
	Tools    []Binding `json:"tools"`
}

// Entry is a slim catalog record. It deliberately has no schema/route/secret.
type Entry struct {
	ID          string `json:"tool_id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Version     string `json:"version"`
}
type Definition struct {
	Entry
	Schema     json.RawMessage `json:"input_schema"`
	Target     string          `json:"target"`
	RemoteName string          `json:"remote_name"`
	SecretRef  string          `json:"secret_ref,omitempty"`
	Effect     string          `json:"effect"`
	// InjectedArguments are set by the registry for the verified subject (for
	// example the knowledge bases a user may search). KTO writes them into the
	// arguments after schema validation, replacing any value the model sent;
	// the registry should leave them out of the schema shown to the model.
	InjectedArguments map[string]json.RawMessage `json:"injected_arguments,omitempty"`
	// SecretAliases are the get_vault aliases the registry lets this subject
	// use with this tool (names only, at most 16). The operator catalog must
	// also allow the tool and its target; both are required.
	SecretAliases []string `json:"secret_aliases,omitempty"`
}

// Discovered is safe to return to a model. Selected schemas are visible so it
// can construct correct arguments; execution-only metadata never leaves Core.
type Discovered struct {
	Entry
	Schema json.RawMessage `json:"input_schema"`
	// SecretAliases lists, when get_vault is configured, the alias names the
	// registry grants for this tool; never a source, path or header.
	SecretAliases []string `json:"secret_aliases,omitempty"`
}

// Registry implementations must enforce tenant + actor access to AgentID.
// Bindings is checked for EVERY execute. Metadata must project only Entry.
// Definition should do a point lookup by tenant + stable ToolID (not a GSI name).
type Registry interface {
	Bindings(context.Context, Subject) (AgentBindings, error)
	Metadata(context.Context, Subject, []string) ([]Entry, error)
	Definition(context.Context, Subject, string) (Definition, error)
}
type Credentials interface {
	ResolveTool(context.Context, Subject, Definition) (string, error)
}

// DelegatedCredentials must issue a credential restricted to the intersection
// of every ancestor's resource permissions. Falling back to a child's broader
// credential is prohibited. Implementations belong to the trusted platform.
type DelegatedCredentials interface {
	ResolveDelegated(context.Context, []Subject, Definition) (string, error)
}

// InvocationCredentials binds a private credential to the final arguments
// and the server-generated invocation ID, after dispatch authorization.
type InvocationCredentials interface {
	ResolveInvocation(context.Context, []Subject, Definition, json.RawMessage) (string, error)
}

// Executor resolves Target against a trusted allowlist. No caller-supplied URL.
// Implementations must isolate downstream sessions by Subject/credential.
type Executor interface {
	Execute(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error)
}

// Policy validates platform approvals and additional execution restrictions.
// Write tools require an explicit policy; model input cannot grant approval.
type Policy interface {
	Authorize(context.Context, Subject, Definition, json.RawMessage) error
}
type Event struct {
	// Environment is the operator-configured deployment environment (for
	// example dev, hml or prd), stamped on every event by the audit sink.
	Environment string `json:"environment,omitempty"`
	// Level is INFO, WARN or ERROR from the outcome (see AuditLevel).
	Level string `json:"level,omitempty"`
	// DD* correlate the event with traces in Datadog (datadog_logs, opt-in).
	DDService           string    `json:"dd.service,omitempty"`
	DDEnv               string    `json:"dd.env,omitempty"`
	DDVersion           string    `json:"dd.version,omitempty"`
	DDTraceID           string    `json:"dd.trace_id,omitempty"`
	DDSpanID            string    `json:"dd.span_id,omitempty"`
	FeatureFlagRevision string    `json:"feature_flag_revision,omitempty"`
	BatchID             string    `json:"batch_id,omitempty"`
	TraceID             string    `json:"trace_id,omitempty"`
	SpanID              string    `json:"span_id,omitempty"`
	ParentSpanID        string    `json:"parent_span_id,omitempty"`
	Component           string    `json:"component"`
	Timestamp           time.Time `json:"timestamp"`
	InvocationID        string    `json:"invocation_id"`
	TenantID            string    `json:"tenant_id"`
	ActorID             string    `json:"actor_id"`
	AgentID             string    `json:"agent_id"`
	SessionID           string    `json:"session_id"`
	ToolID              string    `json:"tool_id"`
	Version             string    `json:"version"`
	TaskID              string    `json:"task_id,omitempty"`
	ParentTaskID        string    `json:"parent_task_id,omitempty"`
	Outcome             string    `json:"outcome"`
	DurationMS          int64     `json:"duration_ms"`
	ExitCode            *int      `json:"exit_code,omitempty"`
	ResourceCount       int       `json:"resource_count,omitempty"`
	// Resource, FromState, ToState and Reason describe a pulse state change.
	Resource  string `json:"resource,omitempty"`
	FromState string `json:"from_state,omitempty"`
	ToState   string `json:"to_state,omitempty"`
	Reason    string `json:"reason,omitempty"`
	// TargetKind and Target name the executor kind and the operator-configured
	// target alias of a tool execution; TargetKind is "cache" for a cache hit.
	TargetKind string `json:"target_kind,omitempty"`
	Target     string `json:"target,omitempty"`
	// QueueMS is the admission wait and ExecutionMS the executor call; each is
	// present only when that step was reached. DurationMS stays the total.
	QueueMS     *int64 `json:"queue_ms,omitempty"`
	ExecutionMS *int64 `json:"execution_ms,omitempty"`
	// ResultBytes is the size of the protected result returned to the caller,
	// or of the stored result when LargeResult is set.
	ResultBytes int  `json:"result_bytes,omitempty"`
	LargeResult bool `json:"large_result,omitempty"`
	CacheHit    bool `json:"cache_hit,omitempty"`
	// ErrorStage and ErrorReason are controlled codes for a failure. They never
	// carry downstream text.
	ErrorStage  string `json:"error_stage,omitempty"`
	ErrorReason string `json:"error_reason,omitempty"`
	// Operation is upload, download or list for a workspace-file event.
	Operation string `json:"operation,omitempty"`
	// SecretAlias, SecretHandleID and Purpose describe a get_vault grant or a
	// handle redemption. The handle ID is a fingerprint, never the handle;
	// neither a value nor a hash of a value is ever part of an event.
	SecretAlias    string `json:"secret_alias,omitempty"`
	SecretHandleID string `json:"secret_handle_id,omitempty"`
	Purpose        string `json:"purpose,omitempty"`
	// ScheduleID names a get_schedule schedule; its text and plan are never
	// part of an event.
	ScheduleID string `json:"schedule_id,omitempty"`
}

// Observers receive neither credentials, arguments nor tool output.
type Observer interface{ Observe(Event) }
type Options struct {
	ToolFlags         ToolFlags
	RequiredFlagTools []string
	SchemaCache       *SchemaCacheOptions
	TraceContext      bool
	Registry          Registry
	Credentials       Credentials
	Executor          Executor
	Observer          Observer
	// RevocationCheck rechecks running executions this often and cancels those
	// whose access was removed (0 disables, at most 60 seconds).
	RevocationCheck time.Duration
	// SessionBudget caps model usage reported per chat; requires Pulse.
	SessionBudget *SessionBudgetOptions
	// RankByOutcomes orders search results by text relevance weighted by each
	// tool's observed target failures on this replica.
	RankByOutcomes bool
	// AuditRequired refuses an execution when its audit event cannot be
	// reserved; Observer must implement AuditReserver.
	AuditRequired bool
	// AuditWritesOnly limits AuditRequired to tools whose effect is write; a
	// read then runs, with its event counted as dropped when the queue is full.
	AuditWritesOnly        bool
	Policy                 Policy
	DispatchGuard          DispatchGuard
	ResultCache            *CacheOptions
	CacheAuthorizer        CacheAuthorizer
	Concurrency, QueueSize int
	// PerActorConcurrency bounds running core calls for one tenant actor on
	// this replica. Zero selects max(1, Concurrency/4).
	PerActorConcurrency   int
	BatchParallelism      int
	Timeout, QueueTimeout time.Duration
	// LargeResults, when set, pages results above the inline budget instead of
	// rejecting them; see LargeResultOptions.
	LargeResults *LargeResultOptions
	// ResultReveal leaves personal-data categories unmasked in the results of
	// the tools it names, keyed by tool ID. Credentials are always masked.
	ResultReveal map[string]protection.Reveal
	// Pulse, when set, receives one sample per dispatched execution for the
	// resource bound to the target, plus core saturation and audit hooks.
	Pulse *pulse.Registry
	// Secrets enables tool_orchestrator_get_vault and secret handles.
	Secrets SecretBroker
	// Schedules enables tool_orchestrator_get_schedule; ScheduleAgents, when
	// set, are the only product agents allowed to use it.
	Schedules      ScheduleBackend
	ScheduleAgents []string
	// Standards enables tool_orchestrator_get_standard and the enforced
	// profiles that guard tools before dispatch.
	Standards Standards
}
type Core struct {
	// registry is options.Registry behind the native-name reservation.
	registry                                 Registry
	flagNow                                  func() time.Time
	requiredFlags                            map[string]bool
	flagAllowed, flagDenied, flagUnavailable atomic.Uint64
	schemas                                  *schemaCache
	closed                                   atomic.Bool
	closeOnce                                sync.Once
	options                                  Options
	cache                                    *resultCache
	large                                    *largeResults
	slots, pending                           chan struct{}
	taskWorkers                              chan struct{}
	actors                                   *actorAdmission
	requests, failures                       atomic.Uint64
	toolMetrics                              *toolMetrics
	budget                                   *sessionBudget
	running                                  runningSet
	outcomes                                 [12]atomic.Uint64
	durations                                [13]atomic.Uint64
	durationNS                               atomic.Uint64
	secretCounts                             secretMetrics
}
type Error struct {
	Code    string
	Message string
	// Reason optionally refines Code for audit events with a controlled value;
	// it is never returned to callers.
	Reason string
	// RetryAfter is the wait advertised with an overloaded answer; zero
	// advertises one second.
	RetryAfter time.Duration
}

// Public error codes used across the package.
const (
	codeForbidden        = "forbidden"
	codeUnavailable      = "unavailable"
	codeVersionConflict  = "version_conflict"
	codeLimitExceeded    = "limit_exceeded"
	codeOverloaded       = "overloaded"
	codeTimeout          = "timeout"
	codeInvalidArguments = "invalid_arguments"
	codeUnauthorized     = "unauthorized"
)

const executionDeadlineMessage = "execution deadline reached"

func (e *Error) Error() string        { return e.Message }
func fail(code, message string) error { return &Error{Code: code, Message: message} }
func Code(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return "internal"
}
func validateAuditOptions(o Options) error {
	_, reserves := o.Observer.(AuditReserver)
	if o.AuditRequired && !reserves {
		return fmt.Errorf("audit_required needs an audit queue that reserves capacity")
	}
	if o.Secrets != nil && o.Secrets.RequireAudit() && !reserves {
		return fmt.Errorf("secrets.require_audit needs an audit queue that reserves capacity")
	}
	return nil
}

func validateScheduleAgents(o Options) error {
	if len(o.ScheduleAgents) > MaxScheduleAgents || (len(o.ScheduleAgents) > 0 && o.Schedules == nil) {
		return fmt.Errorf("schedule agents need GetSchedule and at most %d entries", MaxScheduleAgents)
	}
	for _, id := range o.ScheduleAgents {
		if !ValidText(id, MaxIdentifierBytes) {
			return fmt.Errorf("invalid schedule agent ID")
		}
	}
	return nil
}

func requiredFlagSet(tools []string) (map[string]bool, error) {
	if len(tools) > MaxTools {
		return nil, fmt.Errorf("too many flag-controlled tools")
	}
	set := map[string]bool{}
	for _, id := range tools {
		if !ValidText(id, MaxIdentifierBytes) || set[id] {
			return nil, fmt.Errorf("invalid flag-controlled tool ID")
		}
		set[id] = true
	}
	return set, nil
}

func New(o Options) (*Core, error) {
	if o.Registry == nil || o.Executor == nil {
		return nil, fmt.Errorf("registry and executor required")
	}
	if o.RevocationCheck < 0 || o.RevocationCheck > maxRevocationCheck {
		return nil, fmt.Errorf("revocation check interval must be 0..60 seconds")
	}
	if o.SessionBudget != nil && o.Pulse == nil {
		return nil, fmt.Errorf("session_budget needs pulse: usage arrives with pulse reports")
	}
	budget, budgetError := newSessionBudget(o.SessionBudget)
	if budgetError != nil {
		return nil, budgetError
	}
	if e := validateAuditOptions(o); e != nil {
		return nil, e
	}
	if e := validateScheduleAgents(o); e != nil {
		return nil, e
	}
	requiredFlags, e := requiredFlagSet(o.RequiredFlagTools)
	if e != nil {
		return nil, e
	}
	o = withDefaults(o)
	if e := validateLimits(o); e != nil {
		return nil, e
	}
	schemas, e := newSchemaCache(o.SchemaCache)
	if e != nil {
		return nil, e
	}
	cache, e := configuredResultCache(o)
	if e != nil {
		return nil, e
	}
	large, e := configuredLargeResults(o)
	if e != nil {
		return nil, e
	}
	// An actor may hold the same fraction of admitted work as of execution slots.
	admitted := max(o.PerActorConcurrency, o.QueueSize*o.PerActorConcurrency/o.Concurrency)
	c := &Core{registry: nativeNamespaceGuard{o.Registry}, running: runningSet{all: map[uint64]runningExecution{}}, budget: budget, toolMetrics: newToolMetrics(), flagNow: time.Now, requiredFlags: requiredFlags, schemas: schemas, options: o, cache: cache, large: large, slots: make(chan struct{}, o.Concurrency), pending: make(chan struct{}, o.QueueSize), taskWorkers: make(chan struct{}, o.Concurrency), actors: newActorAdmission(o.PerActorConcurrency, admitted)}
	c.attachPulse()
	return c, nil
}

// withDefaults fills every unset limit. Defaults depend only on fields set
// before them, so validation can run afterwards in a single pass.
func withDefaults(o Options) Options {
	if o.Concurrency <= 0 {
		o.Concurrency = 8
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 64
	}
	if o.Timeout <= 0 {
		o.Timeout = 5 * time.Second
	}
	if o.QueueTimeout <= 0 {
		o.QueueTimeout = 500 * time.Millisecond
	}
	if o.BatchParallelism == 0 {
		o.BatchParallelism = min(o.Concurrency, MaxBatchParallelism)
	}
	if o.PerActorConcurrency == 0 {
		o.PerActorConcurrency = min(max(1, o.Concurrency/4), MaxPerActorConcurrency)
	}
	return o
}

func validateLimits(o Options) error {
	if o.QueueSize < o.Concurrency {
		return fmt.Errorf("queue size must include active calls")
	}
	if o.BatchParallelism < 1 || o.BatchParallelism > MaxBatchParallelism {
		return fmt.Errorf("batch parallelism exceeds supported envelope")
	}
	if o.Concurrency > MaxConcurrentExecutions || o.QueueSize > MaxQueuedExecutions || o.Timeout > MaxTimeoutSeconds*time.Second || o.QueueTimeout > 2*time.Second || o.PerActorConcurrency < 1 || o.PerActorConcurrency > min(o.Concurrency, MaxPerActorConcurrency) {
		return fmt.Errorf("configured limits exceed supported envelope")
	}
	return nil
}

func configuredResultCache(o Options) (*resultCache, error) {
	if o.ResultCache == nil {
		return nil, nil
	}
	if o.Policy == nil || o.CacheAuthorizer == nil {
		return nil, fmt.Errorf("result caching requires execution and cache policies")
	}
	return newResultCache(*o.ResultCache)
}
func (c *Core) Stats() (uint64, uint64) { return c.requests.Load(), c.failures.Load() }
func (c *Core) bindings(ctx context.Context, s Subject) (AgentBindings, error) {
	if c.closed.Load() {
		return AgentBindings{}, fail(codeUnavailable, "orchestrator is closed")
	}
	if !s.Valid() {
		return AgentBindings{}, fail(codeUnauthorized, "verified tenant, actor, product agent and session required")
	}
	b, e := c.registry.Bindings(ctx, s)
	if e != nil {
		return AgentBindings{}, fail(codeForbidden, "product-agent access unavailable or forbidden")
	}
	if len(b.Tools) > MaxBindingsPerAgent || !ValidText(b.Revision, MaxVersionBytes) {
		return AgentBindings{}, fail(codeLimitExceeded, "agent binding envelope exceeded")
	}
	return b, nil
}
func ids(b AgentBindings) []string {
	out := make([]string, 0, len(b.Tools))
	for _, t := range b.Tools {
		out = append(out, t.ToolID)
	}
	return out
}
func bound(b AgentBindings, id string) (Binding, bool) {
	for _, t := range b.Tools {
		if t.ToolID == id {
			return t, true
		}
	}
	return Binding{}, false
}
func (c *Core) Index(ctx context.Context, s Subject) ([]Entry, error) {
	if c.options.ToolFlags != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.options.Timeout)
		defer cancel()
	}
	b, e := c.bindings(ctx, s)
	if e != nil {
		return nil, e
	}
	entries, e := c.registry.Metadata(ctx, s, ids(b))
	if e != nil {
		return nil, fail(codeUnavailable, "catalog metadata unavailable")
	}
	if len(entries) > MaxBindingsPerAgent {
		return nil, fail(codeLimitExceeded, "catalog metadata envelope exceeded")
	}
	out := []Entry{}
	for _, t := range entries {
		if !ValidEntry(t) {
			return nil, fail(codeLimitExceeded, "catalog metadata entry invalid or oversized")
		}
		if _, ok := bound(b, t.ID); ok {
			if err := c.checkToolFlags(ctx, s, t); err != nil {
				if Code(err) == codeForbidden {
					continue
				}
				return nil, err
			}
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

var terms = regexp.MustCompile(`[\p{L}\p{N}]+`)

func (c *Core) Search(ctx context.Context, s Subject, query string, limit int) ([]Discovered, error) {
	if c.options.ToolFlags != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.options.Timeout)
		defer cancel()
	}
	if strings.TrimSpace(query) == "" || len(query) > 1024 || limit < 1 || limit > 5 {
		return nil, fail(codeInvalidArguments, "query required; limit must be 1..5")
	}
	entries, e := c.Index(ctx, s)
	if e != nil {
		return nil, e
	}
	var weight func(Entry) float64
	if c.options.RankByOutcomes {
		weight = func(e Entry) float64 { return c.toolMetrics.reliability(AuditID(e.ID)) }
	}
	matches := rankEntries(entries, query, weight)
	out := []Discovered{}
	budget := len(`{"tools":[]}`)
	for i := 0; i < len(matches) && i < limit; i++ {
		d, e := c.registry.Definition(ctx, s, matches[i].entry.ID)
		if e != nil {
			return nil, fail(codeUnavailable, "selected tool definition unavailable")
		}
		if d.ID != matches[i].entry.ID || d.Version != matches[i].entry.Version {
			return nil, fail(codeVersionConflict, "catalog changed; repeat discovery")
		}
		if e = c.checkToolFlags(ctx, s, d.Entry); e != nil {
			return nil, e
		}
		if _, e = c.compiledSchema(ctx, s, d); e != nil {
			return nil, schemaValidationFailure(e, "selected schema invalid or oversized")
		}
		discovered := Discovered{Entry: d.Entry, Schema: d.Schema}
		if c.options.Secrets != nil && len(d.SecretAliases) > 0 && ValidSecretAliases(d.SecretAliases) {
			discovered.SecretAliases = append([]string(nil), d.SecretAliases...)
		}
		encoded, _ := json.Marshal(discovered)
		itemBytes := len(encoded) + 1
		if budget+itemBytes > MaxSearchBytes {
			break
		}
		budget += itemBytes
		out = append(out, discovered)
	}
	return out, nil
}
func ValidateSchema(schema json.RawMessage) error {
	_, e := compileSchema(schema)
	return e
}

func compileSchema(schema json.RawMessage) (*gojsonschema.Schema, error) {
	if len(schema) == 0 || len(schema) > MaxSchemaBytes {
		return nil, fmt.Errorf("schema missing or too large")
	}
	node, decodeError := decodeDocument(schema)
	if decodeError != nil {
		return nil, fmt.Errorf("invalid schema JSON")
	}
	count := 0
	if !boundedJSON(node, 0, &count, true) {
		return nil, fmt.Errorf("unsupported schema dialect, reference, or structure")
	}
	m, ok := node.(map[string]any)
	if !ok || m["type"] != "object" {
		return nil, fmt.Errorf("object schema required")
	}
	loader := gojsonschema.NewSchemaLoader()
	loader.Draft = gojsonschema.Draft7
	loader.AutoDetect = false
	compiled, e := loader.Compile(gojsonschema.NewRawLoader(node))
	if e != nil {
		return nil, fmt.Errorf("registered schema compilation failed")
	}
	return compiled, nil
}

type Call struct {
	ToolID    string          `json:"tool_id"`
	Version   string          `json:"version"`
	Arguments json.RawMessage `json:"arguments"`
	// SecretHandles are get_vault handles for this call. They are kept apart
	// from the arguments: never validated against the schema, passed to a
	// policy, cached, audited or sent downstream.
	SecretHandles []string `json:"secret_handles,omitempty"`
}

func (c *Core) Execute(ctx context.Context, s Subject, call Call) (output json.RawMessage, err error) {
	started := time.Now()
	ctx, _ = withInvocation(ctx)
	if c.options.TraceContext {
		ctx = withInvocationTraceContext(ctx)
	}
	ctx, trace := withTrace(ctx)
	c.requests.Add(1)
	emit, e := c.auditEmitter()
	if e != nil {
		c.failures.Add(1)
		c.record(Code(e), time.Since(started))
		return nil, e
	}
	defer func() { c.observeExecution(ctx, started, s, call, trace, output, err, emit) }()
	if ctx.Err() != nil {
		return nil, staged(ctx, StageAdmission, fail(codeTimeout, executionDeadlineMessage))
	}
	if !ValidText(call.ToolID, MaxIdentifierBytes) || !ValidText(call.Version, MaxVersionBytes) || len(call.Arguments) == 0 || len(call.Arguments) > MaxArgumentBytes {
		return nil, staged(ctx, StageValidation, fail(codeInvalidArguments, "tool_id, discovered version and arguments required"))
	}
	if ctx, e = c.withSecretHandles(ctx, call); e != nil {
		return nil, staged(ctx, StageValidation, e)
	}
	work, cancel := context.WithTimeout(ctx, c.options.Timeout)
	defer cancel()
	return c.executeTool(work, s, call)
}

// AuditReserver is an audit sink that can hold capacity for an event before
// the action it records runs.
type AuditReserver interface {
	Reserve() (func(Event), bool)
}

// auditEmitter returns how the execution event is emitted. With AuditRequired
// it reserves audit capacity first and refuses the execution when none is
// available, so no execution runs without its event.
func (c *Core) auditEmitter() (func(Event), error) {
	if c.options.Observer == nil {
		return nil, nil
	}
	if !c.options.AuditRequired || c.options.AuditWritesOnly {
		return c.options.Observer.Observe, nil
	}
	emit, ok := c.options.Observer.(AuditReserver).Reserve()
	if !ok {
		return nil, fail(codeUnavailable, "audit capacity unavailable; execution refused")
	}
	return emit, nil
}

func (c *Core) observeExecution(ctx context.Context, started time.Time, s Subject, call Call, trace *executionTrace, output json.RawMessage, err error, emit func(Event)) {
	if trace.emit != nil {
		emit = trace.emit
	}
	outcome := "ok"
	if err != nil {
		outcome = Code(err)
		c.failures.Add(1)
	}
	c.record(outcome, time.Since(started))
	if trace.target != "" {
		c.toolMetrics.record(AuditID(call.ToolID), trace.target, AuditID(call.Version), outcome, time.Since(started))
	}
	if c.options.Observer != nil {
		taskID, parentTaskID := taskAuditIDs(ctx)
		event := Event{Component: "tool-execution", Timestamp: time.Now().UTC(), InvocationID: InvocationID(ctx), TenantID: AuditID(s.TenantID), ActorID: AuditID(s.ActorID), AgentID: AuditID(s.AgentID), SessionID: AuditID(s.SessionID), ToolID: AuditID(call.ToolID), Version: AuditID(call.Version), TaskID: taskID, ParentTaskID: parentTaskID, Outcome: metricOutcomes[outcomeIndex(outcome)], DurationMS: time.Since(started).Milliseconds()}
		event.FeatureFlagRevision = trace.flagRevision
		event.BatchID, _ = ctx.Value(batchEventKey{}).(string)
		event.TraceID, event.SpanID, event.ParentSpanID = TraceContextIDs(ctx)
		trace.apply(&event, output, err)
		emit(event)
	}
}
func (c *Core) authorizedDefinition(ctx context.Context, s Subject, call Call) (Definition, Binding, string, error) {
	bindings, e := c.bindings(ctx, s)
	if e != nil {
		return Definition{}, Binding{}, "", e
	}
	binding, ok := bound(bindings, call.ToolID)
	if !ok {
		return Definition{}, Binding{}, "", fail(codeForbidden, "tool unavailable or forbidden")
	}
	d, e := c.registry.Definition(ctx, s, call.ToolID)
	if e != nil {
		return Definition{}, Binding{}, "", fail(codeForbidden, "tool unavailable or forbidden")
	}
	if d.ID != call.ToolID || d.Version != call.Version {
		return Definition{}, Binding{}, "", fail(codeVersionConflict, "tool changed; repeat discovery")
	}
	if binding.RemoteName == "" || binding.RemoteName != d.RemoteName {
		return Definition{}, Binding{}, "", fail(codeForbidden, "individual remote tool is not bound to product agent")
	}

	if e = c.checkToolFlags(ctx, s, d.Entry); e != nil {
		return Definition{}, Binding{}, "", e
	}
	return d, binding, bindings.Revision, nil
}
func (c *Core) executeTool(ctx context.Context, s Subject, call Call) (json.RawMessage, error) {
	if e := authorizeTask(ctx, c, s, call.ToolID); e != nil {
		return nil, staged(ctx, StageAuthorization, e)
	}
	d, binding, revision, e := c.authorizedDefinition(ctx, s, call)
	if e != nil {
		return nil, staged(ctx, StageAuthorization, e)
	}
	trace := traceOf(ctx)
	trace.bind(c, d)
	if c.budget != nil {
		if e = c.budget.check(s); e != nil {
			return nil, staged(ctx, StageAdmission, e)
		}
	}
	queued := time.Now()
	release, e := c.admit(ctx, s)
	trace.queue = elapsedSince(queued)
	if e != nil {
		return nil, staged(ctx, StageAdmission, e)
	}
	defer release()
	if e = c.checkToolFlags(ctx, s, d.Entry); e != nil {
		return nil, e
	}
	if e = c.validateArguments(ctx, s, d, call.Arguments); e != nil {
		return nil, staged(ctx, StageValidation, e)
	}
	if call.Arguments, e = injectArguments(d, call.Arguments); e != nil {
		return nil, staged(ctx, StageValidation, e)
	}
	if e = c.recheckBinding(ctx, s, d, binding, revision); e != nil {
		return nil, staged(ctx, StageAuthorization, e)
	}
	if e = c.authorizeEffect(ctx, s, d, call.Arguments); e != nil {
		return nil, staged(ctx, StageAuthorization, e)
	}
	if e = c.enforceStandard(ctx, s, d, call.Arguments); e != nil {
		return nil, staged(ctx, StageValidation, e)
	}
	if c.options.AuditRequired && c.options.AuditWritesOnly && d.Effect == "write" {
		emit, ok := c.options.Observer.(AuditReserver).Reserve()
		if !ok {
			return nil, staged(ctx, StageAdmission, fail(codeUnavailable, "audit capacity unavailable; write refused"))
		}
		trace.emit = emit
	}
	return c.executeWithCache(ctx, s, d, binding, revision, call.Arguments)
}

// admit reserves a core queue entry, then the actor's per-replica share, then
// a global execution slot. Queued waits for the actor share and the global slot
// together are bounded by QueueTimeout. Every failure releases what it holds.
func (c *Core) admit(ctx context.Context, s Subject) (func(), error) {
	select {
	case c.pending <- struct{}{}:
	default:
		return nil, fail(codeOverloaded, "execution queue full")
	}
	key := actorKey{s.TenantID, s.ActorID}
	gate, ok := c.actors.join(key)
	if !ok {
		<-c.pending
		return nil, fail(codeOverloaded, "per-user execution share exhausted")
	}
	leave := func() { c.actors.leave(key, gate); <-c.pending }
	timer := time.NewTimer(c.options.QueueTimeout)
	defer timer.Stop()
	select {
	case gate.running <- struct{}{}:
	case <-ctx.Done():
		leave()
		return nil, fail(codeTimeout, executionDeadlineMessage)
	case <-timer.C:
		leave()
		return nil, fail(codeOverloaded, "per-user execution concurrency reached")
	}
	select {
	case c.slots <- struct{}{}:
		return func() { <-c.slots; <-gate.running; leave() }, nil
	case <-ctx.Done():
		<-gate.running
		leave()
		return nil, fail(codeTimeout, executionDeadlineMessage)
	case <-timer.C:
		<-gate.running
		leave()
		return nil, fail(codeOverloaded, "execution queue deadline reached")
	}
}
func (c *Core) executeAndProtect(ctx context.Context, s Subject, d Definition, args json.RawMessage, credential string) (json.RawMessage, error) {
	if ctx.Err() != nil {
		return nil, staged(ctx, StageDispatch, fail(codeTimeout, executionDeadlineMessage))
	}
	if e := authorizeTask(ctx, c, s, d.ID); e != nil {
		return nil, staged(ctx, StageAuthorization, e)
	}
	if e := c.checkToolFlags(ctx, s, d.Entry); e != nil {
		return nil, e
	}
	expires, guardError := c.authorizeDispatch(ctx, s, d, args)
	if guardError != nil {
		return nil, guardError
	}
	if resolver, ok := c.options.Credentials.(InvocationCredentials); ok && d.SecretRef != "" {
		chain := DelegationSubjects(ctx)
		if len(chain) < 2 {
			chain = []Subject{s}
		}
		credential, guardError = resolver.ResolveInvocation(ctx, chain, d, args)
		if guardError != nil || credential == "" || len(credential) > MaxCredentialBytes {
			return nil, staged(ctx, StageCredential, fail(codeUnavailable, "invocation credential resolution failed"))
		}
	}
	if checkpoint, ok := ctx.Value(dispatchCheckpointKey{}).(func(context.Context) error); ok {
		if e := checkpoint(ctx); e != nil {
			return nil, staged(ctx, StageDispatch, fail(codeUnavailable, "dispatch checkpoint could not be committed"))
		}
	}
	if e := checkDispatchDeadline(ctx, expires); e != nil {
		return nil, e
	}
	if e := c.checkToolFlags(ctx, s, d.Entry); e != nil {
		return nil, e
	}
	secrets, e := c.redeemSecrets(ctx, s, d)
	if e != nil {
		return nil, e
	}
	defer zeroSecrets(secrets)
	literals := secretLiterals(credential, secrets)
	if len(secrets) > 0 {
		ctx = context.WithValue(ctx, secretHeadersKey{}, secrets)
	}
	if streamer, ok := c.resultStreamer(d.Target); ok {
		return c.executeStreaming(ctx, s, d, args, credential, literals, streamer)
	}
	started := time.Now()
	dispatch, unwatch := c.watchRevocation(ctx, s, d)
	output, e := c.options.Executor.Execute(dispatch, s, d, args, credential)
	revoked := errors.Is(context.Cause(dispatch), errRevoked)
	unwatch()
	traceOf(ctx).execution = elapsedSince(started)
	if revoked {
		return nil, staged(ctx, StageAuthorization, fail(codeForbidden, errRevoked.Error()))
	}
	c.recordPulse(ctx, d.Target, started, e)
	if ctx.Err() != nil {
		return nil, staged(ctx, StageDownstream, fail(codeTimeout, "tool execution timed out"))
	}
	if e != nil {
		return nil, staged(ctx, StageDownstream, downstreamFailure(e))
	}
	output, e = c.protectOrKeep(ctx, s, d, output, literals)
	if e != nil {
		return nil, staged(ctx, StageProtection, e)
	}
	return output, nil
}

// downstreamFailure maps an executor error to the generic error returned to
// the caller. A controlled downstream reason is kept for the audit event only.
func downstreamFailure(e error) error {
	switch Code(e) {
	case codeTimeout:
		return fail(codeTimeout, "tool execution timed out")
	case codeOverloaded:
		return fail(codeOverloaded, "tool execution capacity reached")
	case codeForbidden:
		return fail(codeForbidden, "tool policy denied the operation")
	case codeUnavailable:
		return fail(codeUnavailable, "tool dependency unavailable")
	case codeLimitExceeded:
		return fail(codeLimitExceeded, "tool operation exceeds envelope")
	}
	failure := &Error{Code: "execution_failed", Message: "downstream tool failed"}
	if reason := AuditReason(e); reason != reasonInternal && reason != "execution_failed" {
		failure.Reason = reason
	}
	return failure
}

const invalidResultMessage = "invalid or oversized tool result"

func configuredLargeResults(o Options) (*largeResults, error) {
	if o.LargeResults == nil {
		return nil, nil
	}
	return newLargeResults(*o.LargeResults)
}

// protectOrKeep returns small results directly. With large results enabled, a
// result above the inline budget, or beyond the structural bounds for inline
// results, is masked and kept, and the model receives a preview and reference.
func (c *Core) protectOrKeep(ctx context.Context, s Subject, d Definition, output json.RawMessage, literals []string) (json.RawMessage, error) {
	reveal := c.reveal(d)
	if c.large == nil {
		return protectResult(output, literals, reveal)
	}
	if len(output) <= c.large.options.InlineBytes {
		if cleaned, e := protectResult(output, literals, reveal); e == nil && len(cleaned) <= c.large.options.InlineBytes {
			return cleaned, nil
		}
	}
	if len(output) > c.large.options.MaxBytes {
		return nil, DownstreamError(ReasonResponseTooLarge, invalidResultMessage)
	}
	if !json.Valid(output) {
		return nil, DownstreamError(ReasonInvalidResult, invalidResultMessage)
	}
	select {
	case c.large.masking <- struct{}{}:
	case <-ctx.Done():
		return nil, fail(codeTimeout, "large result redaction deadline reached")
	}
	ref, body := c.large.keep(s, DelegationSubjects(ctx), output, literals, reveal, resultScope(d))
	<-c.large.masking
	trace := traceOf(ctx)
	trace.large, trace.resultBytes = true, len(body)
	return c.large.envelope(ref, body), nil
}

// LargeResultsEnabled reports whether paged large results are configured.
func (c *Core) LargeResultsEnabled() bool { return c.large != nil }

// ReadResult returns a page or search matches of a stored large result.
func (c *Core) ReadResult(s Subject, in ResultRead) (ResultPage, error) {
	return c.ReadResultContext(context.Background(), s, in)
}

// ReadResultContext rechecks the current tool grant for every participant
// before returning another page.
func (c *Core) ReadResultContext(ctx context.Context, s Subject, in ResultRead) (ResultPage, error) {
	if c.large == nil {
		return ResultPage{}, largeResultMissing()
	}
	if !ValidText(in.ResultRef, 256) || in.Offset < 0 || in.Limit < 0 || in.MaxMatches < 0 || (in.Query != "" && !ValidText(in.Query, MaxLargeResultQueryBytes)) {
		return ResultPage{}, fail(codeInvalidArguments, "invalid result read request")
	}
	work, cancel := context.WithTimeout(ctx, c.options.Timeout)
	defer cancel()
	return c.large.read(s, in, func(entry *largeEntry) bool {
		for _, reader := range entry.readers {
			d, _, _, err := c.authorizedDefinition(work, reader, Call{ToolID: entry.scope.toolID, Version: entry.scope.version})
			if err != nil || resultScope(d) != entry.scope {
				return false
			}
		}
		return work.Err() == nil
	})
}

// LargeResultSelf returns this replica's routable address, if configured.
func (c *Core) LargeResultSelf() string {
	if c.large == nil {
		return ""
	}
	return c.large.options.Self
}

// LargeResultPeer reports whether address is a confirmed peer replica.
func (c *Core) LargeResultPeer(ctx context.Context, address string) bool {
	return c.large != nil && c.large.options.Peers != nil && address != c.large.options.Self && c.large.options.Peers.Contains(ctx, address)
}

type rankedEntry struct {
	entry Entry
	score float64
}

// shortTerm is the length below which a term only adds to an entry that a
// longer term already matched, so the articles and prepositions of a whole
// user sentence used as the query do not match every tool.
const shortTerm = 3

// queryTerms returns the distinct lowercase terms of query; a repeated word
// counts once.
func queryTerms(query string) (long, short []string) {
	seen := map[string]bool{}
	for _, term := range terms.FindAllString(strings.ToLower(query), -1) {
		if seen[term] {
			continue
		}
		seen[term] = true
		if utf8.RuneCountInString(term) < shortTerm {
			short = append(short, term)
		} else {
			long = append(long, term)
		}
	}
	return long, short
}

// termScore weighs a term found in the name above one in the description.
func termScore(name, description string, terms []string) float64 {
	score := 0.0
	for _, term := range terms {
		if strings.Contains(name, term) {
			score += 5
		}
		if strings.Contains(description, term) {
			score++
		}
	}
	return score
}

// rankEntries orders entries by text relevance, multiplied by weight(entry)
// when weight is not nil (for example the tool's observed reliability).
// When the query has terms of at least three letters, an entry must match
// one of them; shorter terms then only refine the order. A query made only
// of short terms (such as "s3") matches on them as before.
func rankEntries(entries []Entry, query string, weight func(Entry) float64) []rankedEntry {
	matches := []rankedEntry{}
	long, short := queryTerms(query)
	for _, t := range entries {
		name, description := strings.ToLower(t.Name), strings.ToLower(t.Description)
		var score float64
		if len(long) == 0 {
			score = termScore(name, description, short)
		} else if score = termScore(name, description, long); score > 0 {
			score += termScore(name, description, short)
		}
		if score > 0 && weight != nil {
			score *= weight(t)
		}
		if score > 0 {
			matches = append(matches, rankedEntry{t, score})
		}
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].score == matches[j].score {
			return matches[i].entry.ID < matches[j].entry.ID
		}
		return matches[i].score > matches[j].score
	})

	return matches
}
func validateCallArguments(d Definition, argumentsJSON json.RawMessage) error {
	compiled, schemaError := compileSchema(d.Schema)
	if schemaError != nil {
		return fail("invalid_schema", "tool schema unavailable")
	}
	return validateCompiledArguments(compiled, argumentsJSON)
}

func validateCompiledArguments(compiled *gojsonschema.Schema, argumentsJSON json.RawMessage) error {
	arguments, decodeError := decodeDocument(argumentsJSON)
	count := 0
	if decodeError != nil || !boundedJSON(arguments, 0, &count, false) {
		return fail(codeInvalidArguments, "argument structure exceeds supported envelope")
	}
	v, e := compiled.Validate(gojsonschema.NewRawLoader(arguments))
	if e != nil || !v.Valid() {
		return fail(codeInvalidArguments, "arguments do not match selected schema")
	}

	return nil
}

func (c *Core) recheckBinding(ctx context.Context, s Subject, d Definition, binding Binding, revision string) error {
	// Recheck revocation after queueing, before resolving credentials or dispatch.
	fresh, e := c.bindings(ctx, s)
	if e != nil {
		return e
	}
	latest, ok := bound(fresh, d.ID)
	if !ok || latest != binding || fresh.Revision != revision {
		return fail(codeVersionConflict, "bindings changed; repeat discovery")
	}
	current, e := c.registry.Definition(ctx, s, d.ID)
	if e != nil || current.Version != d.Version {
		return fail(codeVersionConflict, "tool changed; repeat discovery")
	}

	return nil
}

func (c *Core) authorizeEffect(ctx context.Context, s Subject, d Definition, arguments json.RawMessage) error {
	if d.Effect != "read" && d.Effect != "write" {
		return fail(codeForbidden, "tool effect must be explicitly classified")
	}
	if d.Effect == "write" && c.options.Policy == nil {
		return fail(codeForbidden, "write tool requires an approval policy")
	}
	if e := authorizeTaskResources(ctx, c, d, arguments); e != nil {
		return e
	}
	if c.options.Policy != nil {
		if e := c.options.Policy.Authorize(ctx, s, d, arguments); e != nil {
			return fail(codeForbidden, "platform execution policy denied tool")
		}
	}

	return nil
}

func (c *Core) resolveCredential(ctx context.Context, s Subject, d Definition) (string, error) {
	if d.SecretRef == "" {
		return "", nil
	}
	if c.options.Credentials == nil {
		return "", fail(codeUnavailable, "credential resolver unavailable")
	}
	if _, ok := c.options.Credentials.(InvocationCredentials); ok {
		return "", nil
	}
	credential, e := c.taskCredential(ctx, s, d)
	if e != nil || credential == "" || len(credential) > MaxCredentialBytes {
		return "", fail(codeUnavailable, "credential resolution failed")
	}
	return credential, nil
}

func protectResult(output json.RawMessage, literals []string, reveal protection.Reveal) (json.RawMessage, error) {
	if len(output) > MaxResultBytes {
		return nil, DownstreamError(ReasonResponseTooLarge, invalidResultMessage)
	}
	result, decodeError := decodeDocument(output)
	count := 0
	if decodeError != nil || !boundedJSON(result, 0, &count, false) {
		return nil, DownstreamError(ReasonInvalidResult, invalidResultMessage)
	}
	cleaned, _ := protection.JSONReveal(output, literals, reveal)
	if len(cleaned) > MaxResultBytes {
		return nil, DownstreamError(ReasonResponseTooLarge, "redacted output exceeds envelope")
	}
	return cleaned, nil
}

// reveal is the set of personal-data categories d's results keep unmasked.
func (c *Core) reveal(d Definition) protection.Reveal { return c.options.ResultReveal[d.ID] }
