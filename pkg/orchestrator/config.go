package orchestrator

import (
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"regexp"
)

const MCPProtocolVersion = "2025-11-25"

// ObserverFunc makes structured metadata-only auditing easy to integrate.
type ObserverFunc func(Event)

func (f ObserverFunc) Observe(e Event) { f(e) }

// Configuration files contain references/metadata, never credential values.
type ServiceConfig struct {
	// Environment names this deployment (for example dev, hml or prd). It is
	// written on every audit event and span and sent to trusted integrations
	// as X-KTO-Environment, so one registry can serve one catalog per
	// environment.
	Environment        string          `json:"environment,omitempty"`
	ToolFlags          json.RawMessage `json:"tool_flags,omitempty"`
	BatchEventsEnabled bool            `json:"batch_events_enabled,omitempty"`
	// OTLP exports execution spans to an OpenTelemetry endpoint.
	OTLP *OTLPConfig `json:"otlp,omitempty"`
	// DatadogLogs adds dd.* correlation fields to audit log lines (opt-in).
	DatadogLogs *DatadogLogsConfig `json:"datadog_logs,omitempty"`
	// RevocationCheckSeconds rechecks running executions and cancels revoked ones (0 disables).
	RevocationCheckSeconds int `json:"revocation_check_seconds,omitempty"`
	// SessionBudget caps model usage reported per chat.
	SessionBudget *SessionBudgetOptions `json:"session_budget,omitempty"`
	// SearchRankByOutcomes weights search ranking by observed tool reliability.
	SearchRankByOutcomes bool `json:"search_rank_by_outcomes,omitempty"`
	// AuditRequired refuses executions whose audit event cannot be queued.
	AuditRequired bool `json:"audit_required,omitempty"`
	// AuditRequiredFor is "all" (default) or "write": with "write", only
	// tools whose effect is write need reserved audit capacity.
	AuditRequiredFor    string              `json:"audit_required_for,omitempty"`
	SchemaCache         *SchemaCacheConfig  `json:"schema_cache,omitempty"`
	TraceContext        *TraceContextConfig `json:"trace_context,omitempty"`
	Listen              string              `json:"listen"`
	MetricsTokenFile    string              `json:"metrics_token_file,omitempty"`
	Mode                string              `json:"mode"`
	Registry            json.RawMessage     `json:"registry"`
	Auth                json.RawMessage     `json:"auth"`
	Credentials         json.RawMessage     `json:"credentials,omitempty"`
	Policy              json.RawMessage     `json:"policy,omitempty"`
	DispatchGuard       json.RawMessage     `json:"dispatch_guard,omitempty"`
	ResultCache         *CacheConfig        `json:"result_cache,omitempty"`
	Targets             json.RawMessage     `json:"targets"`
	CLI                 json.RawMessage     `json:"cli"`
	Internet            json.RawMessage     `json:"internet,omitempty"`
	InternetPolicy      json.RawMessage     `json:"internet_policy,omitempty"`
	TaskPolicy          json.RawMessage     `json:"task_policy,omitempty"`
	Concurrency         int                 `json:"concurrency"`
	QueueSize           int                 `json:"queue_size"`
	PerActorConcurrency int                 `json:"per_actor_concurrency,omitempty"`
	BatchParallelism    int                 `json:"batch_parallelism"`
	TimeoutSeconds      int                 `json:"timeout_seconds"`
	MemoryTargetMiB     int                 `json:"memory_target_mib,omitempty"`
	Outbound            egress.Config       `json:"outbound,omitempty"`
	DurableInbox        json.RawMessage     `json:"durable_inbox,omitempty"`
	LargeResults        *LargeResultsConfig `json:"large_results,omitempty"`
	Pulse               *pulse.Config       `json:"pulse,omitempty"`
	RateLimits          *RateLimitConfig    `json:"rate_limits,omitempty"`
	// ResultReveal lists, per tool ID, personal-data categories (email, phone,
	// name, address, birth_date, national_id, payment) its results keep
	// unmasked. Credentials are always masked.
	ResultReveal map[string][]string `json:"result_reveal,omitempty"`
	// Secrets configures tool_orchestrator_get_vault: backends, aliases and
	// the handle key (tool-api mode only). See docs/features/get-vault.md.
	Secrets json.RawMessage `json:"secrets,omitempty"`
	// Schedules configures tool_orchestrator_get_schedule: the coordinator
	// URL on API replicas, or the journal and the agent-runtime endpoint in
	// schedule-coordinator mode. See docs/features/get-schedule.md.
	Schedules json.RawMessage `json:"schedules,omitempty"`
	// Standards configures tool_orchestrator_get_standard: the validator
	// service and the profiles. See docs/features/get-standard.md.
	Standards json.RawMessage `json:"standards,omitempty"`
}

// LargeResultsConfig enables paged large results in tool-api mode. Zero values
// select the defaults documented on LargeResultOptions.
type LargeResultsConfig struct {
	InlineBytes int           `json:"inline_bytes,omitempty"`
	MaxBytes    int           `json:"max_bytes,omitempty"`
	PageBytes   int           `json:"page_bytes,omitempty"`
	TTLSeconds  int           `json:"ttl_seconds,omitempty"`
	TotalBytes  int           `json:"total_bytes,omitempty"`
	ActorBytes  int           `json:"actor_bytes,omitempty"`
	Entries     int           `json:"entries,omitempty"`
	PeerService string        `json:"peer_service,omitempty"`
	PeerPort    int           `json:"peer_port,omitempty"`
	PeerTLS     *PeerTLSFiles `json:"peer_tls,omitempty"`
}

// PeerTLSFiles configures mutual TLS for the dedicated replica listener.
type PeerTLSFiles struct {
	CAFile   string `json:"ca_file"`
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
}

type CacheConfig struct {
	Enabled    bool `json:"enabled"`
	Entries    int  `json:"entries"`
	Bytes      int  `json:"bytes"`
	TTLSeconds int  `json:"ttl_seconds"`
}

// SchemaCacheConfig enables bounded, identity-scoped compilation reuse only.
type SchemaCacheConfig struct {
	Enabled          bool `json:"enabled"`
	Entries          int  `json:"entries,omitempty"`
	SchemaBytes      int  `json:"schema_bytes,omitempty"`
	PerTenantEntries int  `json:"per_tenant_entries,omitempty"`
	TTLSeconds       int  `json:"ttl_seconds,omitempty"`
}

var environmentName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)

// ValidEnvironment accepts an empty environment or a short lowercase name.
func ValidEnvironment(name string) bool { return name == "" || environmentName.MatchString(name) }
