package internet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// Config contains operator-owned endpoints and file references, never model input.
type Config struct {
	Enabled          bool          `json:"enabled"`
	SearxngEndpoint  string        `json:"searxng_endpoint"`
	BraveKeyFile     string        `json:"brave_key_file"`
	ReferenceKeyFile string        `json:"reference_key_file"`
	Concurrency      int           `json:"concurrency"`
	ProtectedDomains []string      `json:"protected_domains"`
	DomainListFile   string        `json:"domain_list_file"`
	DomainListSHA256 string        `json:"domain_list_sha256"`
	Outbound         egress.Config `json:"outbound,omitempty"`
	// UserAgent identifies page and search requests. Empty selects
	// DefaultUserAgent; a value must be bounded printable ASCII.
	UserAgent string `json:"user_agent,omitempty"`
}

// Event is one payload-free worker observation. Code is the public error code
// of a failure; Stage and Reason are the worker's controlled failure codes.
type Event struct {
	Subject                                                        orchestrator.Subject
	InvocationID, Operation, Version, Stage, Reason, Outcome, Code string
	DurationMS                                                     int64
	CacheHit                                                       bool
}
type rateBucket struct {
	count   int
	expires time.Time
}

type Executor struct {
	config    Config
	source    PolicySource
	guard     Guardrail
	filter    DomainFilter
	providers *providers
	fetcher   *fetcher
	key       []byte
	slots     chan struct{}
	cache     *pageCache
	mu        sync.Mutex
	rates     map[string]rateBucket
	clock     func() time.Time
	Observe   func(Event)
	lifecycle sync.Mutex
	active    int
	closed    bool
}

func New(config Config, source PolicySource, guard Guardrail, filter DomainFilter) (*Executor, error) {
	if !config.Enabled || source == nil || guard == nil || config.Concurrency < 1 || config.Concurrency > 32 || !validDomains(config.ProtectedDomains) {
		return nil, fmt.Errorf("enabled Internet tools require bounded configuration and private policy/guardrail adapters")
	}
	agent, e := validUserAgent(config.UserAgent)
	if e != nil {
		return nil, e
	}
	key, e := readReferenceKey(config.ReferenceKeyFile)
	if e != nil {
		return nil, e
	}
	if config.DomainListFile != "" {
		filter, e = LoadDomainList(config.DomainListFile, config.DomainListSHA256)
		if e != nil {
			clear(key)
			return nil, e
		}
	}
	upstream, e := newProviders(config.SearxngEndpoint, config.BraveKeyFile)
	if e != nil {
		clear(key)
		return nil, e
	}
	client, _, policy, e := newConfiguredPublicClient(config.Outbound)
	if e != nil {
		clear(key)
		upstream.close()
		return nil, e
	}
	upstream.brave.CloseIdleConnections()
	upstream.brave = client
	upstream.userAgent = agent
	policy.Apply(upstream.searxng.Transport.(*http.Transport))
	config.ProtectedDomains = append([]string(nil), config.ProtectedDomains...)
	return &Executor{config: config, source: source, guard: guard, filter: filter, providers: upstream, fetcher: &fetcher{client: client, userAgent: agent}, key: key, slots: make(chan struct{}, config.Concurrency), cache: newPageCache(), rates: make(map[string]rateBucket), clock: time.Now}, nil
}

func readReferenceKey(path string) ([]byte, error) {
	file, e := os.Open(path)
	if e != nil {
		return nil, fmt.Errorf("source-reference signing key unavailable")
	}
	defer func() { _ = file.Close() }()
	key, e := io.ReadAll(io.LimitReader(file, 65))
	if e != nil || len(key) < 32 || len(key) > 64 {
		clear(key)
		return nil, fmt.Errorf("source-reference signing key must contain 32 to 64 bytes")
	}
	return key, nil
}

func (x *Executor) Run(ctx context.Context) {
	defer x.clearRates()
	x.cache.run(ctx.Done(), x.expireRates)
}

// Close rejects new work immediately. Existing calls retain their signing key
// until completion; shutdown never clears a key while a call is using it.
func (x *Executor) Close() {
	x.lifecycle.Lock()
	x.closed = true
	if x.active == 0 {
		x.clearState()
	}
	x.lifecycle.Unlock()
	x.providers.close()
	x.fetcher.client.CloseIdleConnections()
}

func (x *Executor) clearState() {
	x.cache.clear()
	clear(x.key)
	x.key = nil
	x.clearRates()
}

func (x *Executor) clearRates() { x.mu.Lock(); clear(x.rates); x.mu.Unlock() }
func (x *Executor) expireRates(now time.Time) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.removeExpiredRates(now)
}
func (x *Executor) removeExpiredRates(now time.Time) {
	for id, bucket := range x.rates {
		if !now.Before(bucket.expires) {
			delete(x.rates, id)
		}
	}
}

func (x *Executor) acquire() bool {
	x.lifecycle.Lock()
	defer x.lifecycle.Unlock()
	if x.closed {
		return false
	}
	x.active++
	return true
}

func (x *Executor) finish() {
	x.lifecycle.Lock()
	defer x.lifecycle.Unlock()
	x.active--
	if x.closed && x.active == 0 {
		x.clearState()
	}
}

func (x *Executor) Execute(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, credential string) (output json.RawMessage, err error) {
	if !x.acquire() {
		return nil, unavailable(stageAdmission, "worker_closed")
	}
	defer x.finish()
	started := x.clock()
	event := Event{Subject: s, InvocationID: orchestrator.InvocationID(ctx), Operation: d.RemoteName, Version: d.Version, Outcome: "success"}
	defer func() { x.observe(event, started, err) }()
	if !s.Valid() || d.Target != "internet" || d.Effect != "read" || credential != "" || d.SecretRef != "" {
		return nil, denied("authorization", "invalid_execution_boundary")
	}
	select {
	case x.slots <- struct{}{}:
		defer func() { <-x.slots }()
	default:
		return nil, &Failure{Code: codeOverloaded, Stage: stageAdmission, Reason: "worker_capacity"}
	}
	if ctx.Err() != nil {
		return nil, unavailable(stageAdmission, "request_canceled")
	}
	chain, e := x.resolveChain(ctx, s)
	if e != nil {
		return nil, e
	}
	switch d.RemoteName {
	case "web_search":
		return x.search(ctx, chain, args)
	case "web_read":
		var hit bool
		output, hit, err = x.read(ctx, chain, args)
		event.CacheHit = hit
		return output, err
	default:
		return nil, denied("authorization", "operation_not_supported")
	}
}

// TargetKind reports that every Internet operation runs as an internet target.
func (x *Executor) TargetKind(string) string { return "internet" }

func (x *Executor) observe(event Event, started time.Time, err error) {
	event.DurationMS = x.clock().Sub(started).Milliseconds()
	if err != nil {
		event.Outcome = "failure"
		var failure *Failure
		if errors.As(err, &failure) {
			event.Stage, event.Reason, event.Code = failure.Stage, failure.Reason, failure.Code
		}
	}
	if x.Observe != nil {
		x.Observe(event)
	}
}

// resolveChain loads the subject's policy ancestry and fails closed when it is
// invalid, does not match the delegation ancestry, or needs a missing blocklist.
func (x *Executor) resolveChain(ctx context.Context, s orchestrator.Subject) ([]ScopedPolicy, error) {
	chain, e := x.source.ResolveInternetPolicy(ctx, s)
	if e != nil || validatePolicyChain(chain, s) != nil || !sameAncestry(ctx, chain) {
		return nil, denied("policy", "policy_unavailable")
	}
	if requiresBlocklist(chain) && (x.filter == nil || !x.filter.Ready()) {
		return nil, denied("policy", "blocklist_unavailable")
	}
	return chain, nil
}

func sameAncestry(ctx context.Context, chain []ScopedPolicy) bool {
	subjects := orchestrator.DelegationSubjects(ctx)
	if len(subjects) == 0 {
		return true
	} // A remote platform derives ancestry from its verified execution proof.
	if len(subjects) != len(chain) {
		return false
	}
	for i := range subjects {
		if subjects[i] != chain[i].Subject {
			return false
		}
	}
	return true
}

func decodeArguments(raw json.RawMessage, out any) bool {
	if len(raw) > 8192 {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(out) != nil {
		return false
	}
	return decoder.Decode(new(any)) == io.EOF
}

func (x *Executor) approve(ctx context.Context, chain []ScopedPolicy, stage, text string, disclosure bool) (Decision, error) {
	if ctx.Err() != nil {
		return Decision{}, unavailable("guardrail", "request_canceled")
	}
	decision, e := x.guard.CheckInternetContent(ctx, chain, stage, text)
	if e != nil || !decision.Allowed || (disclosure && !decision.ExternalDisclosureApproved) {
		return Decision{}, denied("guardrail", "content_not_approved")
	}
	return decision, nil
}

func (x *Executor) reserveRequest(chain []ScopedPolicy) error {
	s := chain[len(chain)-1].Subject
	// Canonical JSON avoids ambiguity between IDs that contain separators.
	encoded, _ := json.Marshal([2]string{s.TenantID, s.ActorID})
	key, now := cacheKey(x.key, encoded, "rate"), x.clock()
	clear(encoded)
	maximum := 60
	for _, scoped := range chain {
		maximum = min(maximum, scoped.Policy.RequestsPerMinute)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.removeExpiredRates(now)
	bucket, exists := x.rates[key]
	if !exists {
		if len(x.rates) >= 1024 {
			return &Failure{Code: codeOverloaded, Stage: stageAdmission, Reason: "rate_table_capacity"}
		}
		bucket.expires = now.Add(time.Minute)
	}
	if bucket.count >= maximum {
		return &Failure{Code: codeOverloaded, Stage: stageAdmission, Reason: "actor_rate_limit"}
	}
	bucket.count++
	x.rates[key] = bucket
	return nil
}

// Failure code and stage of admission rejections.
const (
	codeOverloaded = "overloaded"
	stageAdmission = "admission"
)
