// Package operator provides an optional namespace-scoped catalog controller.
// Model orchestration, identity verification, and isolated execution stay outside
// this controller. It needs no Secret, pod, Job, or cloud permissions.
package operator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"sync/atomic"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const MaxPolicies = 128

type Config struct {
	Namespace      string `json:"namespace"`
	TenantID       string `json:"tenant_id"`
	RefreshSeconds int    `json:"refresh_seconds"`
	// FetchTimeoutSeconds bounds one full read of the catalog from the
	// Kubernetes API (default 20, 5 to 60). A read that does not finish in
	// time makes the catalog unavailable until the next successful read.
	FetchTimeoutSeconds int `json:"fetch_timeout_seconds,omitempty"`
}

const (
	defaultFetchTimeoutSeconds = 20
	minFetchTimeoutSeconds     = 5
	maxFetchTimeoutSeconds     = 60
)

type Metadata struct {
	Name              string     `json:"name"`
	Namespace         string     `json:"namespace"`
	UID               string     `json:"uid"`
	Generation        int64      `json:"generation"`
	DeletionTimestamp *time.Time `json:"deletionTimestamp,omitempty"`
}

type ToolSpec struct {
	ToolID          string `json:"toolId"`
	Name            string `json:"name"`
	Description     string `json:"description"`
	Version         string `json:"version"`
	InputSchemaJSON string `json:"inputSchemaJSON"`
	TargetRef       string `json:"targetRef"`
	RemoteName      string `json:"remoteName"`
	CredentialRef   string `json:"credentialRef,omitempty"`
	Effect          string `json:"effect"`
	PolicyRef       string `json:"policyRef"`
	Paused          bool   `json:"paused,omitempty"`
}

type ToolGrant struct {
	ToolID         string   `json:"toolId"`
	TargetRef      string   `json:"targetRef"`
	RemoteName     string   `json:"remoteName"`
	CredentialRef  string   `json:"credentialRef,omitempty"`
	AllowedEffects []string `json:"allowedEffects"`
}

type PolicySpec struct {
	Enabled bool        `json:"enabled"`
	Grants  []ToolGrant `json:"grants"`
}

type ToolResource struct {
	Metadata Metadata `json:"metadata"`
	Spec     ToolSpec `json:"spec"`
}
type PolicyResource struct {
	Metadata Metadata   `json:"metadata"`
	Spec     PolicySpec `json:"spec"`
}
type Snapshot struct {
	Tools    []ToolResource
	Policies []PolicyResource
	// Rejected counts resources the source already quarantined (an invalid or
	// oversized spec); they are reported with the catalog's own rejections.
	Rejected int
}

type Source interface {
	Fetch(context.Context) (Snapshot, error)
}

type catalogState struct {
	tools     map[string]orchestrator.Definition
	revision  string
	refreshed time.Time
	rejected  int
}

type Event struct {
	Component   string `json:"component"`
	Outcome     string `json:"outcome"`
	Definitions int    `json:"definitions"`
	Rejected    int    `json:"rejected"`
}

type Catalog struct {
	config   Config
	source   Source
	upstream orchestrator.Registry
	state    atomic.Pointer[catalogState]
	now      func() time.Time
	Observe  func(Event)

	revisionChanges atomic.Uint64
	unavailable     atomic.Uint64
}

var namespaceName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

func New(config Config, source Source, upstream orchestrator.Registry) (*Catalog, error) {
	if !namespaceName.MatchString(config.Namespace) || !orchestrator.ValidText(config.TenantID, orchestrator.MaxIdentifierBytes) || config.RefreshSeconds < 2 || config.RefreshSeconds > 30 || (config.FetchTimeoutSeconds != 0 && (config.FetchTimeoutSeconds < minFetchTimeoutSeconds || config.FetchTimeoutSeconds > maxFetchTimeoutSeconds)) || source == nil || upstream == nil {
		return nil, fmt.Errorf("invalid namespace-scoped catalog configuration")
	}
	if config.FetchTimeoutSeconds == 0 {
		config.FetchTimeoutSeconds = defaultFetchTimeoutSeconds
	}
	return &Catalog{config: config, source: source, upstream: upstream, now: time.Now}, nil
}

func (c *Catalog) fetchTimeout() time.Duration {
	return time.Duration(c.config.FetchTimeoutSeconds) * time.Second
}

func (c *Catalog) Ready() bool {
	s := c.state.Load()
	return c.fresh(s)
}

func (c *Catalog) fresh(s *catalogState) bool {
	if s == nil {
		return false
	}
	age := c.now().Sub(s.refreshed)
	return age >= 0 && age <= 2*time.Duration(c.config.RefreshSeconds)*time.Second
}

func (c *Catalog) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(c.config.RefreshSeconds) * time.Second)
	defer ticker.Stop()
	c.run(ctx, ticker.C)
}

func (c *Catalog) run(ctx context.Context, ticks <-chan time.Time) {
	for {
		_ = c.ReconcileOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticks:
		}
	}
}

func (c *Catalog) ReconcileOnce(ctx context.Context) error {
	work, cancel := context.WithTimeout(ctx, c.fetchTimeout())
	defer cancel()
	snapshot, e := c.source.Fetch(work)
	if e == nil {
		e = work.Err()
	}
	if e == nil {
		e = c.publish(snapshot)
	}
	if e != nil {
		c.state.Store(nil)
		c.unavailable.Add(1)
		c.observe("catalog_unavailable", 0)
		return fmt.Errorf("Kubernetes catalog unavailable or invalid")
	}
	return nil
}

func (c *Catalog) observe(outcome string, count int) {
	if c.Observe != nil {
		c.Observe(Event{Component: "catalog-controller", Outcome: outcome, Definitions: count, Rejected: c.Rejected()})
	}
}

func (c *Catalog) publish(snapshot Snapshot) error {
	tools, rejected, e := c.compile(snapshot)
	if e != nil {
		return e
	}
	revision, e := catalogRevision(tools)
	if e != nil {
		return e
	}
	state := &catalogState{tools: tools, revision: revision, refreshed: c.now(), rejected: rejected}
	previous := c.state.Swap(state)
	if previous != nil && previous.revision != state.revision {
		c.revisionChanges.Add(1)
	}
	if previous == nil || previous.revision != state.revision || previous.rejected != state.rejected {
		c.observe("catalog_applied", len(tools))
	}
	return nil
}

// catalogRevision digests the definitions one at a time in ID order, so a
// catalog at its maximum size is never encoded into one buffer. Without HTML
// escaping the encoding stays within the decoded budget the source enforces.
func catalogRevision(tools map[string]orchestrator.Definition) (string, error) {
	digest, size := sha256.New(), 0
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	for _, id := range slices.Sorted(maps.Keys(tools)) {
		encoded.Reset()
		if e := encoder.Encode(tools[id]); e != nil {
			return "", fmt.Errorf("catalog byte envelope exceeded")
		}
		if size += encoded.Len(); size > maxCatalogBytes {
			return "", fmt.Errorf("catalog byte envelope exceeded")
		}
		_, _ = digest.Write(encoded.Bytes())
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func validMetadata(m Metadata, namespace string) bool {
	return m.Namespace == namespace && namespaceName.MatchString(m.Name) && orchestrator.ValidText(m.UID, orchestrator.MaxIdentifierBytes) && m.Generation > 0
}

// Rejected reports quarantined records, not raw schemas or credentials.
func (c *Catalog) Rejected() int {
	if state := c.state.Load(); state != nil {
		return state.rejected
	}
	return 0
}

func (c *Catalog) compile(snapshot Snapshot) (map[string]orchestrator.Definition, int, error) {
	if len(snapshot.Tools) > orchestrator.MaxToolsPerTenant || len(snapshot.Policies) > MaxPolicies {
		return nil, 0, fmt.Errorf("catalog item envelope exceeded")
	}
	policies, rejected := c.policies(snapshot.Policies)
	rejected += snapshot.Rejected
	tools := make(map[string]orchestrator.Definition, len(snapshot.Tools))
	counts := map[string]int{}
	for _, resource := range snapshot.Tools {
		counts[resource.Spec.ToolID]++
	}
	for _, resource := range snapshot.Tools {
		if counts[resource.Spec.ToolID] != 1 {
			rejected++
			continue
		}
		if e := c.addTool(resource, policies, tools); e != nil {
			rejected++
		}
	}
	return tools, rejected, nil
}

func (c *Catalog) policies(resources []PolicyResource) (map[string]PolicySpec, int) {
	policies := make(map[string]PolicySpec, len(resources))
	counts := map[string]int{}
	for _, resource := range resources {
		counts[resource.Metadata.Name]++
	}
	rejected := 0
	for _, resource := range resources {
		m, p := resource.Metadata, resource.Spec
		if counts[m.Name] != 1 || !validMetadata(m, c.config.Namespace) || validatePolicyValues(p) != nil {
			rejected++
			continue
		}
		if m.DeletionTimestamp == nil {
			policies[m.Name] = p
		}
	}
	return policies, rejected
}

func validatePolicyValues(p PolicySpec) error {
	if len(p.Grants) == 0 || len(p.Grants) > orchestrator.MaxToolsPerTenant {
		return fmt.Errorf("policy grant envelope exceeded")
	}
	seen := map[string]bool{}
	for _, grant := range p.Grants {
		if seen[grant.ToolID] || !orchestrator.ValidText(grant.ToolID, orchestrator.MaxIdentifierBytes) || !orchestrator.ValidText(grant.TargetRef, orchestrator.MaxIdentifierBytes) || !orchestrator.ValidText(grant.RemoteName, orchestrator.MaxIdentifierBytes) || len(grant.CredentialRef) > 256 || len(grant.AllowedEffects) == 0 || len(grant.AllowedEffects) > 2 {
			return fmt.Errorf("invalid policy grant")
		}
		seen[grant.ToolID] = true
		for _, effect := range grant.AllowedEffects {
			if effect != "read" && effect != "write" {
				return fmt.Errorf("invalid policy effect")
			}
		}
	}
	return nil
}

func policyAllows(p PolicySpec, d orchestrator.Definition) bool {
	if !p.Enabled {
		return false
	}
	for _, grant := range p.Grants {
		if grant.ToolID == d.ID {
			return grant.TargetRef == d.Target && grant.RemoteName == d.RemoteName && grant.CredentialRef == d.SecretRef && slices.Contains(grant.AllowedEffects, d.Effect)
		}
	}
	return false
}

func (c *Catalog) addTool(r ToolResource, policies map[string]PolicySpec, tools map[string]orchestrator.Definition) error {
	m, spec := r.Metadata, r.Spec
	if !validMetadata(m, c.config.Namespace) || !orchestrator.ValidText(spec.Version, orchestrator.MaxVersionBytes) || !namespaceName.MatchString(spec.PolicyRef) {
		return fmt.Errorf("invalid or duplicate catalog resource")
	}
	d := orchestrator.Definition{Entry: orchestrator.Entry{ID: spec.ToolID, Name: spec.Name, Description: spec.Description, Version: spec.Version}, Schema: json.RawMessage(spec.InputSchemaJSON), Target: spec.TargetRef, RemoteName: spec.RemoteName, SecretRef: spec.CredentialRef, Effect: spec.Effect}
	// UID plus generation prevents an old discovered version from becoming valid
	// again after delete/recreate or a spec version is reused in a later update.
	versionInput, _ := json.Marshal([]any{m.UID, m.Generation, spec.Version})
	version := sha256.Sum256(versionInput)
	d.Version = hex.EncodeToString(version[:])
	if _, e := adapters.NewMemoryRegistry(adapters.Snapshot{Tools: []adapters.RegisteredTool{{TenantID: c.config.TenantID, Definition: d}}}); e != nil {
		return fmt.Errorf("invalid tool definition")
	}
	policy, exists := policies[spec.PolicyRef]
	if m.DeletionTimestamp == nil && !spec.Paused && exists && policyAllows(policy, d) {
		tools[d.ID] = d
	}
	return nil
}

func (c *Catalog) current(s orchestrator.Subject) (*catalogState, error) {
	state := c.state.Load()
	if !s.Valid() || s.TenantID != c.config.TenantID || !c.fresh(state) {
		return nil, fmt.Errorf("scoped Kubernetes catalog unavailable")
	}
	return state, nil
}

func (c *Catalog) Bindings(ctx context.Context, s orchestrator.Subject) (orchestrator.AgentBindings, error) {
	state, e := c.current(s)
	if e != nil {
		return orchestrator.AgentBindings{}, e
	}
	bindings, e := c.upstream.Bindings(ctx, s)
	if e != nil || !orchestrator.ValidText(bindings.Revision, orchestrator.MaxVersionBytes) || len(bindings.Tools) > orchestrator.MaxBindingsPerAgent {
		return orchestrator.AgentBindings{}, fmt.Errorf("agent membership unavailable")
	}
	out := orchestrator.AgentBindings{}
	for _, binding := range bindings.Tools {
		if d, ok := state.tools[binding.ToolID]; ok && d.RemoteName == binding.RemoteName {
			out.Tools = append(out.Tools, binding)
		}
	}
	revision := sha256.Sum256([]byte(bindings.Revision + ":" + state.revision))
	out.Revision = hex.EncodeToString(revision[:])
	return out, nil
}

func (c *Catalog) Metadata(_ context.Context, s orchestrator.Subject, ids []string) ([]orchestrator.Entry, error) {
	state, e := c.current(s)
	if e != nil {
		return nil, e
	}
	if len(ids) > orchestrator.MaxBindingsPerAgent {
		return nil, fmt.Errorf("metadata request exceeds envelope")
	}
	entries := make([]orchestrator.Entry, 0, len(ids))
	for _, id := range ids {
		if d, ok := state.tools[id]; ok {
			entries = append(entries, d.Entry)
		}
	}
	return entries, nil
}

func (c *Catalog) Definition(_ context.Context, s orchestrator.Subject, id string) (orchestrator.Definition, error) {
	state, e := c.current(s)
	if e != nil {
		return orchestrator.Definition{}, e
	}
	d, ok := state.tools[id]
	if !ok {
		return d, fmt.Errorf("tool unavailable")
	}
	d.Schema = append(json.RawMessage(nil), d.Schema...)
	return d, nil
}

// WriteMetrics exposes the catalog state: served and quarantined definitions,
// revision changes (a tool published, changed or removed) and failed
// reconciliations. No label carries a tool, tenant or schema.
func (c *Catalog) WriteMetrics(w io.Writer) {
	served, ready := 0, 0
	if state := c.state.Load(); state != nil {
		served = len(state.tools)
	}
	if c.Ready() {
		ready = 1
	}
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_catalog_tools gauge\ntool_orchestrator_catalog_tools{state=\"served\"} %d\ntool_orchestrator_catalog_tools{state=\"quarantined\"} %d\n"+
		"# TYPE tool_orchestrator_catalog_ready gauge\ntool_orchestrator_catalog_ready %d\n"+
		"# TYPE tool_orchestrator_catalog_revision_changes_total counter\ntool_orchestrator_catalog_revision_changes_total %d\n"+
		"# TYPE tool_orchestrator_catalog_unavailable_total counter\ntool_orchestrator_catalog_unavailable_total %d\n",
		served, c.Rejected(), ready, c.revisionChanges.Load(), c.unavailable.Load())
}
