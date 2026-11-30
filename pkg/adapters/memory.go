package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

type Agent struct {
	TenantID string                 `json:"tenant_id"`
	ID       string                 `json:"agent_id"`
	Actors   []string               `json:"actors"`
	Revision string                 `json:"revision"`
	Bindings []orchestrator.Binding `json:"bindings"`
}
type RegisteredTool struct {
	TenantID   string                  `json:"tenant_id"`
	Definition orchestrator.Definition `json:"definition"`
	Groups     []string                `json:"groups,omitempty"`
}
type Snapshot struct {
	Agents []Agent          `json:"agents"`
	Tools  []RegisteredTool `json:"tools"`
}

// MemoryRegistry is a local provider, not a DynamoDB emulator.
type MemoryRegistry struct {
	mu     sync.RWMutex
	agents map[[2]string]Agent
	tools  map[[2]string]orchestrator.Definition
	groups map[[2]string][]string
}

func NewMemoryRegistry(snapshot Snapshot) (*MemoryRegistry, error) {
	r := &MemoryRegistry{}
	return r, r.Replace(snapshot)
}

type snapshotBuilder struct {
	agents                    map[[2]string]Agent
	tools                     map[[2]string]orchestrator.Definition
	tenantTools, tenantAgents map[string]int
	tenants                   map[string]bool
	bytes, bindings           int
	groups                    map[[2]string][]string
}

func (r *MemoryRegistry) Replace(snapshot Snapshot) error {
	if len(snapshot.Tools) > orchestrator.MaxTools || len(snapshot.Agents) > orchestrator.MaxAgents {
		return fmt.Errorf("snapshot too large")
	}
	b := snapshotBuilder{agents: map[[2]string]Agent{}, tools: map[[2]string]orchestrator.Definition{}, tenantTools: map[string]int{}, tenantAgents: map[string]int{}, tenants: map[string]bool{}, groups: map[[2]string][]string{}}
	for _, tool := range snapshot.Tools {
		if e := b.addTool(tool); e != nil {
			return e
		}
	}
	for _, agent := range snapshot.Agents {
		if e := b.addAgent(agent); e != nil {
			return e
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := ensureImmutable(r.tools, b.tools, func(d orchestrator.Definition) string { return d.Version }, "tool mutation requires a new version"); e != nil {
		return e
	}
	if e := ensureImmutable(r.agents, b.agents, func(a Agent) string { return a.Revision }, "agent mutation requires a new revision"); e != nil {
		return e
	}
	r.tools = b.tools
	r.groups = b.groups
	r.agents = b.agents
	return nil
}
func (b *snapshotBuilder) addTool(t RegisteredTool) error {
	if e := b.addGroups(t); e != nil {
		return e
	}
	key := [2]string{t.TenantID, t.Definition.ID}
	d := t.Definition
	b.tenants[t.TenantID] = true
	b.tenantTools[t.TenantID]++
	b.bytes += len(d.Schema) + len(d.ID) + len(d.Name) + len(d.Description) + len(d.Version) + len(d.RemoteName) + len(d.SecretRef) + len(d.Target)
	if len(b.tenants) > orchestrator.MaxTenants || b.tenantTools[t.TenantID] > orchestrator.MaxToolsPerTenant || b.bytes > orchestrator.MaxConfigBytes || !orchestrator.ValidEntry(d.Entry) || !orchestrator.ValidText(t.TenantID, orchestrator.MaxIdentifierBytes) || !orchestrator.ValidText(d.Target, orchestrator.MaxIdentifierBytes) || !orchestrator.ValidText(d.RemoteName, orchestrator.MaxIdentifierBytes) || len(d.SecretRef) > 256 || (d.Effect != "read" && d.Effect != "write") {
		return fmt.Errorf("tool catalog envelope exceeded")
	}
	if orchestrator.ReservedToolName(d.ID) || orchestrator.ReservedToolName(d.Name) {
		return fmt.Errorf("tool ids and names starting with tool_orchestrator are reserved for native tools")
	}
	if _, ok := b.tools[key]; ok {
		return fmt.Errorf("duplicate scoped tool")
	}
	if e := orchestrator.ValidateSchema(d.Schema); e != nil {
		return e
	}
	d.Schema = append(json.RawMessage(nil), d.Schema...)
	b.tools[key] = d
	return nil
}
func (b *snapshotBuilder) addAgent(a Agent) error {
	b.tenants[a.TenantID] = true
	b.tenantAgents[a.TenantID]++
	b.bindings += len(a.Bindings)
	if len(b.tenants) > orchestrator.MaxTenants || b.tenantAgents[a.TenantID] > orchestrator.MaxAgentsPerTenant || len(a.Bindings) > orchestrator.MaxBindingsPerAgent || b.bindings > orchestrator.MaxTotalBindings || len(a.Actors) > orchestrator.MaxActorsPerAgent || !orchestrator.ValidText(a.TenantID, orchestrator.MaxIdentifierBytes) || !orchestrator.ValidText(a.ID, orchestrator.MaxIdentifierBytes) || !orchestrator.ValidText(a.Revision, orchestrator.MaxVersionBytes) {
		return fmt.Errorf("agent relationship envelope exceeded")
	}
	for _, actor := range a.Actors {
		if !orchestrator.ValidText(actor, orchestrator.MaxIdentifierBytes) {
			return fmt.Errorf("actor identifier exceeds envelope")
		}
		b.bytes += len(actor)
	}
	for _, binding := range a.Bindings {
		b.bytes += len(binding.ToolID) + len(binding.RemoteName)
	}
	if b.bytes > orchestrator.MaxConfigBytes {
		return fmt.Errorf("registry memory envelope exceeded")
	}
	key := [2]string{a.TenantID, a.ID}
	if key[0] == "" || key[1] == "" || a.Revision == "" || len(a.Actors) == 0 {
		return fmt.Errorf("incomplete product agent")
	}
	if _, ok := b.agents[key]; ok {
		return fmt.Errorf("duplicate product agent")
	}
	seen := map[string]bool{}
	for _, binding := range a.Bindings {
		d, ok := b.tools[[2]string{a.TenantID, binding.ToolID}]
		if !ok || binding.RemoteName != d.RemoteName || seen[binding.ToolID] {
			return fmt.Errorf("invalid individual tool binding")
		}
		seen[binding.ToolID] = true
	}
	a.Actors = append([]string(nil), a.Actors...)
	a.Bindings = append([]orchestrator.Binding(nil), a.Bindings...)
	b.agents[key] = a
	return nil
}
func ensureImmutable[K comparable, V any](before, after map[K]V, version func(V) string, message string) error {
	for key, current := range after {
		if old, ok := before[key]; ok && version(old) == version(current) {
			a, _ := json.Marshal(old)
			b, _ := json.Marshal(current)
			if string(a) != string(b) {
				return fmt.Errorf("%s", message)
			}
		}
	}
	return nil
}
func (r *MemoryRegistry) Bindings(_ context.Context, s orchestrator.Subject) (orchestrator.AgentBindings, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.agents[[2]string{s.TenantID, s.AgentID}]
	if ok {
		for _, actor := range a.Actors {
			if actor == s.ActorID {
				return orchestrator.AgentBindings{Revision: a.Revision, Tools: append([]orchestrator.Binding(nil), a.Bindings...)}, nil
			}
		}
	}
	return orchestrator.AgentBindings{}, fmt.Errorf("agent denied")
}
func (r *MemoryRegistry) Metadata(_ context.Context, s orchestrator.Subject, ids []string) ([]orchestrator.Entry, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := []orchestrator.Entry{}
	for _, id := range ids {
		if d, ok := r.tools[[2]string{s.TenantID, id}]; ok {
			out = append(out, d.Entry)
		}
	}
	return out, nil
}
func (r *MemoryRegistry) Definition(_ context.Context, s orchestrator.Subject, id string) (orchestrator.Definition, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.tools[[2]string{s.TenantID, id}]
	if !ok {
		return d, fmt.Errorf("tool unavailable")
	}
	d.Schema = append(json.RawMessage(nil), d.Schema...)
	return d, nil
}

// EnvironmentCredentials is a local resolver. Keys include tenant and actor.
// A production Secrets Manager provider implements the same narrow interface.
type EnvironmentCredentials struct{ Variables map[string]string }

// ResolveTool additionally binds the fixture credential to an individual tool.
// There is no fallback to the older actor/reference-only lookup.
func (e EnvironmentCredentials) ResolveTool(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition) (string, error) {
	if !orchestrator.ValidText(d.ID, orchestrator.MaxIdentifierBytes) || strings.Contains(d.ID, "/") || !orchestrator.ValidText(d.SecretRef, 256) || strings.Contains(d.SecretRef, "/") {
		return "", fmt.Errorf("invalid local tool credential scope")
	}
	return e.resolveLocal(ctx, s, d.ID+"/"+d.SecretRef)
}

func (e EnvironmentCredentials) resolveLocal(_ context.Context, s orchestrator.Subject, ref string) (string, error) {
	// This local fixture uses slash-delimited configuration keys. Reject ambiguous
	// tenant/actor components; production resolvers should use structured keys.
	if !s.Valid() || strings.Contains(s.TenantID, "/") || strings.Contains(s.ActorID, "/") {
		return "", fmt.Errorf("credential identity cannot be represented by local provider")
	}
	name := e.Variables[s.TenantID+"/"+s.ActorID+"/"+ref]
	if name == "" {
		return "", fmt.Errorf("credential scope missing")
	}
	value, ok := os.LookupEnv(name)
	if !ok || value == "" || len(value) > orchestrator.MaxCredentialBytes {
		return "", fmt.Errorf("credential unavailable")
	}
	return value, nil
}
