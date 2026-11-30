package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

type sourceFunc func(context.Context) (Snapshot, error)

func (f sourceFunc) Fetch(ctx context.Context) (Snapshot, error) { return f(ctx) }

var testSubject = orchestrator.Subject{TenantID: "tenant-a", ActorID: "actor-a", AgentID: "agent-a", SessionID: "chat-a"}

func catalogFixture() Snapshot {
	return Snapshot{Tools: []ToolResource{{Metadata: Metadata{Name: "echo", Namespace: "catalog", UID: "tool-uid", Generation: 1}, Spec: ToolSpec{ToolID: "echo", Name: "echo", Description: "Echo an input", Version: "1", InputSchemaJSON: `{"type":"object"}`, TargetRef: "worker", RemoteName: "echo", Effect: "read", PolicyRef: "restricted"}}}, Policies: []PolicyResource{{Metadata: Metadata{Name: "restricted", Namespace: "catalog", UID: "policy-uid", Generation: 1}, Spec: PolicySpec{Enabled: true, Grants: []ToolGrant{{ToolID: "echo", TargetRef: "worker", RemoteName: "echo", AllowedEffects: []string{"read"}}}}}}}
}

func upstreamFixture(t *testing.T) *adapters.MemoryRegistry {
	t.Helper()
	d := orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo", Name: "echo", Description: "Echo", Version: "1"}, Schema: json.RawMessage(`{"type":"object"}`), Target: "worker", RemoteName: "echo", Effect: "read"}
	registry, e := adapters.NewMemoryRegistry(adapters.Snapshot{Agents: []adapters.Agent{{TenantID: testSubject.TenantID, ID: testSubject.AgentID, Actors: []string{testSubject.ActorID}, Revision: "1", Bindings: []orchestrator.Binding{{ToolID: "echo", RemoteName: "echo"}}}}, Tools: []adapters.RegisteredTool{{TenantID: testSubject.TenantID, Definition: d}}})
	if e != nil {
		t.Fatal(e)
	}
	return registry
}

func newTestCatalog(t *testing.T, source Source) *Catalog {
	t.Helper()
	c, e := New(Config{Namespace: "catalog", TenantID: "tenant-a", RefreshSeconds: 2}, source, upstreamFixture(t))
	if e != nil {
		t.Fatal(e)
	}
	return c
}

type executeFunc func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error)

func (f executeFunc) Execute(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, credential string) (json.RawMessage, error) {
	return f(ctx, s, d, args, credential)
}

func TestCatalogReconcilesLifecycleAndPreservesCallResult(t *testing.T) {
	snapshot := catalogFixture()
	c := newTestCatalog(t, sourceFunc(func(context.Context) (Snapshot, error) { return snapshot, nil }))
	events := []Event{}
	c.Observe = func(e Event) { events = append(events, e) }
	if c.Ready() || c.Rejected() != 0 {
		t.Fatal("unreconciled catalog was ready")
	}
	if e := c.ReconcileOnce(t.Context()); e != nil || !c.Ready() {
		t.Fatal(e)
	}
	core := echoCore(t, c)
	call := requireEchoRoundTrip(t, core)
	before, _ := c.Bindings(t.Context(), testSubject)
	snapshot.Policies[0].Spec.Enabled = false
	requireReconcile(t, c)
	if _, e := core.Execute(t.Context(), testSubject, call); orchestrator.Code(e) != "forbidden" {
		t.Fatal("disabled policy still executed", e)
	}
	after, _ := c.Bindings(t.Context(), testSubject)
	if before.Revision == after.Revision || len(after.Tools) != 0 {
		t.Fatal("policy restriction did not revoke bindings")
	}
	snapshot.Policies[0].Spec.Enabled = true
	snapshot.Tools[0].Metadata.Generation++
	requireReconcile(t, c)
	if _, e := core.Execute(t.Context(), testSubject, call); orchestrator.Code(e) != "version_conflict" {
		t.Fatal("old version reused", e)
	}
	snapshot.Tools = nil
	requireReconcile(t, c)
	index, e := core.Index(t.Context(), testSubject)
	if e != nil || len(index) != 0 || len(events) != 4 {
		t.Fatal(index, e, events)
	}
}

func requireReconcile(t *testing.T, c *Catalog) {
	t.Helper()
	if e := c.ReconcileOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
}

// echoCore returns a core whose executor echoes the arguments after checking
// the subject, target, and absence of a credential.
func echoCore(t *testing.T, c *Catalog) *orchestrator.Core {
	t.Helper()
	core, e := orchestrator.New(orchestrator.Options{Registry: c, Executor: executeFunc(func(_ context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, credential string) (json.RawMessage, error) {
		if s != testSubject || d.Target != "worker" || credential != "" {
			return nil, errors.New("execution contract changed")
		}
		return args, nil
	})})
	if e != nil {
		t.Fatal(e)
	}
	return core
}

// requireEchoRoundTrip finds the echo tool, executes it, and returns the call.
func requireEchoRoundTrip(t *testing.T, core *orchestrator.Core) orchestrator.Call {
	t.Helper()
	found, e := core.Search(t.Context(), testSubject, "echo", 1)
	if e != nil || len(found) != 1 {
		t.Fatal(found, e)
	}
	call := orchestrator.Call{ToolID: "echo", Version: found[0].Version, Arguments: json.RawMessage(`{"correlation":"result-a"}`)}
	out, e := core.Execute(t.Context(), testSubject, call)
	if e != nil || string(out) != string(call.Arguments) {
		t.Fatal(string(out), e)
	}
	return call
}

func TestCatalogFailsClosedAndRecoversWithoutFallback(t *testing.T) {
	failure := false
	c := newTestCatalog(t, sourceFunc(func(context.Context) (Snapshot, error) {
		if failure {
			return Snapshot{}, errors.New("private dependency detail")
		}
		return catalogFixture(), nil
	}))
	if _, e := c.Definition(t.Context(), testSubject, "echo"); e == nil {
		t.Fatal("uninitialized catalog served tool")
	}
	if e := c.ReconcileOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	definition, e := c.Definition(t.Context(), testSubject, "echo")
	if e != nil {
		t.Fatal(e)
	}
	definition.Schema[0] = 'x'
	fresh, _ := c.Definition(t.Context(), testSubject, "echo")
	if fresh.Schema[0] != '{' {
		t.Fatal("mutable schema escaped")
	}
	failure = true
	if e = c.ReconcileOnce(t.Context()); e == nil || strings.Contains(e.Error(), "private") || c.Ready() {
		t.Fatal(e)
	}
	if _, e = c.Bindings(t.Context(), testSubject); e == nil {
		t.Fatal("failed catalog used upstream fallback")
	}
	if _, e = c.Metadata(t.Context(), testSubject, []string{"echo"}); e == nil {
		t.Fatal("failed catalog exposed metadata")
	}
	failure = false
	if e = c.ReconcileOnce(t.Context()); e != nil || !c.Ready() {
		t.Fatal("reconciliation did not recover", e)
	}
	now := c.now()
	c.now = func() time.Time { return now.Add(5 * time.Second) }
	if c.Ready() {
		t.Fatal("stale catalog remained ready")
	}
	c.now = func() time.Time { return now.Add(-time.Hour) }
	if c.Ready() {
		t.Fatal("clock rollback accepted")
	}
}

func TestCatalogTenantAndMembershipBoundary(t *testing.T) {
	c := newTestCatalog(t, sourceFunc(func(context.Context) (Snapshot, error) { return catalogFixture(), nil }))
	if e := c.ReconcileOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	other := testSubject
	other.TenantID = "tenant-b"
	if _, e := c.Definition(t.Context(), other, "echo"); e == nil {
		t.Fatal("cross-tenant catalog access")
	}
	other = testSubject
	other.ActorID = "not-a-member"
	if _, e := c.Bindings(t.Context(), other); e == nil {
		t.Fatal("membership bypass")
	}
	if _, e := c.Definition(t.Context(), testSubject, "missing"); e == nil {
		t.Fatal("unknown tool granted")
	}
	if _, e := c.Metadata(t.Context(), testSubject, make([]string, 129)); e == nil {
		t.Fatal("unbounded metadata request")
	}
	entries, e := c.Metadata(t.Context(), testSubject, []string{"echo", "missing"})
	if e != nil || len(entries) != 1 {
		t.Fatal(entries, e)
	}
}

func TestCatalogPolicyAndDefinitionValidation(t *testing.T) {
	c := newTestCatalog(t, sourceFunc(func(context.Context) (Snapshot, error) { return Snapshot{}, nil }))
	changes := []func(*Snapshot){
		func(s *Snapshot) { s.Tools = make([]ToolResource, orchestrator.MaxToolsPerTenant+1) },
		func(s *Snapshot) { s.Policies = make([]PolicyResource, 129) },
		func(s *Snapshot) { s.Policies[0].Metadata.Namespace = "other-tenant" },
		func(s *Snapshot) { s.Policies[0].Spec.Grants = nil },
		func(s *Snapshot) { s.Policies[0].Spec.Grants[0].TargetRef = "" },
		func(s *Snapshot) { s.Policies[0].Spec.Grants[0].AllowedEffects = []string{"execute-anything"} },
		func(s *Snapshot) { s.Policies = append(s.Policies, s.Policies[0]) },
		func(s *Snapshot) { s.Tools[0].Metadata.UID = "" },
		func(s *Snapshot) { s.Tools[0].Spec.Version = "" },
		func(s *Snapshot) { s.Tools = append(s.Tools, s.Tools[0]) },
		func(s *Snapshot) { s.Tools[0].Spec.InputSchemaJSON = `{"type":"object","$ref":"https://unsafe.test"}` },
		// The native tool namespace is reserved for ids and names.
		func(s *Snapshot) { s.Tools[0].Spec.ToolID = "tool_orchestrator_get_vault" },
		func(s *Snapshot) { s.Tools[0].Spec.Name = "Tool-Orchestrator.Search_Tools" },
	}
	for i, change := range changes {
		snapshot := catalogFixture()
		change(&snapshot)
		e := c.publish(snapshot)
		if i < 2 {
			if e == nil {
				t.Fatal("global item envelope accepted", i)
			}
			continue
		}
		if e != nil || len(c.state.Load().tools) != 0 || c.Rejected() == 0 {
			t.Fatal("invalid record was not quarantined", i, e)
		}
	}
	now := time.Now()
	snapshot := catalogFixture()
	snapshot.Policies[0].Metadata.DeletionTimestamp = &now
	if e := c.publish(snapshot); e != nil || len(c.state.Load().tools) != 0 {
		t.Fatal("deleting policy remained effective", e)
	}
	snapshot = catalogFixture()
	snapshot.Tools[0].Metadata.DeletionTimestamp = &now
	if e := c.publish(snapshot); e != nil || len(c.state.Load().tools) != 0 {
		t.Fatal("deleting tool remained effective", e)
	}
}

func TestCatalogConfigurationAndLoopShutdown(t *testing.T) {
	valid := Config{"catalog", "tenant-a", 2, 0}
	for _, config := range []Config{{}, {"../other", "tenant-a", 2, 0}, {"catalog", "", 2, 0}, {"catalog", "tenant-a", 1, 0}, {"catalog", "tenant-a", 31, 0}} {
		if _, e := New(config, sourceFunc(func(context.Context) (Snapshot, error) { return Snapshot{}, nil }), upstreamFixture(t)); e == nil {
			t.Fatal("unsafe configuration accepted")
		}
	}
	if _, e := New(valid, nil, upstreamFixture(t)); e == nil {
		t.Fatal("missing source")
	}
	c := newTestCatalog(t, sourceFunc(func(context.Context) (Snapshot, error) { return Snapshot{}, nil }))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c.Run(ctx)
	if c.Ready() {
		t.Fatal("canceled reconciliation published a catalog")
	}
	ticks := make(chan time.Time, 1)
	ticks <- time.Now()
	count := 0
	c.source = sourceFunc(func(context.Context) (Snapshot, error) {
		count++
		if count == 2 {
			cancel()
		}
		return Snapshot{}, nil
	})
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	c.run(ctx, ticks)
	if count != 2 {
		t.Fatal("reconciliation tick was not processed", count)
	}
}

func TestCatalogEncodedByteBudget(t *testing.T) {
	setCatalogBudget(t, orchestrator.MaxConfigBytes)
	c := newTestCatalog(t, sourceFunc(func(context.Context) (Snapshot, error) { return Snapshot{}, nil }))
	snapshot := catalogFixture()
	base := snapshot.Tools[0]
	base.Spec.InputSchemaJSON = `{"type":"object","description":"` + strings.Repeat("x", 3500) + `"}`
	base.Spec.Description = strings.Repeat("d", 450)
	snapshot.Tools = nil
	snapshot.Policies[0].Spec.Grants = nil
	for i := range 1024 {
		tool := base
		tool.Spec.ToolID = fmt.Sprintf("tool-%04d", i)
		snapshot.Tools = append(snapshot.Tools, tool)
		snapshot.Policies[0].Spec.Grants = append(snapshot.Policies[0].Spec.Grants, ToolGrant{ToolID: tool.Spec.ToolID, TargetRef: "worker", RemoteName: "echo", AllowedEffects: []string{"read"}})
	}
	if e := c.publish(snapshot); e == nil {
		t.Fatal("large serialized catalog escaped byte budget")
	}
}

func TestCatalogAuthorCannotCombineOtherToolsPrivileges(t *testing.T) {
	c := newTestCatalog(t, sourceFunc(func(context.Context) (Snapshot, error) { return Snapshot{}, nil }))
	mutations := []func(*ToolSpec){
		func(s *ToolSpec) { s.ToolID = "unapproved" },
		func(s *ToolSpec) { s.TargetRef = "privileged-worker" },
		func(s *ToolSpec) { s.RemoteName = "database.delete" },
		func(s *ToolSpec) { s.CredentialRef = "privileged-role" },
	}
	for _, change := range mutations {
		snapshot := catalogFixture()
		snapshot.Policies[0].Spec.Grants = append(snapshot.Policies[0].Spec.Grants, ToolGrant{ToolID: "admin", TargetRef: "privileged-worker", RemoteName: "database.delete", CredentialRef: "privileged-role", AllowedEffects: []string{"write"}})
		change(&snapshot.Tools[0].Spec)
		if e := c.publish(snapshot); e != nil {
			t.Fatal(e)
		}
		if len(c.state.Load().tools) != 0 {
			t.Fatal("registration combined privileges from a different grant")
		}
	}
}

func TestCatalogRevisionIsOrderedAndRejectsUnencodableDefinitions(t *testing.T) {
	a := orchestrator.Definition{Entry: orchestrator.Entry{ID: "a"}, Schema: json.RawMessage(`{"description":"<a & b>"}`)}
	b := orchestrator.Definition{Entry: orchestrator.Entry{ID: "b"}, Schema: json.RawMessage(`{}`)}
	first, e := catalogRevision(map[string]orchestrator.Definition{"a": a, "b": b})
	second, _ := catalogRevision(map[string]orchestrator.Definition{"b": b, "a": a})
	if e != nil || first != second || len(first) != 64 {
		t.Fatal(first, second, e)
	}
	if _, e = catalogRevision(map[string]orchestrator.Definition{"a": {Schema: json.RawMessage(`{`)}}); e == nil {
		t.Fatal("unencodable definition accepted")
	}
}

func TestCatalogFetchTimeout(t *testing.T) {
	for _, seconds := range []int{-1, 4, 61} {
		if _, e := New(Config{Namespace: "catalog", TenantID: "tenant-a", RefreshSeconds: 2, FetchTimeoutSeconds: seconds}, sourceFunc(func(context.Context) (Snapshot, error) { return Snapshot{}, nil }), upstreamFixture(t)); e == nil {
			t.Fatal("fetch timeout accepted:", seconds)
		}
	}
	var deadline time.Duration
	source := sourceFunc(func(ctx context.Context) (Snapshot, error) {
		d, _ := ctx.Deadline()
		deadline = time.Until(d)
		return catalogFixture(), nil
	})
	// Default: 20 s, not the former fixed 5 s.
	c := newTestCatalog(t, source)
	if e := c.ReconcileOnce(t.Context()); e != nil || deadline <= 15*time.Second || deadline > 20*time.Second {
		t.Fatal("default fetch deadline", deadline, e)
	}
	c, e := New(Config{Namespace: "catalog", TenantID: "tenant-a", RefreshSeconds: 10, FetchTimeoutSeconds: 45}, source, upstreamFixture(t))
	if e != nil {
		t.Fatal(e)
	}
	if e := c.ReconcileOnce(t.Context()); e != nil || deadline <= 40*time.Second || deadline > 45*time.Second {
		t.Fatal("configured fetch deadline", deadline, e)
	}
	// Freshness is unchanged: two refresh intervals, whatever the timeout.
	start := time.Now()
	c.now = func() time.Time { return start.Add(21 * time.Second) }
	if c.Ready() {
		t.Fatal("a longer fetch timeout extended how long a snapshot is served")
	}
	// A read that fails still withdraws the catalog at once.
	c.source = sourceFunc(func(context.Context) (Snapshot, error) { return Snapshot{}, context.DeadlineExceeded })
	c.now = time.Now
	if c.ReconcileOnce(t.Context()) == nil || c.Ready() {
		t.Fatal("failed read kept the catalog")
	}
}
