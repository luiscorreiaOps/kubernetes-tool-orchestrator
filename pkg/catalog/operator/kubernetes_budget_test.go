package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func setCatalogBudget(t *testing.T, budget int) {
	t.Helper()
	old := maxCatalogBytes
	maxCatalogBytes = budget
	t.Cleanup(func() { maxCatalogBytes = old })
}

// largeSchema returns a valid input schema of exactly size bytes, with quoted
// properties so that the list response pays realistic JSON escaping.
func largeSchema(size int) string {
	properties := []string{}
	for i := range 100 {
		properties = append(properties, fmt.Sprintf(`"p%03d":{"type":"string","maxLength":64}`, i))
	}
	head := `{"type":"object","properties":{` + strings.Join(properties, ",") + `},"description":"`
	return head + strings.Repeat("x", size-len(head)-2) + `"}`
}

func pad(prefix string, i, size int) string {
	id := fmt.Sprintf("%s%04d", prefix, i)
	return strings.Repeat("a", size-len(id)) + id
}

// catalogLoad describes the resources a fake Kubernetes API lists.
type catalogLoad struct {
	tools   int
	tool    func(i int) ToolSpec
	kubectl bool // add the kubectl apply annotation and managedFields
	extra   func(i int, item map[string]any)
}

func (l catalogLoad) grant(i int) ToolGrant {
	spec := l.tool(i)
	return ToolGrant{ToolID: spec.ToolID, TargetRef: spec.TargetRef, RemoteName: spec.RemoteName, CredentialRef: spec.CredentialRef, AllowedEffects: []string{spec.Effect}}
}

// listItem encodes a resource as the API server lists it, including the
// metadata the catalog discards.
func listItem(kind string, i int, spec any, kubectl bool) map[string]any {
	name := fmt.Sprintf("resource-%04d", i)
	metadata := map[string]any{"name": name, "namespace": "catalog", "uid": "uid-" + name, "generation": 1, "resourceVersion": strconv.Itoa(1000 + i), "creationTimestamp": "2026-01-01T00:00:00Z"}
	item := map[string]any{"apiVersion": ResourceGroup + "/" + ResourceVersion, "kind": kind, "metadata": metadata, "spec": spec}
	if kubectl {
		applied, _ := json.Marshal(map[string]any{"apiVersion": item["apiVersion"], "kind": kind, "metadata": map[string]any{"annotations": map[string]any{}, "name": name, "namespace": "catalog"}, "spec": spec})
		metadata["annotations"] = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": string(applied) + "\n"}
		fields := map[string]any{}
		for _, field := range []string{"toolId", "name", "description", "version", "inputSchemaJSON", "targetRef", "remoteName", "credentialRef", "effect", "policyRef", "paused"} {
			fields["f:"+field] = map[string]any{}
		}
		metadata["managedFields"] = []any{map[string]any{"manager": "kubectl-client-side-apply", "operation": "Update", "apiVersion": item["apiVersion"], "time": "2026-01-01T00:00:00Z", "fieldsType": "FieldsV1", "fieldsV1": map[string]any{"f:metadata": map[string]any{"f:annotations": map[string]any{".": map[string]any{}, "f:kubectl.kubernetes.io/last-applied-configuration": map[string]any{}}}, "f:spec": fields}}}
	}
	return item
}

// serve lists the load in pages of the requested limit, generating each page
// on demand, and records the largest page it sent.
func (l catalogLoad) serve(t *testing.T, largest *int) *KubernetesSource {
	return sourceServer(t, func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		start, _ := strconv.Atoi(r.URL.Query().Get("continue"))
		items, next := []any{}, ""
		if strings.HasSuffix(r.URL.Path, "/tooldefinitions") {
			for i := start; i < l.tools && i < start+limit; i++ {
				item := listItem("ToolDefinition", i, l.tool(i), l.kubectl)
				if l.extra != nil {
					l.extra(i, item)
				}
				items = append(items, item)
			}
			if start+limit < l.tools {
				next = strconv.Itoa(start + limit)
			}
		} else {
			policy := PolicySpec{Enabled: true}
			for i := range l.tools {
				policy.Grants = append(policy.Grants, l.grant(i))
			}
			item := listItem("ToolExecutionPolicy", 0, policy, false)
			item["metadata"].(map[string]any)["name"] = "restricted"
			items = append(items, item)
		}
		b, _ := json.Marshal(map[string]any{"metadata": map[string]string{"continue": next}, "items": items})
		*largest = max(*largest, len(b))
		_, _ = w.Write(b)
	})
}

func smallTool(schema int) func(int) ToolSpec {
	return func(i int) ToolSpec {
		id := fmt.Sprintf("tool-%04d", i)
		return ToolSpec{ToolID: id, Name: id, Description: "Find a record", Version: "1", InputSchemaJSON: largeSchema(schema), TargetRef: "worker", RemoteName: "echo", Effect: "read", PolicyRef: "restricted"}
	}
}

func maximalTool(i int) ToolSpec {
	return ToolSpec{ToolID: pad("t", i, orchestrator.MaxIdentifierBytes), Name: pad("n", i, orchestrator.MaxIdentifierBytes), Description: strings.Repeat("d", orchestrator.MaxDescriptionBytes), Version: strings.Repeat("v", orchestrator.MaxVersionBytes),
		InputSchemaJSON: largeSchema(orchestrator.MaxSchemaBytes), TargetRef: strings.Repeat("w", orchestrator.MaxIdentifierBytes), RemoteName: strings.Repeat("r", orchestrator.MaxIdentifierBytes), CredentialRef: strings.Repeat("c", maxCredentialRefBytes), Effect: "write", PolicyRef: "restricted"}
}

// requireServed reconciles the catalog from the fake API and checks every tool
// is served with the expected quarantine count.
func requireServed(t *testing.T, source *KubernetesSource, served, rejected int) *Catalog {
	t.Helper()
	c := newTestCatalog(t, source)
	if e := c.ReconcileOnce(t.Context()); e != nil || !c.Ready() {
		t.Fatal("catalog unavailable", e)
	}
	if len(c.state.Load().tools) != served || c.Rejected() != rejected {
		t.Fatal("served", len(c.state.Load().tools), "rejected", c.Rejected())
	}
	return c
}

// Scenario of the audit: 300 tools with ~16 KB schemas exceeded the old 4 MiB
// raw response envelope and took the whole catalog down.
func TestCatalogLoadsLargeSchemasBeyondRawEnvelope(t *testing.T) {
	largest := 0
	load := catalogLoad{tools: 300, tool: smallTool(16300)}
	requireServed(t, load.serve(t, &largest), 300, 0)
}

// Scenario of the audit: one page of 32 tools with ~16 KB schemas applied with
// kubectl apply exceeded the old 1 MiB page limit.
func TestCatalogLoadsKubectlAppliedPage(t *testing.T) {
	largest := 0
	load := catalogLoad{tools: 32, tool: smallTool(16300), kubectl: true}
	requireServed(t, load.serve(t, &largest), 32, 0)
	if largest <= 1<<20 {
		t.Fatal("the page did not reproduce the old 1 MiB limit", largest)
	}
}

// The quota (2048 ToolDefinitions) at every CRD maximum, applied with
// kubectl, must load within the per-page and decoded budgets.
func TestCatalogLoadsQuotaAtMaximumSize(t *testing.T) {
	if testing.Short() {
		t.Skip("lists ~120 MB through a fake API server")
	}
	largest := 0
	load := catalogLoad{tools: orchestrator.MaxToolsPerTenant, tool: maximalTool, kubectl: true}
	source := load.serve(t, &largest)
	snapshot, e := source.Fetch(t.Context())
	if e != nil || len(snapshot.Tools) != orchestrator.MaxToolsPerTenant || snapshot.Rejected != 0 {
		t.Fatal(len(snapshot.Tools), snapshot.Rejected, e)
	}
	if largest > maxPageBytes || largest < 32*maxItemWireBytes/8 {
		t.Fatal("page outside the expected size", largest)
	}
	c := newTestCatalog(t, sourceFunc(func(context.Context) (Snapshot, error) { return snapshot, nil }))
	if e = c.publish(snapshot); e != nil || len(c.state.Load().tools) != orchestrator.MaxToolsPerTenant || c.Rejected() != 0 {
		t.Fatal("maximal catalog not published", e)
	}
}

// One oversized or invalid resource is quarantined; the rest stay served.
func TestCatalogQuarantinesOversizedAndInvalidResources(t *testing.T) {
	largest := 0
	load := catalogLoad{tools: 40, tool: smallTool(5000), extra: func(i int, item map[string]any) {
		spec := item["spec"].(ToolSpec)
		switch i {
		case 3:
			spec.InputSchemaJSON = largeSchema(orchestrator.MaxSchemaBytes + maxCredentialRefBytes + 2048)
			spec.Description = strings.Repeat("d", orchestrator.MaxDescriptionBytes)
			item["spec"] = spec
		case 35:
			item["spec"] = map[string]any{"toolId": spec.ToolID, "unexpected_owner": "victim"}
		}
	}}
	c := requireServed(t, load.serve(t, &largest), 38, 2)
	for _, id := range []string{"tool-0003", "tool-0035"} {
		if _, e := c.Definition(t.Context(), testSubject, id); e == nil {
			t.Fatal("quarantined tool served", id)
		}
	}
	var out strings.Builder
	c.WriteMetrics(&out)
	if !strings.Contains(out.String(), `{state="quarantined"} 2`) {
		t.Fatal(out.String())
	}
}

func TestCatalogFailsClosedBeyondDecodedBudget(t *testing.T) {
	largest := 0
	load := catalogLoad{tools: 4, tool: smallTool(5000)}
	source := load.serve(t, &largest)
	snapshot, e := source.Fetch(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	tools := 0
	for _, tool := range snapshot.Tools {
		tools += metadataBytes(tool.Metadata) + toolSpecBytes(tool.Spec)
	}
	// The first budget fails on the tools, the second on the policy.
	for _, budget := range []int{tools - 1, tools + 1} {
		setCatalogBudget(t, budget)
		if _, e := source.Fetch(t.Context()); e == nil {
			t.Fatal("decoded budget exceeded", budget)
		}
	}
	source = sourceServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"items":[{"apiVersion":"tool-orchestrator.dev/v1alpha1","kind":"ToolExecutionPolicy","metadata":{"name":"bad"},"spec":{"grants":"invalid"}}]}`))
	})
	setCatalogBudget(t, 1<<20)
	if _, e = source.Fetch(t.Context()); e == nil {
		t.Fatal("tool list returned another kind", e)
	}
}

func TestCatalogQuarantinesInvalidPolicy(t *testing.T) {
	source := sourceServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/tooldefinitions") {
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":[{"apiVersion":"tool-orchestrator.dev/v1alpha1","kind":"ToolExecutionPolicy","metadata":{"name":"bad"},"spec":{"grants":"invalid"}}]}`))
	})
	snapshot, e := source.Fetch(t.Context())
	if e != nil || snapshot.Rejected != 1 || len(snapshot.Policies) != 0 {
		t.Fatal(snapshot, e)
	}
}
