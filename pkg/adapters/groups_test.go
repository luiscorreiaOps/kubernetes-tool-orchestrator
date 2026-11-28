package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"strings"
	"testing"
)

type unusedExecutor struct{}

func (unusedExecutor) Execute(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error) {
	return nil, nil
}

func TestTwoThousandToolsUseOptionalGroupsWithoutGrantingBindings(t *testing.T) {
	snapshot := testSnapshot()
	snapshot.Tools = nil
	for i := range 2000 {
		tool := testSnapshot().Tools[0]
		tool.Definition.ID = fmt.Sprintf("tool-%04d", i)
		tool.Groups = []string{fmt.Sprintf("group-%02d", i/100), "all"}
		snapshot.Tools = append(snapshot.Tools, tool)
	}
	snapshot.Agents[0].Bindings = []orchestrator.Binding{{ToolID: "tool-0000", RemoteName: "echo"}, {ToolID: "tool-0100", RemoteName: "echo"}}
	registry, e := NewMemoryRegistry(snapshot)
	if e != nil {
		t.Fatal(e)
	}
	core, e := orchestrator.New(orchestrator.Options{Registry: registry, Executor: unusedExecutor{}})
	if e != nil {
		t.Fatal(e)
	}
	defer core.Close()
	groups, e := core.Groups(t.Context(), testSubject)
	if e != nil || len(groups) != 3 {
		t.Fatal(groups, e)
	}
	for _, group := range groups {
		for _, id := range group.ToolIDs {
			if id != "tool-0000" && id != "tool-0100" {
				t.Fatal("group expanded authorization", id)
			}
		}
	}
	index, e := core.Index(t.Context(), testSubject)
	if e != nil || len(index) != 2 {
		t.Fatal(index, e)
	}
	foreign := testSubject
	foreign.TenantID = "other"
	if _, e := registry.Groups(t.Context(), foreign); e == nil {
		t.Fatal("tenant bypass")
	}
}

func TestGroupMetadataRejectsDuplicatesAndCapacityAbuse(t *testing.T) {
	for _, groups := range [][]string{{""}, {"same", "same"}, {strings.Repeat("x", orchestrator.MaxGroupBytes+1)}, make([]string, orchestrator.MaxGroupsPerTool+1)} {
		snapshot := testSnapshot()
		snapshot.Tools[0].Groups = groups
		if _, e := NewMemoryRegistry(snapshot); e == nil {
			t.Fatal("invalid groups")
		}
	}
	snapshot := testSnapshot()
	snapshot.Tools = nil
	snapshot.Agents = nil
	for i := range orchestrator.MaxGroupsPerTenant + 1 {
		tool := testSnapshot().Tools[0]
		tool.Definition.ID = fmt.Sprint(i)
		tool.Groups = []string{fmt.Sprint(i)}
		snapshot.Tools = append(snapshot.Tools, tool)
	}
	if _, e := NewMemoryRegistry(snapshot); e == nil {
		t.Fatal("group count")
	}
}
