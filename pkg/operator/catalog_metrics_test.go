package operator

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func TestCatalogMetricsTrackServedQuarantinedChangesAndFailures(t *testing.T) {
	snapshot := catalogFixture()
	fail := false
	c := newTestCatalog(t, sourceFunc(func(context.Context) (Snapshot, error) {
		if fail {
			return Snapshot{}, errors.New("api down")
		}
		return snapshot, nil
	}))
	write := func() string {
		var out bytes.Buffer
		c.WriteMetrics(&out)
		return out.String()
	}
	if text := write(); !strings.Contains(text, `tool_orchestrator_catalog_ready 0`) || !strings.Contains(text, `{state="served"} 0`) {
		t.Fatal(text)
	}
	if e := c.ReconcileOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	snapshot.Tools[0].Spec.Version = "2"
	broken := snapshot.Tools[0]
	broken.Metadata.Name, broken.Metadata.UID, broken.Spec.ToolID, broken.Spec.InputSchemaJSON = "broken", "broken-uid", "broken", `{"type":`
	snapshot.Tools = append(snapshot.Tools, broken)
	if e := c.ReconcileOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	text := write()
	for _, want := range []string{`tool_orchestrator_catalog_ready 1`, `{state="served"} 1`, `{state="quarantined"} 1`, `tool_orchestrator_catalog_revision_changes_total 1`} {
		if !strings.Contains(text, want) {
			t.Fatal("missing", want, text)
		}
	}
	fail = true
	_ = c.ReconcileOnce(t.Context())
	if text = write(); !strings.Contains(text, `tool_orchestrator_catalog_unavailable_total 1`) || !strings.Contains(text, `tool_orchestrator_catalog_ready 0`) {
		t.Fatal(text)
	}
}
