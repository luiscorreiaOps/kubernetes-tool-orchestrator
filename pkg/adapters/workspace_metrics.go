package adapters

import (
	"fmt"
	"io"
	"sync/atomic"
)

// workspaceMetrics counts workspace session lifecycle and transfers. No label
// carries an identity, path, or command.
type workspaceMetrics struct {
	created, reused, reclaimed, discarded atomic.Uint64
	cleanupFailures                       atomic.Uint64
	uploaded, downloaded                  atomic.Uint64
	snapshots, snapshotFailed             atomic.Uint64
	restored, restoreFailed, handoffs     atomic.Uint64
}

// WriteMetrics exposes the controller's workspace series on the metrics endpoint.
func (k *KubernetesCLI) WriteMetrics(w io.Writer) {
	m := &k.metrics
	_, _ = fmt.Fprintf(w, "# TYPE tool_orchestrator_workspace_sessions_total counter\n"+
		"tool_orchestrator_workspace_sessions_total{event=\"created\"} %d\n"+
		"tool_orchestrator_workspace_sessions_total{event=\"reused\"} %d\n"+
		"tool_orchestrator_workspace_sessions_total{event=\"reclaimed\"} %d\n"+
		"tool_orchestrator_workspace_sessions_total{event=\"discarded\"} %d\n"+
		"# TYPE tool_orchestrator_workspace_cleanup_failures_total counter\n"+
		"tool_orchestrator_workspace_cleanup_failures_total %d\n"+
		"# TYPE tool_orchestrator_workspace_transfer_bytes_total counter\n"+
		"tool_orchestrator_workspace_transfer_bytes_total{direction=\"upload\"} %d\n"+
		"tool_orchestrator_workspace_transfer_bytes_total{direction=\"download\"} %d\n"+
		"# TYPE tool_orchestrator_workspace_snapshots_total counter\n"+
		"tool_orchestrator_workspace_snapshots_total{event=\"saved\"} %d\n"+
		"tool_orchestrator_workspace_snapshots_total{event=\"save_failed\"} %d\n"+
		"tool_orchestrator_workspace_snapshots_total{event=\"restored\"} %d\n"+
		"tool_orchestrator_workspace_snapshots_total{event=\"handoff\"} %d\n"+
		"tool_orchestrator_workspace_snapshots_total{event=\"restore_failed\"} %d\n",
		m.created.Load(), m.reused.Load(), m.reclaimed.Load(), m.discarded.Load(), m.cleanupFailures.Load(), m.uploaded.Load(), m.downloaded.Load(),
		m.snapshots.Load(), m.snapshotFailed.Load(), m.restored.Load(), m.handoffs.Load(), m.restoreFailed.Load())
}

// countingWriter counts the bytes a download delivered.
type countingWriter struct {
	io.Writer
	n uint64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	w.n += uint64(n)
	return n, err
}
