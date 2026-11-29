package toolflags

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// FileSource is read-only. Replicas share an operator-owned mounted directory;
// atomically replaced files become visible at the next bounded refresh. Mount
// the directory, not a subPath/file inode, and enforce readOnly in the runtime.
type FileSource struct {
	root        *os.Root
	environment string
	ttl         time.Duration
	mu          sync.Mutex
	journal     *Journal
	expires     time.Time
	now         func() time.Time
	closed      bool
}

func NewFileSource(directory, environment string, ttl time.Duration) (*FileSource, error) {
	if !orchestrator.ValidText(environment, 128) || ttl < 10*time.Millisecond || ttl > time.Second {
		return nil, fmt.Errorf("invalid flag source environment or refresh")
	}
	root, err := openRoot(directory)
	if err != nil {
		return nil, err
	}
	return &FileSource{root: root, environment: environment, ttl: ttl, now: time.Now}, nil
}
func (f *FileSource) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	f.journal = nil
	_ = f.root.Close()
}
func (f *FileSource) EvaluateTool(ctx context.Context, s orchestrator.Subject, e orchestrator.Entry) (orchestrator.ToolFlagDecision, error) {
	if ctx.Err() != nil || !s.Valid() || !orchestrator.ValidEntry(e) {
		return orchestrator.ToolFlagDecision{}, fmt.Errorf("invalid flag evaluation")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return orchestrator.ToolFlagDecision{}, fmt.Errorf("flag source closed")
	}
	now := f.now()
	if !f.expires.After(now) || f.journal == nil {
		journal, err := readJournal(f.root)
		if err != nil {
			f.journal = nil
			return orchestrator.ToolFlagDecision{}, fmt.Errorf("flag snapshot unavailable")
		}
		f.journal = &journal
		f.expires = now.Add(f.ttl)
	}
	if ctx.Err() != nil || !f.expires.After(f.now()) {
		return orchestrator.ToolFlagDecision{}, fmt.Errorf("flag snapshot expired")
	}
	current := f.journal.History[len(f.journal.History)-1]
	managed, allowed := Available(current.Policy, f.environment, s, e)
	return orchestrator.ToolFlagDecision{Managed: managed, Allowed: allowed, Revision: current.Revision, ExpiresAt: f.expires}, nil
}
