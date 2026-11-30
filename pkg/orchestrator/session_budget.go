package orchestrator

import (
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
)

// SessionBudgetOptions caps the model usage a chat may report within a window.
// Usage arrives with Pulse reports (input_tokens, output_tokens, cost_micros)
// from the verified caller; once a chat is over a limit, its tool executions
// are refused and GET /v1/budget tells the runtime to stop calling models.
type SessionBudgetOptions struct {
	MaxTokens     uint64 `json:"max_tokens,omitempty"`
	MaxCostMicros uint64 `json:"max_cost_micros,omitempty"`
	WindowSeconds int    `json:"window_seconds,omitempty"`
}

const (
	maxBudgetSessions    = 4096
	defaultBudgetWindow  = 24 * time.Hour
	maxBudgetWindow      = 7 * 24 * time.Hour
	minBudgetWindow      = time.Minute
	budgetExhaustedError = "chat usage budget exhausted"
)

type sessionUsage struct {
	tokens, cost     uint64
	started, touched time.Time
}

type sessionBudget struct {
	maxTokens, maxCost uint64
	window             time.Duration
	now                func() time.Time
	mu                 sync.Mutex
	sessions           map[[3]string]*sessionUsage
}

func newSessionBudget(o *SessionBudgetOptions) (*sessionBudget, error) {
	if o == nil {
		return nil, nil
	}
	window := defaultBudgetWindow
	if o.WindowSeconds != 0 {
		window = time.Duration(o.WindowSeconds) * time.Second
	}
	if (o.MaxTokens == 0 && o.MaxCostMicros == 0) || window < minBudgetWindow || window > maxBudgetWindow {
		return nil, fmt.Errorf("session_budget needs max_tokens or max_cost_micros and window_seconds 60..604800")
	}
	return &sessionBudget{maxTokens: o.MaxTokens, maxCost: o.MaxCostMicros, window: window, now: time.Now, sessions: map[[3]string]*sessionUsage{}}, nil
}

func budgetKey(s Subject) [3]string { return [3]string{s.TenantID, s.ActorID, s.SessionID} }

// current returns the chat's usage in its active window, starting a new window
// when the previous one ended. The caller holds mu.
func (b *sessionBudget) current(s Subject, create bool) *sessionUsage {
	now := b.now()
	usage := b.sessions[budgetKey(s)]
	if usage != nil && now.Sub(usage.started) >= b.window {
		delete(b.sessions, budgetKey(s))
		usage = nil
	}
	if usage == nil && create {
		if len(b.sessions) >= maxBudgetSessions {
			b.evictOldest()
		}
		usage = &sessionUsage{started: now}
		b.sessions[budgetKey(s)] = usage
	}
	if usage != nil {
		usage.touched = now
	}
	return usage
}

// evictOldest drops the least recently active chat; the bound keeps memory
// fixed at the cost of forgetting an idle chat's usage.
func (b *sessionBudget) evictOldest() {
	var oldest [3]string
	var at time.Time
	for key, usage := range b.sessions {
		if at.IsZero() || usage.touched.Before(at) {
			oldest, at = key, usage.touched
		}
	}
	delete(b.sessions, oldest)
}

func (b *sessionBudget) add(s Subject, tokens, cost uint64) {
	if tokens == 0 && cost == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	usage := b.current(s, true)
	usage.tokens += tokens
	usage.cost += cost
}

func (b *sessionBudget) exhaustedLocked(usage *sessionUsage) bool {
	return usage != nil && ((b.maxTokens > 0 && usage.tokens >= b.maxTokens) || (b.maxCost > 0 && usage.cost >= b.maxCost))
}

func (b *sessionBudget) check(s Subject) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.exhaustedLocked(b.current(s, false)) {
		return fail(codeLimitExceeded, budgetExhaustedError)
	}
	return nil
}

// BudgetStatus is the chat's usage against its limits.
type BudgetStatus struct {
	Tokens        uint64     `json:"tokens"`
	CostMicros    uint64     `json:"cost_micros"`
	MaxTokens     uint64     `json:"max_tokens,omitempty"`
	MaxCostMicros uint64     `json:"max_cost_micros,omitempty"`
	Exhausted     bool       `json:"exhausted"`
	ResetsAt      *time.Time `json:"resets_at,omitempty"`
}

func (b *sessionBudget) status(s Subject) BudgetStatus {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := BudgetStatus{MaxTokens: b.maxTokens, MaxCostMicros: b.maxCost}
	if usage := b.current(s, false); usage != nil {
		resets := usage.started.Add(b.window).UTC()
		out.Tokens, out.CostMicros, out.Exhausted, out.ResetsAt = usage.tokens, usage.cost, b.exhaustedLocked(usage), &resets
	}
	return out
}

// reportUsage charges the reported usage to the caller's chat.
func (c *Core) reportUsage(s Subject, samples []pulse.ReportSample) {
	if c.budget == nil {
		return
	}
	var tokens, cost uint64
	for _, sample := range samples {
		tokens += uint64(max(sample.InputTokens, 0) + max(sample.OutputTokens, 0))
		cost += uint64(max(sample.CostMicros, 0))
	}
	c.budget.add(s, tokens, cost)
}

func (s *Server) budgetStatus(w http.ResponseWriter, subject Subject) {
	if s.Core.budget == nil {
		respondError(w, fail("not_found", "session budget not configured"))
		return
	}
	send(w, 200, s.Core.budget.status(subject))
}
