package orchestrator

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestSessionBudgetCutsToolsAndInformsTheRuntime(t *testing.T) {
	s := pulseServer(t, pulseRegistry(t), func(o *Options) { o.SessionBudget = &SessionBudgetOptions{MaxCostMicros: 1000} })
	report := func(cost int) int {
		return pulseRequest(s, "POST", "/v1/pulse/report", `{"samples":[{"resource_id":"primary","outcome":"ok","latency_ms":10,"input_tokens":5,"output_tokens":5,"cost_micros":`+strconv.Itoa(cost)+`}]}`).Code
	}
	if report(600) != 200 {
		t.Fatal("report refused")
	}
	var status BudgetStatus
	w := pulseRequest(s, "GET", "/v1/budget", "")
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &status) != nil || status.Exhausted || status.CostMicros != 600 || status.Tokens != 10 || status.ResetsAt == nil {
		t.Fatal(w.Code, w.Body.String())
	}
	if _, e := s.Core.Execute(t.Context(), subject, call); e != nil {
		t.Fatal("tool refused under the budget", e)
	}
	report(500)
	w = pulseRequest(s, "GET", "/v1/budget", "")
	if !strings.Contains(w.Body.String(), `"exhausted":true`) {
		t.Fatal(w.Body.String())
	}
	if _, e := s.Core.Execute(t.Context(), subject, call); Code(e) != codeLimitExceeded {
		t.Fatal("tool ran over the chat budget", e)
	}
	other := subject
	other.SessionID = "another-chat"
	if _, e := s.Core.Execute(t.Context(), other, call); e != nil {
		t.Fatal("another chat was cut", e)
	}
	s.Core.budget.now = func() time.Time { return time.Now().Add(25 * time.Hour) }
	if _, e := s.Core.Execute(t.Context(), subject, call); e != nil {
		t.Fatal("budget window did not reset", e)
	}
}

func TestSessionBudgetConfigurationAndBounds(t *testing.T) {
	if b, e := newSessionBudget(nil); b != nil || e != nil {
		t.Fatal(b, e)
	}
	for _, o := range []SessionBudgetOptions{{}, {MaxTokens: 1, WindowSeconds: 10}, {MaxTokens: 1, WindowSeconds: 8 * 24 * 3600}} {
		if _, e := newSessionBudget(&o); e == nil {
			t.Fatal(o)
		}
	}
	if _, e := New(Options{Registry: &fakeRegistry{}, Executor: executeFunc(nil), SessionBudget: &SessionBudgetOptions{MaxTokens: 1}}); e == nil {
		t.Fatal("budget accepted without pulse")
	}
	if _, e := New(Options{Registry: &fakeRegistry{}, Executor: executeFunc(nil), Pulse: pulseRegistry(t), SessionBudget: &SessionBudgetOptions{}}); e == nil {
		t.Fatal("budget without limits accepted")
	}
	b, _ := newSessionBudget(&SessionBudgetOptions{MaxTokens: 10, WindowSeconds: 120})
	clock := time.Unix(1000, 0)
	b.now = func() time.Time { return clock }
	b.add(subject, 0, 0)
	if len(b.sessions) != 0 {
		t.Fatal("empty usage tracked")
	}
	for i := range maxBudgetSessions {
		clock = clock.Add(time.Millisecond)
		chat := subject
		chat.SessionID = "chat-" + strconv.Itoa(i)
		b.add(chat, 1, 0)
	}
	clock = clock.Add(time.Millisecond)
	b.add(subject, 11, 0)
	if len(b.sessions) != maxBudgetSessions || b.sessions[[3]string{subject.TenantID, subject.ActorID, "chat-0"}] != nil || b.check(subject) == nil {
		t.Fatal("oldest chat not evicted or limit not applied", len(b.sessions))
	}
	if status := b.status(Subject{"t", "a", "g", "unknown"}); status.Exhausted || status.ResetsAt != nil || status.MaxTokens != 10 {
		t.Fatal(status)
	}
	disabled := pulseServer(t, pulseRegistry(t), nil)
	if w := pulseRequest(disabled, "GET", "/v1/budget", ""); w.Code != 404 {
		t.Fatal(w.Code)
	}
}
