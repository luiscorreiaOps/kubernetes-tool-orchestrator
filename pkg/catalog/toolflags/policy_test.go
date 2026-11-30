package toolflags

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

var owner = orchestrator.Subject{TenantID: "tenant", ActorID: "actor", AgentID: "agent", SessionID: "session"}
var entry = orchestrator.Entry{ID: "echo", Name: "echo", Description: "Echo", Version: "1"}

func policy() Policy {
	return Policy{Flags: []Flag{{TenantID: owner.TenantID, ToolID: entry.ID, Enabled: true, Rules: []Rule{{Seed: "release", RolloutBasisPoints: 10000}}}}}
}
func clonePolicy(p Policy) Policy {
	raw, _ := json.Marshal(p)
	var out Policy
	_ = json.Unmarshal(raw, &out)
	return out
}
func TestPolicySelectorsAndDenyPrecedence(t *testing.T) {
	p := policy()
	r := &p.Flags[0].Rules[0]
	r.Environments = []string{"development"}
	r.Versions = []string{"1"}
	r.Agents = []string{"agent"}
	r.Actors = []string{"actor"}
	r.Sessions = []string{"session"}
	if err := Validate(p); err != nil {
		t.Fatal(err)
	}
	if managed, allowed := Available(p, "development", owner, entry); !managed || !allowed {
		t.Fatal(managed, allowed)
	}
	for _, change := range []func(*Policy, *orchestrator.Subject, *orchestrator.Entry, *string){
		func(p *Policy, _ *orchestrator.Subject, _ *orchestrator.Entry, _ *string) { p.EmergencyDisabled = true },
		func(p *Policy, _ *orchestrator.Subject, _ *orchestrator.Entry, _ *string) {
			p.Flags[0].EmergencyDisabled = true
		},
		func(p *Policy, _ *orchestrator.Subject, _ *orchestrator.Entry, _ *string) { p.Flags[0].Enabled = false },
		func(p *Policy, _ *orchestrator.Subject, _ *orchestrator.Entry, _ *string) {
			p.Flags[0].Rules[0].RolloutBasisPoints = 0
		},
		func(_ *Policy, _ *orchestrator.Subject, _ *orchestrator.Entry, env *string) { *env = "production" },
		func(_ *Policy, s *orchestrator.Subject, _ *orchestrator.Entry, _ *string) { s.ActorID = "other" },
		func(_ *Policy, s *orchestrator.Subject, _ *orchestrator.Entry, _ *string) { s.AgentID = "other" },
		func(_ *Policy, s *orchestrator.Subject, _ *orchestrator.Entry, _ *string) { s.SessionID = "other" },
		func(_ *Policy, _ *orchestrator.Subject, e *orchestrator.Entry, _ *string) { e.Version = "2" },
	} {
		next, s, e, env := clonePolicy(p), owner, entry, "development"
		change(&next, &s, &e, &env)
		if managed, allowed := Available(next, env, s, e); !managed || allowed {
			t.Fatal(next, s, e, env)
		}
	}
	other := owner
	other.TenantID = "other"
	if managed, allowed := Available(p, "development", other, entry); managed || !allowed {
		t.Fatal("cross-tenant rule applied")
	}
	e := entry
	e.ID = "other"
	if managed, allowed := Available(p, "development", owner, e); managed || !allowed {
		t.Fatal("cross-tool rule applied")
	}
	p.Flags[0].Rules = append([]Rule{{Seed: "none", RolloutBasisPoints: 0}}, p.Flags[0].Rules...)
	if _, allowed := Available(p, "development", owner, entry); !allowed {
		t.Fatal("alternative allowed rule ignored")
	}
}
func TestRolloutIsStableAcrossChatsAndSeparatedByScope(t *testing.T) {
	bucket := cohort("development", "tenant", "echo", "release", "actor")
	if bucket >= 10000 || bucket != cohort("development", "tenant", "echo", "release", "actor") {
		t.Fatal(bucket)
	}
	values := [][]string{{"production", "tenant", "echo", "release", "actor"}, {"development", "other", "echo", "release", "actor"}, {"development", "tenant", "other", "release", "actor"}, {"development", "tenant", "echo", "other", "actor"}, {"development", "tenant", "echo", "release", "other"}}
	for _, v := range values {
		if cohort(v...) == bucket {
			t.Fatal("fixture unexpectedly shares bucket", v)
		}
	}
	p := policy()
	p.Flags[0].Rules[0].RolloutBasisPoints = int(bucket) + 1
	if _, allowed := Available(p, "development", owner, entry); !allowed {
		t.Fatal("included cohort denied")
	}
	s := owner
	s.SessionID = "new-chat"
	if _, allowed := Available(p, "development", s, entry); !allowed {
		t.Fatal("cohort changed across chat")
	}
	p.Flags[0].Rules[0].RolloutBasisPoints = int(bucket)
	if _, allowed := Available(p, "development", owner, entry); allowed {
		t.Fatal("excluded cohort allowed")
	}
}
func TestPolicyValidationIsBoundedAndStrict(t *testing.T) {
	for _, change := range []func(*Policy){
		func(p *Policy) { p.Flags = make([]Flag, MaxFlags+1) },
		func(p *Policy) { p.Flags[0].TenantID = "" }, func(p *Policy) { p.Flags[0].ToolID = "\x00" },
		func(p *Policy) { p.Flags = append(p.Flags, p.Flags[0]) },
		func(p *Policy) { p.Flags[0].Rules = make([]Rule, MaxRules+1) },
		func(p *Policy) { p.Flags[0].Rules[0].Seed = "" },
		func(p *Policy) { p.Flags[0].Rules[0].RolloutBasisPoints = -1 }, func(p *Policy) { p.Flags[0].Rules[0].RolloutBasisPoints = 10001 },
		func(p *Policy) { p.Flags[0].Rules[0].Actors = make([]string, MaxSelectorValues+1) },
		func(p *Policy) { p.Flags[0].Rules[0].Actors = []string{"a", "a"} }, func(p *Policy) { p.Flags[0].Rules[0].Actors = []string{""} },
	} {
		p := policy()
		change(&p)
		if Validate(p) == nil {
			t.Fatal("invalid flag accepted", p)
		}
	}
	p := policy()
	for i := range 7 {
		p.Flags[0].Rules = append(p.Flags[0].Rules, Rule{Seed: strings.Repeat("s", 64), RolloutBasisPoints: i, Actors: []string{strings.Repeat("a", 128)}})
	}
	for len(p.Flags) < MaxFlags {
		f := p.Flags[0]
		f.ToolID = strings.Repeat("x", 120) + string(rune('a'+len(p.Flags)))
		p.Flags = append(p.Flags, f)
	}
	if Validate(p) == nil {
		t.Fatal("policy bytes not bounded")
	}
}
