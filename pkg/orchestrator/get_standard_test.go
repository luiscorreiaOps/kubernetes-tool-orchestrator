package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
)

type fakeStandards struct {
	check   func(StandardRequest) (StandardResponse, error)
	enforce func(string, json.RawMessage) (*StandardResponse, error)
}

func (f fakeStandards) Check(_ context.Context, _ Subject, in StandardRequest) (StandardResponse, error) {
	return f.check(in)
}

func (f fakeStandards) Enforce(_ context.Context, _ Subject, tool string, args json.RawMessage) (*StandardResponse, error) {
	return f.enforce(tool, args)
}

func violations(items ...StandardViolation) *[]StandardViolation { return &items }

func passed(StandardRequest) (StandardResponse, error) {
	return StandardResponse{OK: true, Profile: "frontend", Passed: true, Violations: violations()}, nil
}

func standardServer(t *testing.T, standards Standards, change func(*Options)) (*Server, *eventLog, *atomic.Int32) {
	t.Helper()
	log := &eventLog{}
	executed := &atomic.Int32{}
	c := fixture(t, nil, func(o *Options) {
		o.Standards, o.Observer = standards, log
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			executed.Add(1)
			return json.RawMessage(`{"ok":true}`), nil
		})
		if change != nil {
			change(o)
		}
	})
	return &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}, log, executed
}

func TestGetStandardIsOffWithoutConfiguration(t *testing.T) {
	plain := &Server{Core: fixture(t, nil, nil), Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	if w := request(plain, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); strings.Contains(w.Body.String(), GetStandardToolName) {
		t.Fatal("listed while disabled")
	}
	if w := request(plain, "POST", "/v1/get-standard", `{"profile":"x","files":[]}`); w.Code != 403 {
		t.Fatal(w.Code)
	}
	if _, e := plain.Core.GetStandard(t.Context(), subject, StandardRequest{}); Code(e) != codeForbidden {
		t.Fatal(e)
	}
}

func TestGetStandardToolAndRoute(t *testing.T) {
	var seen []StandardRequest
	s, log, _ := standardServer(t, fakeStandards{check: func(in StandardRequest) (StandardResponse, error) {
		seen = append(seen, in)
		return passed(in)
	}}, nil)
	if w := request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); !strings.Contains(w.Body.String(), `"name":"`+GetStandardToolName+`"`) {
		t.Fatal(w.Body.String())
	}
	if w := request(s, "POST", "/v1/get-standard", `{"profile":"frontend","files":[{"path":"a.tsx","content":"secret source"}]}`); w.Code != 200 || !strings.Contains(w.Body.String(), `"passed":true`) {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+GetStandardToolName+`","arguments":{"profile":"frontend","files":[{"path":"b.css","content":"a{}"}]}}}`); !strings.Contains(w.Body.String(), `"isError":false`) || len(seen) != 2 {
		t.Fatal(w.Body.String())
	}
	for _, body := range []string{`{"profile":"x","files":[],"rules":"mine"}`, `{`} {
		if w := request(s, "POST", "/v1/get-standard", body); w.Code != 400 {
			t.Fatal(body, w.Code)
		}
	}
	if w := request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+GetStandardToolName+`","arguments":{"rules":"mine"}}}`); !strings.Contains(w.Body.String(), "invalid get_standard arguments") {
		t.Fatal(w.Body.String())
	}
	if _, e := s.Core.GetStandard(t.Context(), Subject{}, StandardRequest{}); Code(e) != codeUnauthorized {
		t.Fatal(e)
	}
	checkStandardAuditHasNoContent(t, log)
}

func checkStandardAuditHasNoContent(t *testing.T, log *eventLog) {
	t.Helper()
	log.mu.Lock()
	raw, _ := json.Marshal(log.events)
	log.mu.Unlock()
	if strings.Contains(string(raw), "secret source") || !strings.Contains(string(raw), `"outcome":"passed"`) || !strings.Contains(string(raw), `"component":"get_standard"`) {
		t.Fatal(string(raw))
	}
	var schema map[string]any
	if json.Unmarshal(GetStandardTool().Schema, &schema) != nil {
		t.Fatal("invalid schema")
	}
}

func TestGetStandardOutcomes(t *testing.T) {
	var answer StandardResponse
	var failure error
	s, log, _ := standardServer(t, fakeStandards{check: func(StandardRequest) (StandardResponse, error) { return answer, failure }}, nil)
	for _, c := range []struct {
		answer  StandardResponse
		failure error
		want    string
	}{
		{StandardResponse{OK: true, Violations: violations(StandardViolation{Severity: "error"})}, nil, "violations/standard_violation/1"},
		{StandardRefusal("unknown_profile", "x"), nil, "refused/unknown_profile/0"},
		{StandardResponse{}, errors.New("socket"), "unavailable/unavailable/0"},
		{StandardResponse{}, &Error{Code: codeOverloaded, Message: "busy"}, "overloaded/overloaded/0"},
	} {
		answer, failure = c.answer, c.failure
		_, _ = s.Core.GetStandard(t.Context(), subject, StandardRequest{Profile: "frontend"})
		log.mu.Lock()
		last := log.events[len(log.events)-1]
		log.mu.Unlock()
		if got := fmt.Sprintf("%s/%s/%d", last.Outcome, last.ErrorReason, last.ResourceCount); got != c.want {
			t.Fatal(got, c.want)
		}
	}
	quiet := fixture(t, nil, func(o *Options) { o.Standards = fakeStandards{check: passed} })
	if out, e := quiet.GetStandard(t.Context(), subject, StandardRequest{}); e != nil || !out.Passed {
		t.Fatal(out, e)
	}
}

func TestGetStandardPulseSamples(t *testing.T) {
	registry, e := pulse.New(&pulse.Config{Enabled: true, AutoTargets: true}, pulse.Options{Targets: map[string]pulse.TargetInfo{StandardTargetAlias: {Kind: pulse.KindTool}}})
	if e != nil {
		t.Fatal(e)
	}
	s, _, _ := standardServer(t, fakeStandards{check: passed, enforce: func(string, json.RawMessage) (*StandardResponse, error) {
		out, _ := passed(StandardRequest{})
		return &out, nil
	}}, func(o *Options) { o.Pulse = registry })
	_, _ = s.Core.GetStandard(t.Context(), subject, StandardRequest{})
	if _, e = s.Core.Execute(t.Context(), subject, call); e != nil {
		t.Fatal(e)
	}
	view, _ := registry.Local("")
	for _, r := range view.Resources {
		if r.ID == "target:"+StandardTargetAlias && r.Samples == 2 {
			return
		}
	}
	t.Fatal(view.Resources)
}

// An enforced profile refuses a guarded call whose content violates it, with
// the violations the agent must fix, and never lets unchecked content through.
func TestEnforcedStandardGuardsDispatch(t *testing.T) {
	var answer *StandardResponse
	var failure error
	var guarded string
	s, log, executed := standardServer(t, fakeStandards{enforce: func(tool string, args json.RawMessage) (*StandardResponse, error) {
		guarded = tool + string(args)
		return answer, failure
	}}, nil)
	run := func() error { _, e := s.Core.Execute(t.Context(), subject, call); return e }
	// Not guarded: the call runs.
	if e := run(); e != nil || executed.Load() != 1 || guarded != call.ToolID+string(call.Arguments) {
		t.Fatal(e, guarded)
	}
	answer = &StandardResponse{OK: true, Profile: "frontend", Violations: manyViolations()}
	e := run()
	var refused *Error
	if !errors.As(e, &refused) || refused.Code != codeForbidden || refused.Reason != ReasonStandardViolation || !strings.Contains(refused.Message, "a.tsx:3 eslint no-var] use const") || strings.Contains(refused.Message, "format") || !strings.Contains(refused.Message, "full list") || executed.Load() != 1 {
		t.Fatal(e)
	}
	refusal := StandardRefusal("content_not_found", "no content")
	refusal.Profile = "frontend"
	answer = &refusal
	if e = run(); Code(e) != codeForbidden || !strings.Contains(e.Error(), "content_not_found") || executed.Load() != 1 {
		t.Fatal(e)
	}
	answer, failure = nil, errors.New("validator down")
	if e = run(); Code(e) != codeUnavailable || executed.Load() != 1 {
		t.Fatal("an unavailable validator must refuse a guarded call", e)
	}
	ok, _ := passed(StandardRequest{})
	answer, failure = &ok, nil
	if e = run(); e != nil || executed.Load() != 2 {
		t.Fatal(e)
	}
	if enforced := countEnforcements(log); enforced != 4 {
		t.Fatal(enforced)
	}
}

// manyViolations is one error to show, one warning to leave out, and more
// errors than the refusal message lists.
func manyViolations() *[]StandardViolation {
	items := []StandardViolation{{File: "a.tsx", Line: 3, Check: "eslint", Rule: "no-var", Severity: "error", Message: "use const"}, {File: "a.tsx", Severity: "warning", Check: "prettier", Message: "format"}}
	for i := range 12 {
		items = append(items, StandardViolation{File: "b.tsx", Line: i, Check: "eslint", Rule: "r", Severity: "error", Message: "m"})
	}
	return &items
}

func countEnforcements(log *eventLog) int {
	log.mu.Lock()
	defer log.mu.Unlock()
	enforced := 0
	for _, event := range log.events {
		if event.Component == "get_standard" && event.Operation == "enforce" {
			enforced++
		}
	}
	return enforced
}
