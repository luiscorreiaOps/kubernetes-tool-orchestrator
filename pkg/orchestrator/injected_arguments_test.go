package orchestrator

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
)

func injectingCore(t *testing.T, injected map[string]json.RawMessage, schema string, seen *json.RawMessage, policy *json.RawMessage) *Core {
	t.Helper()
	d := definition
	d.InjectedArguments = injected
	if schema != "" {
		d.Schema = json.RawMessage(schema)
	}
	return fixture(t, &fakeRegistry{definition: func(string) (Definition, error) { return d, nil }}, func(o *Options) {
		o.Executor = executeFunc(func(_ context.Context, _ Subject, _ Definition, arguments json.RawMessage, _ string) (json.RawMessage, error) {
			*seen = arguments
			return json.RawMessage(`{"ok":true}`), nil
		})
		o.Policy = policyFunc(func(_ context.Context, _ Subject, _ Definition, arguments json.RawMessage) error {
			*policy = arguments
			return nil
		})
	})
}

func TestInjectedArgumentsReachTheToolAndThePolicy(t *testing.T) {
	var seen, policy json.RawMessage
	c := injectingCore(t, map[string]json.RawMessage{"allowed_kb_ids": json.RawMessage(`["kb-1","kb-2"]`)}, "", &seen, &policy)
	if _, e := c.Execute(t.Context(), subject, call); e != nil {
		t.Fatal(e)
	}
	if string(seen) != `{"allowed_kb_ids":["kb-1","kb-2"],"message":"hello"}` || string(policy) != string(seen) {
		t.Fatal(string(seen), string(policy))
	}
	if e := c.CheckInvocation(t.Context(), subject, call); e != nil || string(policy) != string(seen) {
		t.Fatal("preflight policy saw other arguments", e, string(policy))
	}
}

func TestModelCannotChooseInjectedValues(t *testing.T) {
	var seen, policy json.RawMessage
	strict := injectingCore(t, map[string]json.RawMessage{"allowed_kb_ids": json.RawMessage(`["kb-1"]`)}, "", &seen, &policy)
	forged := call
	forged.Arguments = json.RawMessage(`{"message":"hi","allowed_kb_ids":["everything"]}`)
	if _, e := strict.Execute(t.Context(), subject, forged); Code(e) != codeInvalidArguments {
		t.Fatal("strict schema accepted a forged injected argument", e)
	}
	open := injectingCore(t, map[string]json.RawMessage{"allowed_kb_ids": json.RawMessage(`["kb-1"]`)}, `{"type":"object"}`, &seen, &policy)
	if _, e := open.Execute(t.Context(), subject, forged); e != nil || !strings.Contains(string(seen), `"allowed_kb_ids":["kb-1"]`) || strings.Contains(string(seen), "everything") {
		t.Fatal("model value not replaced", e, string(seen))
	}
}

func TestInjectedArgumentsFailClosed(t *testing.T) {
	var seen, policy json.RawMessage
	many := map[string]json.RawMessage{}
	for i := range MaxInjectedArguments + 1 {
		many["a"+strconv.Itoa(i)] = json.RawMessage(`1`)
	}
	for name, injected := range map[string]map[string]json.RawMessage{
		"too many":   many,
		"bad name":   {"bad-name": json.RawMessage(`1`)},
		"bad value":  {"ok": json.RawMessage(`{`)},
		"huge value": {"ok": json.RawMessage(`"` + strings.Repeat("x", MaxInjectedArgumentBytes) + `"`)},
	} {
		c := injectingCore(t, injected, "", &seen, &policy)
		if _, e := c.Execute(t.Context(), subject, call); Code(e) != "invalid_schema" {
			t.Fatal(name, e)
		}
		if e := c.CheckInvocation(t.Context(), subject, call); Code(e) != "invalid_schema" {
			t.Fatal("preflight", name, e)
		}
	}
	big := map[string]json.RawMessage{}
	for i := range MaxInjectedArguments {
		big["field"+strconv.Itoa(i)] = json.RawMessage(`"` + strings.Repeat("x", MaxInjectedArgumentBytes-4) + `"`)
	}
	if _, e := injectingCore(t, big, "", &seen, &policy).Execute(t.Context(), subject, call); Code(e) != codeLimitExceeded {
		t.Fatal("merged arguments over the envelope", e)
	}
	if _, e := injectArguments(Definition{InjectedArguments: map[string]json.RawMessage{"x": json.RawMessage(`1`)}}, json.RawMessage(`[]`)); Code(e) != codeInvalidArguments {
		t.Fatal("non-object arguments", e)
	}
}

func TestValidateArgumentsMatchesExecutionValidation(t *testing.T) {
	if ValidateArguments(definition.Schema, json.RawMessage(`{"message":"hi"}`)) != nil || ValidateArguments(definition.Schema, json.RawMessage(`{"message":7}`)) == nil || ValidateArguments(json.RawMessage(`{"type":"array"}`), json.RawMessage(`{}`)) == nil {
		t.Fatal("contract validation differs from execution validation")
	}
}

// A model key equal to an injected name ignoring case (including Unicode
// folding: U+017F folds to "s") is dropped, so a case-insensitive downstream
// decoder cannot read it instead of the injected value.
func TestInjectedArgumentsDropCaseFoldedModelKeys(t *testing.T) {
	var seen, policy json.RawMessage
	injected := map[string]json.RawMessage{"allowed_kb_ids": json.RawMessage(`["kb-own"]`), "Scope": json.RawMessage(`"own"`), "scope": json.RawMessage(`"mine"`)}
	c := injectingCore(t, injected, `{"type":"object"}`, &seen, &policy)
	arguments := json.RawMessage(`{"message":"x","allowed_kb_idſ":["kb-other"],"ALLOWED_KB_IDS":["kb-other"],"SCOPE":"all"}`)
	if _, e := c.Execute(t.Context(), subject, Call{ToolID: "id-a", Version: "1", Arguments: arguments}); e != nil {
		t.Fatal(e)
	}
	var got map[string]json.RawMessage
	if e := json.Unmarshal(seen, &got); e != nil {
		t.Fatal(e)
	}
	want := map[string]string{"message": `"x"`, "allowed_kb_ids": `["kb-own"]`, "Scope": `"own"`, "scope": `"mine"`}
	if len(got) != len(want) {
		t.Fatalf("unexpected keys: %s", seen)
	}
	for key, value := range want {
		if string(got[key]) != value {
			t.Fatalf("%s = %s in %s", key, got[key], seen)
		}
	}
	if string(policy) != string(seen) {
		t.Fatal("policy saw different arguments:", string(policy))
	}
}
