package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

type policyFunc func(context.Context, Subject, Definition, json.RawMessage) error

func (f policyFunc) Authorize(c context.Context, s Subject, d Definition, a json.RawMessage) error {
	return f(c, s, d, a)
}
func TestWriteToolsRequirePlatformApproval(t *testing.T) {
	for _, test := range []struct {
		effect  string
		policy  Policy
		allowed bool
	}{
		{effect: ""}, {effect: "write"}, {effect: "write", policy: policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return errors.New("not approved") })},
		{effect: "write", policy: policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return nil }), allowed: true},
	} {
		r := &fakeRegistry{definition: func(string) (Definition, error) { d := definition; d.Effect = test.effect; return d, nil }}
		c := fixture(t, r, func(o *Options) { o.Policy = test.policy })
		_, e := c.Execute(t.Context(), subject, call)
		if (e == nil) != test.allowed {
			t.Fatal(test.effect, e)
		}
	}
}
