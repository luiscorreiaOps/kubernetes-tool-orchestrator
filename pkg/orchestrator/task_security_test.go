package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type delegatedCredentialFixture struct {
	ordinary  atomic.Int32
	delegated atomic.Int32
}

func (f *delegatedCredentialFixture) ResolveTool(context.Context, Subject, Definition) (string, error) {
	f.ordinary.Add(1)
	return "must-not-use-broader-child-credential", nil
}
func (f *delegatedCredentialFixture) ResolveDelegated(_ context.Context, chain []Subject, _ Definition) (string, error) {
	if len(chain) != 2 || chain[0] != subject || chain[1].AgentID != "child" {
		return "", errors.New("invalid ancestry")
	}
	f.delegated.Add(1)
	return "scoped-opaque-credential", nil
}

func resourceTaskCore(t *testing.T, mode string, provider *delegatedCredentialFixture, executed *atomic.Int32) *Core {
	return taskCore(t, func(o *Options) {
		o.Registry = &fakeRegistry{definition: func(string) (Definition, error) { d := definition; d.SecretRef = "database-reader"; return d, nil }}
		o.Credentials = credentialsFunc(func(context.Context, Subject, string) (string, error) {
			t.Error("delegation fell back to ordinary credential")
			return "", errors.New("denied")
		})
		switch mode {
		case "no-policy":
			o.Policy = nil
		case "parent-denied":
			o.Policy = policyFunc(func(_ context.Context, s Subject, _ Definition, _ json.RawMessage) error {
				if s == subject {
					return errors.New("root cannot access this database")
				}
				return nil
			})
		case "intersected-credentials":
			o.Credentials = provider
		}
		o.Executor = executeFunc(func(_ context.Context, _ Subject, _ Definition, _ json.RawMessage, credential string) (json.RawMessage, error) {
			executed.Add(1)
			if credential != "scoped-opaque-credential" {
				return nil, errors.New("unscoped credential")
			}
			return json.RawMessage(`{"ok":true}`), nil
		})
	})
}

func TestDelegationRequiresResourcePolicyAndCredentialIntersection(t *testing.T) {
	for _, mode := range []string{"no-policy", "parent-denied", "ordinary-credentials", "intersected-credentials"} {
		t.Run(mode, func(t *testing.T) {
			provider := &delegatedCredentialFixture{}
			var executed atomic.Int32
			c := resourceTaskCore(t, mode, provider, &executed)
			child := delegateTask(t, beginTask(t, c, taskPolicy()), "child")
			_, e := taskCall(t, child).Wait(t.Context())
			if mode == "intersected-credentials" {
				if e != nil || executed.Load() != 1 || provider.delegated.Load() != 1 {
					t.Fatal(e, executed.Load())
				}
			} else if e == nil || executed.Load() != 0 {
				t.Fatal("resource authorization bypass", e)
			}
			if provider.ordinary.Load() != 0 {
				t.Fatal("privileged credential fallback")
			}
		})
	}
}

func TestAncestorRevocationAndDelegationDependencyFailure(t *testing.T) {
	var mode atomic.Int32
	r := &fakeRegistry{bindings: func() (AgentBindings, error) {
		if mode.Load() == 2 {
			return AgentBindings{}, errors.New("registry unavailable")
		}
		revision := "1"
		if mode.Load() == 1 {
			revision = "revoked"
		}
		return AgentBindings{revision, []Binding{{call.ToolID, "echo"}}}, nil
	}}
	c := fixture(t, r, func(o *Options) {
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return nil })
	})
	root := beginTask(t, c, taskPolicy())
	child := delegateTask(t, root, "child")
	mode.Store(1)
	if _, e := taskCall(t, child).Wait(t.Context()); Code(e) != "version_conflict" {
		t.Fatal("ancestor change ignored", e)
	}
	ctx := context.WithValue(t.Context(), taskContextKey{}, child)
	if _, e := c.executeAndProtect(ctx, child.subject, definition, call.Arguments, ""); Code(e) != "version_conflict" {
		t.Fatal("dispatch guard ignored ancestry", e)
	}
	mode.Store(2)
	if _, e := root.Delegate("child", []string{call.ToolID}, time.Second); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	if e := child.recheckAncestors(t.Context(), call.ToolID); Code(e) != "forbidden" {
		t.Fatal(e)
	}
}

func TestCanceledQueueAndLateDispatchAreBounded(t *testing.T) {
	c := fixture(t, nil, func(o *Options) { o.Concurrency = 1 })
	c.slots <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := c.admit(ctx, subject); Code(e) != "timeout" || len(c.pending) != 0 || c.actors.size() != 0 {
		t.Fatal("canceled queue leaked reservation", e)
	}
	<-c.slots
	if _, e := c.executeAndProtect(ctx, subject, definition, call.Arguments, ""); Code(e) != "timeout" {
		t.Fatal("canceled call dispatched", e)
	}
	c.options.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
		return nil, errors.New("ordinary failure")
	})
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "execution_failed" {
		t.Fatal(e)
	}
	c.options.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
		return nil, fail("timeout", "isolated command deadline")
	})
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "timeout" {
		t.Fatal(e)
	}
}
