package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

type dispatchGuardFunc func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error)

func (f dispatchGuardFunc) AuthorizeDispatch(ctx context.Context, s Subject, d Definition, a json.RawMessage) (time.Time, error) {
	return f(ctx, s, d, a)
}

func TestGuardRunsAfterCredentialBeforeCheckpointAndExecution(t *testing.T) {
	step := 0
	r := &fakeRegistry{definition: func(string) (Definition, error) { d := definition; d.SecretRef = "secret-reference"; return d, nil }}
	c := fixture(t, r, func(o *Options) {
		o.Credentials = credentialsFunc(func(context.Context, Subject, string) (string, error) {
			if step != 0 {
				t.Fatal("credential order", step)
			}
			step++
			return "protected", nil
		})
		o.DispatchGuard = dispatchGuardFunc(func(ctx context.Context, s Subject, d Definition, a json.RawMessage) (time.Time, error) {
			if step != 1 || s != subject || d.SecretRef != "secret-reference" || string(a) != string(call.Arguments) || InvocationID(ctx) == "" {
				t.Fatal("guard lacked exact context", step)
			}
			step++
			return time.Now().Add(time.Second), nil
		})
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			if step != 3 {
				t.Fatal("executor preceded checkpoint", step)
			}
			step++
			return json.RawMessage(`{}`), nil
		})
	})
	defer c.Close()
	if err := c.CheckInvocation(t.Context(), subject, call); err != nil || step != 0 {
		t.Fatal("preflight consumed approval", step, err)
	}
	if _, err := c.ExecuteWithCheckpoint(t.Context(), subject, call, func(context.Context) error {
		if step != 2 {
			t.Fatal("checkpoint preceded guard", step)
		}
		step++
		return nil
	}); err != nil || step != 4 {
		t.Fatal(step, err)
	}
}

func TestGuardFailureCannotReachCheckpointOrTarget(t *testing.T) {
	for name, guardErr := range map[string]error{"deny": errors.New("sensitive downstream text"), "unavailable": fail(codeUnavailable, "private details")} {
		t.Run(name, func(t *testing.T) {
			executions := 0
			c := fixture(t, nil, func(o *Options) {
				o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
					return time.Time{}, guardErr
				})
				o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
					executions++
					return nil, nil
				})
			})
			defer c.Close()
			_, err := c.ExecuteWithCheckpoint(t.Context(), subject, call, func(context.Context) error { t.Fatal("denial reached checkpoint"); return nil })
			want := codeForbidden
			if name == "unavailable" {
				want = codeUnavailable
			}
			if Code(err) != want || executions != 0 || err.Error() == guardErr.Error() {
				t.Fatal(err, executions)
			}
		})
	}
}

func TestGuardExpiryAndCancellationBeforeDispatch(t *testing.T) {
	for _, expires := range []time.Time{{}, time.Now().Add(-time.Second), time.Now().Add(time.Hour)} {
		c := fixture(t, nil, func(o *Options) {
			o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) { return expires, nil })
		})
		if _, err := c.Execute(t.Context(), subject, call); Code(err) != codeForbidden {
			t.Fatal(expires, err)
		}
		c.Close()
	}
	for _, cancelDuringCheckpoint := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		expires := time.Now().Add(25 * time.Millisecond)
		c := fixture(t, nil, func(o *Options) {
			o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) { return expires, nil })
			o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
				t.Fatal("expired or canceled grant dispatched")
				return nil, nil
			})
		})
		_, err := c.ExecuteWithCheckpoint(ctx, subject, call, func(context.Context) error {
			if cancelDuringCheckpoint {
				cancel()
			} else {
				time.Sleep(max(0, time.Until(expires)) + time.Millisecond)
			}
			return nil
		})
		want := codeForbidden
		if cancelDuringCheckpoint {
			want = codeTimeout
		}
		if Code(err) != want {
			t.Fatal(err)
		}
		c.Close()
	}
}

func TestCachedResultCannotBypassCurrentDispatchGuard(t *testing.T) {
	allowed := true
	guards := 0
	c, executions := cachedCore(t, func(o *Options) {
		o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
			guards++
			if !allowed {
				return time.Time{}, errors.New("revoked")
			}
			return time.Now().Add(time.Second), nil
		})
	})
	for range 2 {
		if _, err := c.Execute(t.Context(), subject, call); err != nil {
			t.Fatal(err)
		}
	}
	if guards != 2 || executions.Load() != 1 {
		t.Fatal(guards, executions.Load())
	}
	allowed = false
	if _, err := c.Execute(t.Context(), subject, call); Code(err) != codeForbidden || guards != 3 || executions.Load() != 1 {
		t.Fatal(err, guards, executions.Load())
	}
}

func TestCancellationDuringGuardPreventsCachedDelivery(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cancelInGuard := false
	c, executions := cachedCore(t, func(o *Options) {
		o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
			if cancelInGuard {
				cancel()
			}
			return time.Now().Add(time.Second), nil
		})
	})
	if _, err := c.Execute(ctx, subject, call); err != nil {
		t.Fatal(err)
	}
	cancelInGuard = true
	if output, err := c.Execute(ctx, subject, call); Code(err) != codeTimeout || output != nil || executions.Load() != 1 {
		t.Fatal(err, executions.Load())
	}
}

type invocationCredentialsFunc func(context.Context, []Subject, Definition, json.RawMessage) (string, error)

func (invocationCredentialsFunc) ResolveTool(context.Context, Subject, Definition) (string, error) {
	return "", errors.New("invocation credentials must use the scoped protocol")
}

func (f invocationCredentialsFunc) ResolveInvocation(ctx context.Context, chain []Subject, d Definition, args json.RawMessage) (string, error) {
	return f(ctx, chain, d, args)
}

func TestInvocationCredentialsFollowGuardAndBindArguments(t *testing.T) {
	for _, deny := range []bool{false, true} {
		step := 0
		registry := &fakeRegistry{definition: func(string) (Definition, error) {
			tool := definition
			tool.SecretRef = "ticket"
			return tool, nil
		}}
		core := fixture(t, registry, func(o *Options) {
			o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
				step++
				return time.Now().Add(time.Second), nil
			})
			o.Credentials = invocationCredentialsFunc(func(ctx context.Context, chain []Subject, tool Definition, args json.RawMessage) (string, error) {
				if step != 1 || len(chain) != 1 || chain[0] != subject || tool.SecretRef != "ticket" ||
					string(args) != string(call.Arguments) || InvocationID(ctx) == "" {
					t.Fatal(step, chain, tool, string(args))
				}
				step++
				if deny {
					return "", errors.New("ticket denied")
				}
				return "short-lived-fixture-ticket", nil
			})
			o.Executor = executeFunc(func(_ context.Context, _ Subject, _ Definition, _ json.RawMessage, credential string) (json.RawMessage, error) {
				if step != 2 || credential != "short-lived-fixture-ticket" {
					t.Fatal(step)
				}
				step++
				return json.RawMessage(`{}`), nil
			})
		})
		_, err := core.Execute(t.Context(), subject, call)
		if deny && (Code(err) != codeUnavailable || step != 2) || !deny && (err != nil || step != 3) {
			t.Fatal(deny, err, step)
		}
		core.Close()
	}
}
