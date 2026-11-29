package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type toolFlagsFunc func(context.Context, Subject, Entry) (ToolFlagDecision, error)

func (f toolFlagsFunc) EvaluateTool(ctx context.Context, s Subject, e Entry) (ToolFlagDecision, error) {
	return f(ctx, s, e)
}
func enabledFlag() ToolFlagDecision {
	return ToolFlagDecision{Managed: true, Allowed: true, Revision: "release-1", ExpiresAt: time.Now().Add(time.Second)}
}
func TestRequiredToolFlagsPreserveLegacyAndDenyMissingControl(t *testing.T) {
	for _, required := range [][]string{nil, {call.ToolID}} {
		c := fixture(t, nil, func(o *Options) { o.RequiredFlagTools = required })
		defer c.Close()
		out, err := c.Search(t.Context(), subject, "echo", 1)
		if len(required) == 0 {
			if err != nil || len(out) != 1 {
				t.Fatal(out, err)
			}
		} else {
			if err != nil || len(out) != 0 {
				t.Fatal(out, err)
			}
			if _, err = c.Execute(t.Context(), subject, call); Code(err) != codeForbidden || AuditReason(err) != "feature_flag_denied" {
				t.Fatal(err)
			}
		}
		var metrics bytes.Buffer
		c.Metrics(&metrics)
		if len(required) > 0 && !strings.Contains(metrics.String(), `tool_flag_checks_total{outcome="denied"}`) {
			t.Fatal(metrics.String())
		}
	}
	for _, tools := range [][]string{make([]string, MaxTools+1), {""}, {call.ToolID, call.ToolID}} {
		_, err := New(Options{Registry: &fakeRegistry{}, Executor: executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			return nil, nil
		}), RequiredFlagTools: tools})
		if err == nil {
			t.Fatal("invalid required tools accepted")
		}
	}
}
func TestToolFlagDecisionsAreBoundedAndFailClosed(t *testing.T) {
	cases := []struct {
		name, code string
		change     func(*ToolFlagDecision) error
	}{
		{"allowed", "", func(*ToolFlagDecision) error { return nil }},
		{"denied", codeForbidden, func(d *ToolFlagDecision) error { d.Allowed = false; return nil }},
		{"unmanaged-required", codeForbidden, func(d *ToolFlagDecision) error { d.Managed = false; return nil }},
		{"error", codeUnavailable, func(*ToolFlagDecision) error { return errors.New("private source error") }},
		{"revision", codeUnavailable, func(d *ToolFlagDecision) error { d.Revision = ""; return nil }},
		{"expired", codeUnavailable, func(d *ToolFlagDecision) error { d.ExpiresAt = time.Now().Add(-time.Second); return nil }},
		{"long-lease", codeUnavailable, func(d *ToolFlagDecision) error { d.ExpiresAt = time.Now().Add(time.Minute); return nil }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			c := fixture(t, nil, func(o *Options) {
				o.RequiredFlagTools = []string{call.ToolID}
				o.ToolFlags = toolFlagsFunc(func(context.Context, Subject, Entry) (ToolFlagDecision, error) {
					d := enabledFlag()
					err := test.change(&d)
					return d, err
				})
			})
			defer c.Close()
			_, err := c.Execute(t.Context(), subject, call)
			if Code(err) != test.code && (test.code != "" || err != nil) {
				t.Fatal(test.name, err)
			}
			if err != nil && strings.Contains(err.Error(), "private") {
				t.Fatal(err)
			}
			var metrics bytes.Buffer
			c.Metrics(&metrics)
			if !strings.Contains(metrics.String(), "tool_flag_checks_total") {
				t.Fatal("missing aggregate metrics")
			}
		})
	}
	c := fixture(t, nil, func(o *Options) {
		o.ToolFlags = toolFlagsFunc(func(context.Context, Subject, Entry) (ToolFlagDecision, error) { return enabledFlag(), nil })
	})
	defer c.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.checkToolFlags(ctx, subject, definition.Entry); Code(err) != codeUnavailable {
		t.Fatal(err)
	}
}
func TestToolFlagsRecheckAfterQueueCredentialsAndDispatchGuard(t *testing.T) {
	for _, at := range []string{"credential", "guard", "queue"} {
		t.Run(at, func(t *testing.T) {
			var disabled atomic.Bool
			entered, release := make(chan struct{}), make(chan struct{})
			var executions atomic.Int32
			c := fixture(t, nil, func(o *Options) {
				o.Concurrency = 1
				o.PerActorConcurrency = 1
				o.QueueSize = 4
				o.ToolFlags = toolFlagsFunc(func(context.Context, Subject, Entry) (ToolFlagDecision, error) {
					d := enabledFlag()
					d.Allowed = !disabled.Load()
					return d, nil
				})
				if at == "credential" {
					o.Registry = &fakeRegistry{definition: func(string) (Definition, error) { d := definition; d.SecretRef = "credential-ref"; return d, nil }}
					o.Credentials = credentialsFunc(func(context.Context, Subject, string) (string, error) {
						disabled.Store(true)
						return "ephemeral", nil
					})
				}
				if at == "guard" {
					o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
						disabled.Store(true)
						return time.Now().Add(time.Second), nil
					})
				}
				o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
					executions.Add(1)
					if at == "queue" {
						close(entered)
						<-release
					}
					return json.RawMessage(`{}`), nil
				})
			})
			defer c.Close()
			if at == "queue" {
				first := make(chan error, 1)
				go func() { _, err := c.Execute(t.Context(), subject, call); first <- err }()
				<-entered
				waiting := make(chan error, 1)
				go func() { _, err := c.Execute(t.Context(), subject, call); waiting <- err }()
				deadline := time.After(time.Second)
				for len(c.pending) < 2 {
					select {
					case <-deadline:
						t.Fatal("call did not queue")
					default:
						time.Sleep(time.Millisecond)
					}
				}
				disabled.Store(true)
				close(release)
				if err := <-first; err != nil {
					t.Fatal(err)
				}
				if err := <-waiting; Code(err) != codeForbidden {
					t.Fatal(err)
				}
				if executions.Load() != 1 {
					t.Fatal("queued disabled call dispatched")
				}
			} else {
				if _, err := c.Execute(t.Context(), subject, call); Code(err) != codeForbidden || executions.Load() != 0 {
					t.Fatal(err, executions.Load())
				}
			}
		})
	}
}
func TestToolFlagsDoNotGrantBindingsOrPoliciesAndFilterIndex(t *testing.T) {
	for _, deny := range []string{"binding", "policy"} {
		registry := &fakeRegistry{}
		if deny == "binding" {
			registry.bindings = func() (AgentBindings, error) { return AgentBindings{"1", nil}, nil }
		}
		c := fixture(t, registry, func(o *Options) {
			o.ToolFlags = toolFlagsFunc(func(context.Context, Subject, Entry) (ToolFlagDecision, error) { return enabledFlag(), nil })
			if deny == "policy" {
				o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return errors.New("denied") })
			}
		})
		if _, err := c.Execute(t.Context(), subject, call); Code(err) != codeForbidden {
			t.Fatal(deny, err)
		}
		c.Close()
	}
	var calls atomic.Int32
	c := fixture(t, nil, func(o *Options) {
		o.ToolFlags = toolFlagsFunc(func(context.Context, Subject, Entry) (ToolFlagDecision, error) {
			d := enabledFlag()
			if calls.Add(1) > 1 {
				d.Allowed = false
			}
			return d, nil
		})
	})
	defer c.Close()
	if _, err := c.Search(t.Context(), subject, "echo", 1); Code(err) != codeForbidden {
		t.Fatal("schema selected after flag was disabled", err)
	}
	unavailable := fixture(t, nil, func(o *Options) {
		o.ToolFlags = toolFlagsFunc(func(context.Context, Subject, Entry) (ToolFlagDecision, error) {
			return ToolFlagDecision{}, errors.New("partition")
		})
	})
	defer unavailable.Close()
	if _, err := unavailable.Index(t.Context(), subject); Code(err) != codeUnavailable {
		t.Fatal(err)
	}
}
func TestFlagsIntersectDelegatedOwnersAndRecordRevision(t *testing.T) {
	var event atomic.Pointer[Event]
	c := taskCore(t, func(o *Options) {
		o.Observer = ObserverFunc(func(e Event) { event.Store(&e) })
		o.ToolFlags = toolFlagsFunc(func(_ context.Context, s Subject, _ Entry) (ToolFlagDecision, error) {
			d := enabledFlag()
			d.Allowed = s.AgentID != "child"
			return d, nil
		})
	})
	defer c.Close()
	results, err := c.ExecutePlan(t.Context(), subject, validPlan(), taskPolicy())
	if err != nil || len(results) != 3 || results[1].Error == nil || results[2].Error == nil {
		t.Fatal(results, err)
	}
	if event.Load() == nil || event.Load().FeatureFlagRevision != "release-1" {
		t.Fatal(event.Load())
	}
	for _, kind := range []string{"revision", "expiry"} {
		count := 0
		clock := time.Now()
		other := taskCore(t, func(o *Options) {
			o.ToolFlags = toolFlagsFunc(func(_ context.Context, _ Subject, _ Entry) (ToolFlagDecision, error) {
				count++
				d := enabledFlag()
				if kind == "revision" {
					d.Revision = fmt.Sprint(count)
				} else {
					if count == 2 {
						clock = clock.Add(2 * time.Second)
					}
					d.ExpiresAt = clock.Add(time.Second)
				}
				return d, nil
			})
		})
		other.flagNow = func() time.Time { return clock }
		task := beginTask(t, other, taskPolicy())
		child := delegateTask(t, task, "child")
		future, err := child.Start(call)
		if err == nil {
			_, err = future.Wait(t.Context())
		}
		if Code(err) != codeUnavailable {
			t.Fatal(kind, err)
		}
		other.Close()
	}
}

func TestToolFlagsPreventCachedDeliveryAfterGuardAndEndpointBypass(t *testing.T) {
	var disabled atomic.Bool
	var guards atomic.Int32
	c, count := cachedCore(t, func(o *Options) {
		o.ToolFlags = toolFlagsFunc(func(context.Context, Subject, Entry) (ToolFlagDecision, error) {
			d := enabledFlag()
			d.Allowed = !disabled.Load()
			return d, nil
		})
		o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
			if guards.Add(1) == 2 {
				disabled.Store(true)
			}
			return time.Now().Add(time.Second), nil
		})
	})
	if _, err := c.Execute(t.Context(), subject, call); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Execute(t.Context(), subject, call); Code(err) != codeForbidden || count.Load() != 1 {
		t.Fatal("disabled cached result delivered", err, count.Load())
	}
	results, err := c.ExecuteBatch(t.Context(), subject, batchCalls(2))
	if err != nil || len(results) != 2 || results[0].Error == nil || results[1].Error == nil {
		t.Fatal(results, err)
	}
	if err = c.ExecuteBatchEvents(t.Context(), subject, batchCalls(1), func(context.Context, BatchEvent) error { t.Fatal("disabled batch started"); return nil }); Code(err) != codeForbidden {
		t.Fatal(err)
	}
	if count.Load() != 1 {
		t.Fatal("alternate endpoint dispatched a disabled tool")
	}
}

type closeableFlags struct {
	toolFlagsFunc
	closed atomic.Int32
}

func (f *closeableFlags) Close() { f.closed.Add(1) }
func TestCoreReleasesFlagSourceExactlyOnce(t *testing.T) {
	source := &closeableFlags{toolFlagsFunc: func(context.Context, Subject, Entry) (ToolFlagDecision, error) { return enabledFlag(), nil }}
	c := fixture(t, nil, func(o *Options) { o.ToolFlags = source })
	c.Close()
	c.Close()
	if source.closed.Load() != 1 {
		t.Fatal("flag source not released once", source.closed.Load())
	}
}

func TestFlaggedDiscoveryBoundsTheWholeLookupDeadline(t *testing.T) {
	for _, search := range []bool{false, true} {
		c := fixture(t, nil, func(o *Options) {
			o.Timeout = 10 * time.Millisecond
			o.ToolFlags = toolFlagsFunc(func(ctx context.Context, _ Subject, _ Entry) (ToolFlagDecision, error) {
				if _, ok := ctx.Deadline(); !ok {
					t.Error("missing availability deadline")
				}
				<-ctx.Done()
				return ToolFlagDecision{}, ctx.Err()
			})
		})
		var err error
		if search {
			_, err = c.Search(t.Context(), subject, "echo", 1)
		} else {
			_, err = c.Index(t.Context(), subject)
		}
		c.Close()
		if Code(err) != codeUnavailable {
			t.Fatal(err)
		}
	}
}

func TestCachedFlagDenialDoesNotConsumeDispatchApproval(t *testing.T) {
	var disabled atomic.Bool
	var classifications, approvals atomic.Int32
	c, count := cachedCore(t, func(o *Options) {
		o.ToolFlags = toolFlagsFunc(func(context.Context, Subject, Entry) (ToolFlagDecision, error) {
			d := enabledFlag()
			d.Allowed = !disabled.Load()
			return d, nil
		})
		o.CacheAuthorizer = cacheAuthorizerFunc(func(context.Context, Subject, Definition, json.RawMessage) (CacheGrant, error) {
			if classifications.Add(1) == 2 {
				disabled.Store(true)
			}
			return CacheGrant{"public", "1", time.Second}, nil
		})
		o.DispatchGuard = dispatchGuardFunc(func(context.Context, Subject, Definition, json.RawMessage) (time.Time, error) {
			approvals.Add(1)
			return time.Now().Add(time.Second), nil
		})
	})
	if _, err := c.Execute(t.Context(), subject, call); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Execute(t.Context(), subject, call); Code(err) != codeForbidden || count.Load() != 1 || approvals.Load() != 1 {
		t.Fatal(err, count.Load(), approvals.Load())
	}
}

func TestFlagDecisionJSONRejectsAmbiguousIntegrationReplies(t *testing.T) {
	for _, raw := range []string{`{"allowed":false,"allowed":true}`, `{"unknown":true}`, `{"allowed":"true"}`, `[]`, strings.Repeat(" ", 4097)} {
		var decision ToolFlagDecision
		if json.Unmarshal([]byte(raw), &decision) == nil {
			t.Fatal("invalid decision accepted", raw[:min(len(raw), 120)])
		}
	}
	raw, err := json.Marshal(enabledFlag())
	if err != nil {
		t.Fatal(err)
	}
	var decision ToolFlagDecision
	if err = json.Unmarshal(raw, &decision); err != nil || !decision.Allowed || decision.Revision != "release-1" {
		t.Fatal(decision, err)
	}
}
