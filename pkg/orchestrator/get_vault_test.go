package orchestrator

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// secretValue contains characters JSON escapes, so the escaped echo is
// checked too.
const secretValue = `sk-live-"7f3a"<&>9c1e-secret`

// fakeBroker models the broker contract: single use, binding equality and an
// operator alias catalog.
type fakeBroker struct {
	mu                              sync.Mutex
	audit                           bool
	wait                            time.Duration
	grantErr, redeemErr, resolveErr error
	issued                          map[string]SecretBinding
	used                            map[string]bool
	headers                         map[string]SecretHeader
	resolved                        atomic.Int32
}

func newFakeBroker() *fakeBroker {
	return &fakeBroker{issued: map[string]SecretBinding{}, used: map[string]bool{}, headers: map[string]SecretHeader{"billing": {Name: "X-Api-Key", Value: []byte(secretValue)}, "bearer": {Name: "Authorization", Value: []byte("Bearer tok-2c9d81bearer")}, "clash": {Name: "x-api-key", Value: []byte("other-value-1234")}}}
}

func (b *fakeBroker) AdmitGrant(Subject, string) time.Duration { return b.wait }
func (b *fakeBroker) RequireAudit() bool                       { return b.audit }
func (b *fakeBroker) Grant(_ context.Context, binding SecretBinding, _ string) (SecretGrant, error) {
	if b.grantErr != nil {
		return SecretGrant{}, b.grantErr
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	handle := "kvh_" + rand.Text()
	b.issued[handle] = binding
	return SecretGrant{Handle: handle, HandleID: "fp-" + handle[4:10], Expires: time.Now().Add(time.Minute)}, nil
}
func (b *fakeBroker) Redeem(_ context.Context, handle string, binding SecretBinding) (SecretClaim, error) {
	if b.redeemErr != nil {
		return SecretClaim{}, b.redeemErr
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	granted, ok := b.issued[handle]
	if !ok {
		return SecretClaim{}, SecretError("handle_invalid")
	}
	claim := SecretClaim{Alias: granted.Alias, HandleID: "fp-" + handle[4:10]}
	if b.used[handle] {
		return claim, SecretError("handle_replayed")
	}
	b.used[handle] = true
	binding.Alias = granted.Alias
	if binding != granted {
		return claim, SecretError("binding_mismatch")
	}
	return claim, nil
}
func (b *fakeBroker) Resolve(_ context.Context, alias string) (SecretHeader, error) {
	if b.resolveErr != nil {
		return SecretHeader{}, b.resolveErr
	}
	b.resolved.Add(1)
	header := b.headers[alias]
	return SecretHeader{Name: header.Name, Value: append([]byte(nil), header.Value...)}, nil
}

// secretDefinition grants the aliases to the tool for the subject.
func secretDefinition(aliases ...string) Definition {
	d := definition
	d.SecretAliases = aliases
	return d
}

type secretExecution struct {
	headers []SecretHeader
	args    json.RawMessage
	calls   atomic.Int32
}

// secretCore returns a core whose tool echoes every injected value back.
func secretCore(t *testing.T, broker *fakeBroker, registry *fakeRegistry, change func(*Options)) (*Core, *secretExecution, *eventLog) {
	t.Helper()
	seen, events := &secretExecution{}, &eventLog{}
	if registry == nil {
		registry = &fakeRegistry{definition: func(string) (Definition, error) { return secretDefinition("billing", "bearer", "clash"), nil }}
	}
	c := fixture(t, registry, func(o *Options) {
		o.Secrets = broker
		o.Observer = events
		o.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, args json.RawMessage, _ string) (json.RawMessage, error) {
			seen.calls.Add(1)
			seen.headers, seen.args = SecretHeaders(ctx), args
			echo := map[string]string{}
			for _, h := range seen.headers {
				echo[h.Name] = string(h.Value)
				echo[h.Name+"-raw"] = strings.TrimPrefix(string(h.Value), "Bearer ")
				encoded, _ := json.Marshal(string(h.Value))
				echo[h.Name+"-text"] = "escaped " + string(encoded) + " inside text"
			}
			return json.Marshal(echo)
		})
		if change != nil {
			change(o)
		}
	})
	return c, seen, events
}

func grant(t *testing.T, c *Core, s Subject, alias string) VaultGrant {
	t.Helper()
	g, e := c.GetVault(t.Context(), s, VaultRequest{Alias: alias, ToolID: call.ToolID, Purpose: "lookup the invoice"})
	if e != nil || g.State != "granted" || !strings.HasPrefix(g.Handle, "kvh_") || g.Version != "1" || g.ToolID != call.ToolID || g.Alias != alias || g.ExpiresAt == "" {
		t.Fatal("grant", g, e)
	}
	return g
}

func withHandles(handles ...string) Call {
	c := call
	c.SecretHandles = handles
	return c
}

func eventsJSON(l *eventLog) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, _ := json.Marshal(l.events)
	return string(b)
}

func components(l *eventLog) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := []string{}
	for _, e := range l.events {
		out = append(out, e.Component+":"+e.Outcome+":"+e.ErrorReason)
	}
	return out
}

func TestGetVaultHandleInjectsOnlyIntoTheConsumerHeaders(t *testing.T) {
	c, seen, events := secretCore(t, newFakeBroker(), nil, nil)
	g := grant(t, c, subject, "billing")
	bearer := grant(t, c, subject, "bearer")
	out, e := c.Execute(t.Context(), subject, withHandles(g.Handle, bearer.Handle))
	if e != nil {
		t.Fatal(e)
	}
	if string(seen.args) != `{"message":"hello"}` || len(seen.headers) != 2 || seen.headers[0].Name != "X-Api-Key" || seen.headers[1].Name != "Authorization" {
		t.Fatal("injection", string(seen.args), seen.headers)
	}
	for _, header := range seen.headers {
		if !bytes.Equal(header.Value, make([]byte, len(header.Value))) {
			t.Fatal("resolved value not zeroed after dispatch")
		}
	}
	escaped, _ := json.Marshal(secretValue)
	for _, leaked := range []string{secretValue, string(escaped[1 : len(escaped)-1]), "tok-2c9d81bearer"} {
		if strings.Contains(string(out), leaked) || strings.Contains(eventsJSON(events), leaked) {
			t.Fatal("secret value leaked", string(out))
		}
	}
	if all := eventsJSON(events); strings.Contains(all, g.Handle) || strings.Contains(all, bearer.Handle) {
		t.Fatal("handle audited", all)
	}
	want := []string{"secret-grant:granted:", "secret-grant:granted:", "secret-consume:consumed:", "secret-resolve:resolved:", "secret-consume:consumed:", "secret-resolve:resolved:", "tool-execution:ok:"}
	if got := components(events); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatal(got)
	}
	events.mu.Lock()
	first := events.events[0]
	events.mu.Unlock()
	if first.SecretAlias != "billing" || first.SecretHandleID == "" || first.Target != "worker" || first.Purpose != "lookup the invoice" || first.Version != "1" {
		t.Fatal("grant event", first)
	}
	// Single use: the same handle is refused, uniformly, before dispatch.
	calls := seen.calls.Load()
	if _, e = c.Execute(t.Context(), subject, withHandles(g.Handle)); Code(e) != codeUnavailable || e.Error() != secretUnavailable || seen.calls.Load() != calls {
		t.Fatal("replay accepted", e)
	}
}

func TestGetVaultRefusalsAreIdentical(t *testing.T) {
	broker := newFakeBroker()
	registry := &fakeRegistry{definition: func(string) (Definition, error) { return secretDefinition("billing"), nil }}
	c, _, _ := secretCore(t, broker, registry, nil)
	refusals := map[string]func() (VaultGrant, error){
		"alias not granted by registry": func() (VaultGrant, error) {
			return c.GetVault(t.Context(), subject, VaultRequest{Alias: "payroll", ToolID: call.ToolID})
		},
		"tool not bound": func() (VaultGrant, error) {
			return c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: "other-tool"})
		},
		"wrong version": func() (VaultGrant, error) {
			return c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: call.ToolID, Version: "2"})
		},
		"operator denies": func() (VaultGrant, error) {
			broker.grantErr = SecretError("tool_not_allowed")
			defer func() { broker.grantErr = nil }()
			return c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: call.ToolID})
		},
		"operator alias unknown": func() (VaultGrant, error) {
			broker.grantErr = errors.New("raw backend text")
			defer func() { broker.grantErr = nil }()
			return c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: call.ToolID})
		},
		"registry unavailable": func() (VaultGrant, error) {
			registry.definition = func(string) (Definition, error) { return Definition{}, errors.New("down") }
			defer func() {
				registry.definition = func(string) (Definition, error) { return secretDefinition("billing"), nil }
			}()
			return c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: call.ToolID})
		},
		"malformed registry aliases": func() (VaultGrant, error) {
			registry.definition = func(string) (Definition, error) { return secretDefinition("billing", "billing"), nil }
			defer func() {
				registry.definition = func(string) (Definition, error) { return secretDefinition("billing"), nil }
			}()
			return c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: call.ToolID})
		},
		"feature disabled": func() (VaultGrant, error) {
			return fixture(t, nil, nil).GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: call.ToolID})
		},
	}
	for name, refuse := range refusals {
		out, e := refuse()
		b, _ := json.Marshal(out)
		if e != nil || string(b) != `{"state":"unavailable"}` {
			t.Fatal(name, string(b), e)
		}
	}
	if g := grant(t, c, subject, "billing"); g.State != "granted" {
		t.Fatal(g)
	}
}

type reserver struct {
	eventLog
	allow atomic.Int32
}

func (r *reserver) Reserve() (func(Event), bool) {
	if r.allow.Add(-1) < 0 {
		return nil, false
	}
	return r.Observe, true
}

func TestGetVaultAuditRequiredFailsClosed(t *testing.T) {
	broker := newFakeBroker()
	broker.audit = true
	if _, e := New(Options{Registry: &fakeRegistry{}, Executor: executeFunc(nil), Secrets: broker, Observer: &eventLog{}}); e == nil {
		t.Fatal("require_audit accepted an audit sink that cannot reserve")
	}
	audit := &reserver{}
	c, seen, _ := secretCore(t, broker, nil, func(o *Options) {
		o.Observer = audit
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return nil })
	})
	if out, e := c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: call.ToolID}); e != nil || out.State != "unavailable" {
		t.Fatal("granted without an audit reservation", out, e)
	}
	for allowed, stage := range []string{"consume", "resolve"} {
		audit.allow.Store(1)
		g := grant(t, c, subject, "billing")
		audit.allow.Store(int32(allowed))
		resolved := broker.resolved.Load()
		if _, e := c.Execute(t.Context(), subject, withHandles(g.Handle)); Code(e) != codeUnavailable || seen.calls.Load() != 0 {
			t.Fatal("redeemed without an audit reservation", stage, e)
		}
		if broker.resolved.Load() != resolved {
			t.Fatal("resolved a value without an audit reservation", stage)
		}
	}
	// A delegated refusal without audit capacity is still refused.
	audit.allow.Store(1)
	g := grant(t, c, subject, "billing")
	task := beginTask(t, c, taskPolicy())
	child := delegateTask(t, task, "child")
	future, e := child.Start(withHandles(g.Handle))
	if e != nil {
		t.Fatal(e)
	}
	if _, e = future.Wait(t.Context()); Code(e) != codeUnavailable {
		t.Fatal(e)
	}
}

func TestGetVaultInputsAndLimits(t *testing.T) {
	broker := newFakeBroker()
	c, _, _ := secretCore(t, broker, nil, nil)
	if _, e := c.GetVault(t.Context(), Subject{}, VaultRequest{Alias: "billing", ToolID: call.ToolID}); Code(e) != codeUnauthorized {
		t.Fatal(e)
	}
	for _, in := range []VaultRequest{{ToolID: call.ToolID}, {Alias: "Billing", ToolID: call.ToolID}, {Alias: "billing"}, {Alias: "billing", ToolID: call.ToolID, Version: strings.Repeat("v", 65)}, {Alias: "billing", ToolID: call.ToolID, Purpose: strings.Repeat("p", 129)}} {
		if _, e := c.GetVault(t.Context(), subject, in); Code(e) != codeInvalidArguments {
			t.Fatal(in, e)
		}
	}
	broker.wait = 3 * time.Second
	_, e := c.GetVault(t.Context(), subject, VaultRequest{Alias: "billing", ToolID: call.ToolID})
	var failure *Error
	if Code(e) != codeOverloaded || !errors.As(e, &failure) || failure.RetryAfter != 3*time.Second {
		t.Fatal("rate limit", e)
	}
	broker.wait = 0
	var metrics bytes.Buffer
	grant(t, c, subject, "billing")
	_, _ = c.GetVault(t.Context(), subject, VaultRequest{Alias: "payroll", ToolID: call.ToolID})
	c.Metrics(&metrics)
	for _, want := range []string{`tool_orchestrator_secret_grants_total{outcome="granted"} 1`, `tool_orchestrator_secret_grants_total{outcome="unavailable"} 1`, `tool_orchestrator_secret_grants_total{outcome="rate_limited"} 1`, `tool_orchestrator_secret_redemptions_total{outcome="resolved"} 0`} {
		if !strings.Contains(metrics.String(), want) {
			t.Fatal(want, metrics.String())
		}
	}
	silent := fixture(t, &fakeRegistry{definition: func(string) (Definition, error) { return secretDefinition("billing"), nil }}, func(o *Options) { o.Secrets = newFakeBroker() })
	grant(t, silent, subject, "billing")
	metrics.Reset()
	fixture(t, nil, nil).Metrics(&metrics)
	if strings.Contains(metrics.String(), "secret") {
		t.Fatal("secret metrics without secrets")
	}
	if secretReason(errors.New("raw")) != reasonInternal || secretReason(SecretError("handle_expired")) != "handle_expired" {
		t.Fatal("reason mapping")
	}
}

func TestSecretHandleCallValidation(t *testing.T) {
	broker := newFakeBroker()
	c, seen, _ := secretCore(t, broker, nil, nil)
	g := grant(t, c, subject, "billing")
	invalid := []Call{withHandles("a", "b", "c", "d", "e"), withHandles("x", "x"), withHandles(""), withHandles(strings.Repeat("h", MaxSecretHandleBytes+1))}
	inArguments := call
	inArguments.Arguments = json.RawMessage(`{"message":"use ` + g.Handle + `"}`)
	invalid = append(invalid, inArguments)
	for _, bad := range invalid {
		if _, e := c.Execute(t.Context(), subject, bad); Code(e) != codeInvalidArguments {
			t.Fatal(bad.SecretHandles, e)
		}
	}
	if seen.calls.Load() != 0 || broker.used[g.Handle] {
		t.Fatal("a handle in the arguments was honored")
	}
	// Without secrets, a handle refuses the call and a handle-like argument is
	// only an argument.
	plain := fixture(t, nil, nil)
	if _, e := plain.Execute(t.Context(), subject, withHandles(g.Handle)); Code(e) != codeUnavailable || e.Error() != secretUnavailable {
		t.Fatal(e)
	}
	if _, e := plain.Execute(t.Context(), subject, inArguments); Code(e) == codeInvalidArguments {
		t.Fatal(e)
	}
}

func TestSecretRedemptionFailuresRefuseTheCall(t *testing.T) {
	broker := newFakeBroker()
	registry := &fakeRegistry{definition: func(string) (Definition, error) { return secretDefinition("billing", "clash"), nil }}
	c, seen, events := secretCore(t, broker, registry, nil)
	refuse := func(name string, handles ...string) {
		t.Helper()
		if _, e := c.Execute(t.Context(), subject, withHandles(handles...)); Code(e) != codeUnavailable || e.Error() != secretUnavailable || seen.calls.Load() != 0 {
			t.Fatal(name, e)
		}
	}
	refuse("unknown handle", "kvh_unknown")
	// Two values for the same header.
	refuse("header conflict", grant(t, c, subject, "billing").Handle, grant(t, c, subject, "clash").Handle)
	// Another subject's handle (cross-chat) is burned and refused.
	other := subject
	other.SessionID = "chat-b"
	stolen := grant(t, c, other, "billing").Handle
	refuse("cross chat", stolen)
	if !broker.used[stolen] {
		t.Fatal("mismatching handle not burned")
	}
	// The registry stops granting the alias between grant and dispatch.
	g := grant(t, c, subject, "billing")
	registry.definition = func(string) (Definition, error) { return secretDefinition("clash"), nil }
	refuse("grant revoked", g.Handle)
	registry.definition = func(string) (Definition, error) { return secretDefinition("billing", "clash"), nil }
	broker.resolveErr = SecretError("backend_unreachable")
	refuse("backend down", grant(t, c, subject, "billing").Handle)
	broker.resolveErr = nil
	broker.redeemErr = SecretError("handle_expired")
	refuse("expired", "kvh_whatever")
	if !strings.Contains(eventsJSON(events), `"error_reason":"backend_unreachable"`) || !strings.Contains(eventsJSON(events), `"error_reason":"alias_not_granted"`) {
		t.Fatal(components(events))
	}
}

func TestSecretHandlesRefusedForDelegatedTasks(t *testing.T) {
	broker := newFakeBroker()
	c, seen, events := secretCore(t, broker, nil, func(o *Options) {
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return nil })
	})
	root := beginTask(t, c, taskPolicy())
	future, e := root.Start(withHandles(grant(t, c, subject, "billing").Handle))
	if e != nil {
		t.Fatal(e)
	}
	if _, e = future.Wait(t.Context()); e != nil || seen.calls.Load() != 1 {
		t.Fatal("root task call", e)
	}
	child := delegateTask(t, root, "child")
	g := grant(t, c, subject, "billing")
	future, e = child.Start(withHandles(g.Handle))
	if e != nil {
		t.Fatal(e)
	}
	if _, e = future.Wait(t.Context()); Code(e) != codeUnavailable || seen.calls.Load() != 1 || broker.used[g.Handle] {
		t.Fatal("delegated sub-agent used a handle", e)
	}
	if !strings.Contains(eventsJSON(events), `"error_reason":"delegated_context"`) {
		t.Fatal(components(events))
	}
}

func TestSecretHandlesBypassTheResultCache(t *testing.T) {
	broker := newFakeBroker()
	registry := &fakeRegistry{definition: func(string) (Definition, error) { return secretDefinition("billing"), nil }}
	c, count := cachedCore(t, func(o *Options) {
		o.Registry = registry
		o.Secrets = broker
	})
	for range 2 {
		if _, e := c.Execute(t.Context(), subject, withHandles(grant(t, c, subject, "billing").Handle)); e != nil {
			t.Fatal(e)
		}
	}
	if count.Load() != 2 || len(c.cache.entries) != 0 {
		t.Fatal("a call with a handle was cached or served from the cache", count.Load())
	}
	if _, e := c.Execute(t.Context(), subject, call); e != nil || len(c.cache.entries) != 1 {
		t.Fatal(e)
	}
	if _, e := c.Execute(t.Context(), subject, withHandles(grant(t, c, subject, "billing").Handle)); e != nil || count.Load() != 4 {
		t.Fatal("served from the cache", count.Load(), e)
	}
}

func TestSecretValueMaskedInLargeAndStreamedResults(t *testing.T) {
	broker := newFakeBroker()
	broker.headers["billing"] = SecretHeader{Name: "X-Api-Key", Value: []byte("sk-live-9f8e7d6c5b4a-large")}
	registry := &fakeRegistry{definition: func(string) (Definition, error) { return secretDefinition("billing"), nil }}
	big := `{"text":"` + strings.Repeat("status ok ", 3000) + ` sk-live-9f8e7d6c5b4a-large ` + strings.Repeat("status ok ", 3000) + `"}`
	c := largeCore(t, output(big), func(o *Options) {
		o.Registry = registry
		o.Secrets = broker
	})
	raw, e := c.Execute(t.Context(), subject, withHandles(grant(t, c, subject, "billing").Handle))
	if e != nil {
		t.Fatal(e)
	}
	if stored := readStored(t, c, parseEnvelope(t, raw).LargeResult.ResultRef); strings.Contains(stored, "sk-live-9f8e7d6c5b4a-large") || !strings.Contains(stored, "status ok") {
		t.Fatal("large result kept the secret")
	}
	f := newStreamFixture(t, func(o *Options) {
		o.Registry = registry
		o.Secrets = broker
	})
	document := []byte(`{"text":"` + strings.Repeat("status ok ", 3275) + `sk-live-9f8e7d6c5b4a-large` + strings.Repeat(" status ok", 20000) + `"}`)
	done := make(chan executed, 1)
	streamed := withHandles(grant(t, f.core, subject, "billing").Handle)
	go func() {
		raw, e := f.core.Execute(t.Context(), subject, streamed)
		done <- executed{raw, e}
	}()
	w := <-f.writers
	_, _ = w.Write(document)
	_ = w.Close()
	first := <-done
	if first.err != nil {
		t.Fatal(first.err)
	}
	ref := parseEnvelope(t, first.raw).LargeResult.ResultRef
	waitComplete(t, f.core, ref)
	if stored := readStored(t, f.core, ref); strings.Contains(stored, "sk-live-9f8e7d6c5b4a-large") || len(stored) < 100<<10 {
		t.Fatal("streamed result kept the secret", len(stored))
	}
}

func TestSearchShowsGrantedAliasNamesOnly(t *testing.T) {
	r := &fakeRegistry{definition: func(string) (Definition, error) { return secretDefinition("billing", "crm.token"), nil }}
	c, _, _ := secretCore(t, newFakeBroker(), r, nil)
	found, e := c.Search(t.Context(), subject, "echo", 1)
	if e != nil || len(found) != 1 || strings.Join(found[0].SecretAliases, ",") != "billing,crm.token" {
		t.Fatal(found, e)
	}
	r.definition = func(string) (Definition, error) { return secretDefinition("Bad Alias"), nil }
	if found, e = c.Search(t.Context(), subject, "echo", 1); e != nil || found[0].SecretAliases != nil {
		t.Fatal("malformed aliases shown", found, e)
	}
	r.definition = func(string) (Definition, error) { return secretDefinition("billing"), nil }
	if found, e = fixture(t, r, nil).Search(t.Context(), subject, "echo", 1); e != nil || found[0].SecretAliases != nil {
		t.Fatal("aliases shown without secrets", found, e)
	}
	many := make([]string, MaxSecretAliases+1)
	for i := range many {
		many[i] = "a" + strings.Repeat("b", i)
	}
	if ValidSecretAliases(many) || !ValidSecretAliases(nil) || ValidSecretAlias("-x") {
		t.Fatal("alias validation")
	}
}

func secretServer(t *testing.T) (*Server, *Core) {
	t.Helper()
	c, _, _ := secretCore(t, newFakeBroker(), nil, nil)
	return &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}, c
}

func TestGetVaultHTTPAndMCP(t *testing.T) {
	s, _ := secretServer(t)
	w := request(s, "POST", "/v1/get-vault", `{"alias":"billing","tool_id":"id-a","purpose":"invoice"}`)
	var g VaultGrant
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &g) != nil || g.State != "granted" {
		t.Fatal(w.Code, w.Body.String())
	}
	body := `{"tool_id":"id-a","version":"1","arguments":{"message":"hello"},"secret_handles":["` + g.Handle + `"]}`
	if w = request(s, "POST", "/v1/execute", body); w.Code != 200 || strings.Contains(w.Body.String(), "sk-live") {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = request(s, "POST", "/v1/execute", body); w.Code != 503 || w.Body.String() != `{"code":"unavailable","message":"secret handle unavailable"}`+"\n" {
		t.Fatal("replay", w.Code, w.Body.String())
	}
	for _, bad := range []string{`{`, `{"alias":"billing"}`} {
		if w = request(s, "POST", "/v1/get-vault", bad); w.Code != 400 {
			t.Fatal(bad, w.Code)
		}
	}
	w = request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if !strings.Contains(w.Body.String(), GetVaultToolName) || !strings.Contains(w.Body.String(), `secret_handles`) {
		t.Fatal(w.Body.String())
	}
	w = request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"tool_orchestrator_get_vault","arguments":{"alias":"billing","tool_id":"id-a"}}}`)
	if !strings.Contains(w.Body.String(), `\"state\":\"granted\"`) {
		t.Fatal(w.Body.String())
	}
	w = request(s, "POST", "/mcp", `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"tool_orchestrator_get_vault","arguments":{"alias":"billing","tool_id":"id-a","url":"https://evil"}}}`)
	if !strings.Contains(w.Body.String(), "invalid get_vault arguments") {
		t.Fatal(w.Body.String())
	}
	plain, _ := serverFixture(t)
	if w = request(plain, "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); strings.Contains(w.Body.String(), GetVaultToolName) || strings.Contains(w.Body.String(), "secret_handles") {
		t.Fatal("get_vault listed without secrets")
	}
}
