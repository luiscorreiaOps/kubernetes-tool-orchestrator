package adapters

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

type guardPolicyFunc func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage) error

func (f guardPolicyFunc) Authorize(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, a json.RawMessage) error {
	return f(ctx, s, d, a)
}

type guardExecutorFunc func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error)

func (f guardExecutorFunc) Execute(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, a json.RawMessage, k string) (json.RawMessage, error) {
	return f(ctx, s, d, a, k)
}

func dispatchContext(t *testing.T) context.Context {
	t.Helper()
	registry, err := NewMemoryRegistry(testSnapshot())
	if err != nil {
		t.Fatal(err)
	}
	var captured context.Context
	c, err := orchestrator.New(orchestrator.Options{Registry: registry, Executor: guardExecutorFunc(func(ctx context.Context, _ orchestrator.Subject, _ orchestrator.Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
		captured = ctx
		return json.RawMessage(`{}`), nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err = c.Execute(credentialContext(t), testSubject, orchestrator.Call{ToolID: "echo-id", Version: "1", Arguments: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	return context.WithoutCancel(captured)
}

func TestDispatchReceiptRequiresExactFreshApprovalAndAudit(t *testing.T) {
	t.Setenv("DISPATCH_SERVICE_TOKEN", "private-dispatch-service-token")
	ctx := dispatchContext(t)
	mode := "valid"
	var hashes []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/dispatch-authorize" || r.Header.Get("Authorization") != "Bearer private-dispatch-service-token" || r.Header.Get("X-Runtime-Authorization") != "Bearer verified-runtime-credential-fixture" {
			t.Error("independent authentication missing")
		}
		var in dispatchRequest
		if json.NewDecoder(r.Body).Decode(&in) != nil || in.Subject != testSubject || in.Definition.Target != "http" || !in.RequireWriteApproval || !in.RequireDurableAudit {
			t.Error("incomplete scope")
		}
		canonical, _ := json.Marshal(in.DispatchScope)
		digest := sha256.Sum256(canonical)
		if in.ScopeSHA256 != hex.EncodeToString(digest[:]) {
			t.Error("scope digest mismatch")
		}
		hashes = append(hashes, in.ScopeSHA256)
		receipt := map[string]any{"allowed": true, "invocation_id": in.InvocationID, "scope_sha256": in.ScopeSHA256, "authorization_revision": "policy-1", "expires_at": time.Now().Add(time.Second).UTC(), "approval_consumed": true, "audit_committed": true}
		switch mode {
		case "deny":
			receipt["allowed"] = false
		case "other invocation":
			receipt["invocation_id"] = "other"
		case "other scope":
			receipt["scope_sha256"] = strings.Repeat("0", 64)
		case "no revision":
			delete(receipt, "authorization_revision")
		case "long revision":
			receipt["authorization_revision"] = strings.Repeat("r", orchestrator.MaxVersionBytes+1)
		case "expired":
			receipt["expires_at"] = time.Now().Add(-time.Second)
		case "too long":
			receipt["expires_at"] = time.Now().Add(time.Hour)
		case "no expiry":
			delete(receipt, "expires_at")
		case "approval missing":
			receipt["approval_consumed"] = false
		case "audit missing":
			receipt["audit_committed"] = false
		case "unknown":
			receipt["secret"] = "must-not-leak"
		case "wrong type":
			receipt["allowed"] = "true"
		case "invalid date":
			receipt["expires_at"] = "later"
		case "duplicate":
			_, _ = w.Write([]byte(`{"allowed":true,"allowed":false}`))
			return
		case "oversized":
			_, _ = w.Write([]byte(`{"padding":"` + strings.Repeat("x", 4096) + `"}`))
			return
		case "outage":
			w.WriteHeader(503)
			return
		}
		_ = json.NewEncoder(w).Encode(receipt)
	}))
	defer server.Close()
	remote, err := NewRemote(server.URL, "DISPATCH_SERVICE_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	g := &DispatchGuard{Remote: remote, RequireWriteApproval: true, RequireDurableAudit: true}
	d := testSnapshot().Tools[0].Definition
	d.Effect = "write"
	for _, mode = range []string{"valid", "deny", "other invocation", "other scope", "no revision", "long revision", "expired", "too long", "no expiry", "approval missing", "audit missing", "unknown", "wrong type", "invalid date", "duplicate", "oversized", "outage"} {
		_, err = g.AuthorizeDispatch(ctx, testSubject, d, json.RawMessage(`{"a":1,"b":2}`))
		if (err == nil) != (mode == "valid") {
			t.Fatal(mode, err)
		}
		if err != nil && strings.Contains(err.Error(), "must-not-leak") {
			t.Fatal("raw response leaked")
		}
	}
	mode = "valid"
	before := len(hashes)
	if _, err = g.AuthorizeDispatch(ctx, testSubject, d, json.RawMessage(`{ "b":2, "a":1 }`)); err != nil {
		t.Fatal(err)
	}
	if hashes[before] != hashes[0] {
		t.Fatal("equivalent argument ordering changed binding")
	}
	for _, change := range []func(*orchestrator.Definition){
		func(d *orchestrator.Definition) { d.Version = "2" }, func(d *orchestrator.Definition) { d.RemoteName = "other" },
		func(d *orchestrator.Definition) { d.SecretRef = "other" }, func(d *orchestrator.Definition) { d.Schema = json.RawMessage(`{"type":"object","required":["b"]}`) },
	} {
		changed := d
		change(&changed)
		if _, err = g.AuthorizeDispatch(ctx, testSubject, changed, json.RawMessage(`{"a":1,"b":2}`)); err != nil {
			t.Fatal(err)
		}
		if hashes[len(hashes)-1] == hashes[0] {
			t.Fatal("operation change reused binding")
		}
	}
	// No human confirmation is required for a read when only write approvals are configured.
	mode = "approval missing"
	d.Effect = "read"
	if _, err = g.AuthorizeDispatch(ctx, testSubject, d, json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	for _, args := range []json.RawMessage{json.RawMessage(`{"a":1,"a":2}`), json.RawMessage(`{`)} {
		if _, err = g.AuthorizeDispatch(ctx, testSubject, d, args); err == nil {
			t.Fatal("invalid arguments accepted")
		}
	}
	d.Schema = json.RawMessage(`{`)
	if _, err = g.AuthorizeDispatch(ctx, testSubject, d, json.RawMessage(`{}`)); err == nil {
		t.Fatal("invalid definition accepted")
	}
	for _, context_ := range []context.Context{t.Context(), credentialContext(t)} {
		if _, err = g.AuthorizeDispatch(context_, testSubject, d, json.RawMessage(`{}`)); err == nil {
			t.Fatal("missing invocation or proof accepted")
		}
	}
	if _, err = (&DispatchGuard{}).AuthorizeDispatch(ctx, testSubject, d, json.RawMessage(`{}`)); err == nil {
		t.Fatal("missing authority accepted")
	}
	for _, raw := range []string{`{}`, `{} {}`, `{"unknown":true}`, `{"expires_at":"invalid"}`} {
		var receipt dispatchReceipt
		if decodeDispatchReceipt([]byte(raw), &receipt) != (raw == `{}`) {
			t.Fatal(raw)
		}
	}
}

func TestOneApprovalDoesNotAuthorizeConcurrentInvocations(t *testing.T) {
	t.Setenv("DISPATCH_ONCE_TOKEN", "private-dispatch-once-token")
	var mu sync.Mutex
	available := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in dispatchRequest
		if json.NewDecoder(r.Body).Decode(&in) != nil {
			t.Error("bad envelope")
		}
		mu.Lock()
		allowed := available
		available = false
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(dispatchReceipt{Allowed: allowed, InvocationID: in.InvocationID, ScopeSHA256: in.ScopeSHA256, AuthorizationRevision: "1", ExpiresAt: time.Now().Add(time.Second), ApprovalConsumed: allowed, AuditCommitted: allowed})
	}))
	defer server.Close()
	remote, err := NewRemote(server.URL, "DISPATCH_ONCE_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	g := &DispatchGuard{Remote: remote, RequireWriteApproval: true, RequireDurableAudit: true}
	snapshot := testSnapshot()
	snapshot.Tools[0].Definition.Effect = "write"
	registry, err := NewMemoryRegistry(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	executions := 0
	c, err := orchestrator.New(orchestrator.Options{Registry: registry, DispatchGuard: g, Policy: guardPolicyFunc(func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage) error {
		return nil
	}), Executor: guardExecutorFunc(func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error) {
		mu.Lock()
		executions++
		mu.Unlock()
		return json.RawMessage(`{}`), nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var group sync.WaitGroup
	allowed := 0
	for range 8 {
		group.Go(func() {
			_, err := c.Execute(credentialContext(t), testSubject, orchestrator.Call{ToolID: "echo-id", Version: "1", Arguments: json.RawMessage(`{}`)})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				allowed++
			} else if orchestrator.Code(err) != "forbidden" {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if executions != 1 || allowed != 1 {
		t.Fatal(executions, allowed)
	}
}
