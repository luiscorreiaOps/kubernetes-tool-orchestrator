package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type steppedContext struct {
	context.Context
	calls int
}

func (c *steppedContext) Err() error {
	c.calls++
	if c.calls > 1 {
		return context.Canceled
	}
	return nil
}

func TestCancellationAndOversizedRecoveryInventory(t *testing.T) {
	f, directory, _ := fileFixture(t)
	id := strings.Repeat("f", 64)
	ctx := &steppedContext{Context: context.Background()}
	if e := f.Put(ctx, id, []byte("not acknowledged")); e == nil {
		t.Fatal("canceled commit acknowledged")
	}
	if _, e := os.Stat(filepath.Join(directory, id+".enc")); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("canceled record published")
	}
	for i := range MaxRecords + 1 {
		if e := os.WriteFile(filepath.Join(directory, fmt.Sprintf("%064x.enc", i)), nil, 0600); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := f.Load(t.Context()); e == nil {
		t.Fatal("oversized recovery inventory accepted")
	}
}

func TestPendingAndRetainedActorBudgets(t *testing.T) {
	s, _, _ := serviceFixture(t, nil)
	for i := range MaxActorPending {
		key := fmt.Sprintf("%d.%022d", time.Now().Unix(), i)
		if _, code := s.reserve(t.Context(), owner, key, invocation); code != 200 {
			t.Fatal(code)
		}
	}
	if _, code := s.reserve(t.Context(), owner, runtimeKey("q"), invocation); code != 429 {
		t.Fatal("pending actor limit bypassed")
	}
	_ = s.Close()
	if _, code := s.reserve(t.Context(), owner, runtimeKey("r"), invocation); code != 503 {
		t.Fatal("closed inbox accepted work")
	}
	s, _, _ = serviceFixture(t, nil)
	for i := range MaxActorRecords {
		key := fmt.Sprintf("%d.%022d", time.Now().Unix(), i)
		if code, _ := submit(t, s, key); code != 200 {
			t.Fatal(code)
		}
	}
	if code, _ := submit(t, s, runtimeKey("s")); code != 429 {
		t.Fatal("retained actor budget bypassed")
	}
	bad := Record{ID: strings.Repeat("a", 64), Subject: owner, Call: invocation, Hash: strings.Repeat("b", 64), State: "pending", Expires: time.Now().Add(time.Minute)}
	if validRecord(bad) {
		t.Fatal("receipt payload hash mismatch accepted")
	}
}

type policyFunc func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage) error

func (f policyFunc) Authorize(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, a json.RawMessage) error {
	return f(ctx, s, d, a)
}

func TestLifecycleChangesCannotDispatchOrResurrectExpiredPayload(t *testing.T) {
	for _, mode := range []string{"close-before-dispatch", "expire-before-dispatch", "reject-after-lease", "expire-after-dispatch", "delete-after-dispatch"} {
		t.Run(mode, func(t *testing.T) {
			journal := &memoryJournal{items: map[string][]byte{}}
			var service *Service
			calls := 0
			core, e := orchestrator.New(orchestrator.Options{Registry: &testRegistry{}, Executor: lifecycleExecutor(t, mode, &service, &calls), Policy: lifecyclePolicy(mode, &service)})
			if e != nil {
				t.Fatal(e)
			}
			defer core.Close()
			service, e = New(core, journal, Config{Capacity: 8, RetentionSeconds: 60})
			if e != nil {
				t.Fatal(e)
			}
			code, receipt := submit(t, service, runtimeKey("t"))
			checkLifecycleOutcome(t, mode, code, receipt, calls)
		})
	}
}

// hasLeasedRecord reports whether any record is currently leased.
func hasLeasedRecord(service *Service) bool {
	service.mu.Lock()
	defer service.mu.Unlock()
	for _, r := range service.records {
		if r.State == "leased" {
			return true
		}
	}
	return false
}

// lifecyclePolicy changes the service lifecycle once a record is leased, that
// is, between the lease and the dispatch checkpoint.
func lifecyclePolicy(mode string, service **Service) policyFunc {
	return func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage) error {
		if !hasLeasedRecord(*service) {
			return nil
		}
		switch mode {
		case "close-before-dispatch":
			_ = (*service).Close()
		case "expire-before-dispatch":
			(*service).mu.Lock()
			(*service).clock = func() time.Time { return time.Now().Add(61 * time.Second) }
			(*service).mu.Unlock()
		case "reject-after-lease":
			return errors.New("permission revoked")
		}
		return nil
	}
}

// lifecycleExecutor expires or deletes the receipt while the call is running.
func lifecycleExecutor(t *testing.T, mode string, service **Service, calls *int) testExecutor {
	return func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error) {
		*calls++
		(*service).mu.Lock()
		defer (*service).mu.Unlock()
		switch mode {
		case "expire-after-dispatch":
			(*service).clock = func() time.Time { return time.Now().Add(61 * time.Second) }
		case "delete-after-dispatch":
			(*service).clock = func() time.Time { return time.Now().Add(121 * time.Second) }
			if e := (*service).expire(context.Background()); e != nil {
				t.Fatal(e)
			}
		}
		return json.RawMessage(`{"ok":true}`), nil
	}
}

func checkLifecycleOutcome(t *testing.T, mode string, code int, receipt Receipt, calls int) {
	t.Helper()
	if strings.Contains(mode, "before") && calls != 0 {
		t.Fatal("expired or closed work dispatched")
	}
	if mode == "reject-after-lease" && (code != 409 || receipt.State != "rejected" || calls != 0) {
		t.Fatal("rejected lease dispatched", code, receipt)
	}
	if strings.Contains(mode, "expire") && (code != 410 || len(receipt.Result) != 0) {
		t.Fatal("expired result resurrected", code, receipt)
	}
	if mode == "delete-after-dispatch" && code != 410 {
		t.Fatal("deleted receipt resurrected", code)
	}
}

func TestRevokedAndMissingReceiptCannotResume(t *testing.T) {
	s, _, registry := serviceFixture(t, nil)
	r, code := s.reserve(t.Context(), owner, runtimeKey("u"), invocation)
	if code != 200 {
		t.Fatal(code)
	}
	registry.denied.Store(true)
	if _, code = s.execute(t.Context(), r); code != 403 {
		t.Fatal("revoked pending work resumed")
	}
	registry.denied.Store(false)
	delete(s.records, r.ID)
	if _, code = s.execute(t.Context(), r); code != 503 {
		t.Fatal("missing receipt dispatched")
	}
}
