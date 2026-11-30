package jobdispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/inbox"
)

type memoryJournal struct {
	items                                        []inbox.Item
	loadError, putError, deleteError, closeError bool
}

func (m *memoryJournal) Load(context.Context) ([]inbox.Item, error) {
	if m.loadError {
		return nil, errors.New("load failure")
	}
	return m.items, nil
}
func (m *memoryJournal) Put(_ context.Context, id string, body []byte) error {
	if m.putError {
		return errors.New("write failure")
	}
	stored := append([]byte{}, body...)
	for n := range m.items {
		if m.items[n].ID == id {
			m.items[n].Body = stored
			return nil
		}
	}
	m.items = append(m.items, inbox.Item{ID: id, Body: stored})
	return nil
}
func (m *memoryJournal) Delete(_ context.Context, id string) error {
	if m.deleteError {
		return errors.New("delete failure")
	}
	for n := range m.items {
		if m.items[n].ID == id {
			m.items = append(m.items[:n], m.items[n+1:]...)
			break
		}
	}
	return nil
}
func (m *memoryJournal) Close() error {
	if m.closeError {
		return errors.New("close failure")
	}
	return nil
}

type authority struct{ authorize, attest func(context.Context) error }

func (a authority) Authorize(ctx context.Context, _ Specification) error        { return a.authorize(ctx) }
func (a authority) Attest(ctx context.Context, _ Specification, _ Worker) error { return a.attest(ctx) }
func allowed(context.Context) error                                             { return nil }
func denied(context.Context) error                                              { return ErrDenied }

func specification() Specification {
	now := time.Now().Unix()
	return Specification{Subject: orchestrator.Subject{TenantID: "tenant-a", ActorID: "actor-a", AgentID: "agent-a", SessionID: "chat-a"}, InvocationID: strconv.FormatInt(now, 10) + "." + strings.Repeat("A", 22), ToolID: "tool", ToolVersion: "1", ArgumentsDigest: strings.Repeat("c", 64), ProfileRevision: "profile-1", JobUID: "job-uid", ExpiresAt: now + 120}
}
func worker(s Specification, pod string) Worker {
	return Worker{Subject: s.Subject, JobUID: s.JobUID, PodUID: pod, ProfileRevision: s.ProfileRevision, ArgumentsDigest: s.ArgumentsDigest}
}
func coordinator(t *testing.T) (*Coordinator, *memoryJournal) {
	t.Helper()
	j := &memoryJournal{}
	c, e := New(j, authority{allowed, allowed})
	if e != nil {
		t.Fatal(e)
	}
	return c, j
}

func TestConcurrentReplacementPodsReceiveOneDispatch(t *testing.T) {
	c, _ := coordinator(t)
	s := specification()
	id, e := c.Register(t.Context(), s)
	if e != nil {
		t.Fatal(e)
	}
	var granted atomic.Int64
	var group sync.WaitGroup
	for n := 0; n < 64; n++ {
		group.Go(func() {
			if c.Claim(t.Context(), id, worker(s, fmt.Sprintf("pod-%d", n))) == nil {
				granted.Add(1)
			}
		})
	}
	group.Wait()
	if granted.Load() != 1 {
		t.Fatal("duplicate program dispatch", granted.Load())
	}
	actual := worker(s, c.records[id].PodUID)
	if e = c.Claim(t.Context(), id, actual); e != ErrClaimed {
		t.Fatal("same pod retry was granted", e)
	}
	if e = c.Complete(t.Context(), id, worker(s, "replacement"), strings.Repeat("a", 64)); e != ErrClaimed {
		t.Fatal(e)
	}
	if e = c.Complete(t.Context(), id, actual, strings.Repeat("a", 64)); e != nil {
		t.Fatal(e)
	}
	if e = c.Complete(t.Context(), id, actual, strings.Repeat("a", 64)); e != nil {
		t.Fatal("identical completion not idempotent", e)
	}
	if e = c.Complete(t.Context(), id, actual, strings.Repeat("b", 64)); e != ErrClaimed {
		t.Fatal("result replaced", e)
	}
}

func TestClaimScopeAuthorizationAndDeadline(t *testing.T) {
	c, _ := coordinator(t)
	s := specification()
	id, e := c.Register(t.Context(), s)
	if e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*Worker){
		func(w *Worker) { w.Subject.TenantID = "other" }, func(w *Worker) { w.Subject.ActorID = "other" },
		func(w *Worker) { w.Subject.AgentID = "other" }, func(w *Worker) { w.Subject.SessionID = "other" },
		func(w *Worker) { w.JobUID = "replacement" }, func(w *Worker) { w.PodUID = "" },
		func(w *Worker) { w.ProfileRevision = "replacement" }, func(w *Worker) { w.ArgumentsDigest = strings.Repeat("d", 64) },
	} {
		w := worker(s, "pod")
		change(&w)
		if e = c.Claim(t.Context(), id, w); e != ErrDenied {
			t.Fatal("spoofed worker", e)
		}
	}
	if e = c.Claim(t.Context(), strings.Repeat("a", 64), worker(s, "pod")); e != ErrDenied {
		t.Fatal(e)
	}
	c.authority = authority{denied, allowed}
	if e = c.Claim(t.Context(), id, worker(s, "pod")); e != ErrDenied {
		t.Fatal(e)
	}
	c.authority = authority{allowed, denied}
	if e = c.Claim(t.Context(), id, worker(s, "pod")); e != ErrDenied {
		t.Fatal(e)
	}
	c.authority = authority{allowed, allowed}
	c.clock = func() time.Time { return time.Unix(s.ExpiresAt, 0) }
	if e = c.Claim(t.Context(), id, worker(s, "pod")); e != ErrDenied {
		t.Fatal("expired worker", e)
	}
}

func TestRegistrationRejectsConflictsAndUnsafeInputs(t *testing.T) {
	c, _ := coordinator(t)
	s := specification()
	id, e := c.Register(t.Context(), s)
	if e != nil {
		t.Fatal(e)
	}
	if same, e := c.Register(t.Context(), s); e != nil || same != id {
		t.Fatal(same, e)
	}
	for _, change := range []func(*Specification){
		func(s *Specification) { s.ToolID = "other" }, func(s *Specification) { s.ToolVersion = "2" },
		func(s *Specification) { s.ProfileRevision = "2" }, func(s *Specification) { s.JobUID = "other" },
		func(s *Specification) { s.ArgumentsDigest = strings.Repeat("d", 64) },
		func(s *Specification) { s.ExpiresAt-- },
	} {
		candidate := s
		change(&candidate)
		if _, e = c.Register(t.Context(), candidate); e != ErrConflict {
			t.Fatal("registration changed", e)
		}
	}
	for _, change := range []func(*Specification){
		func(s *Specification) { s.Subject.TenantID = "" }, func(s *Specification) { s.InvocationID = "bad" },
		func(s *Specification) { s.ToolID = "" }, func(s *Specification) { s.JobUID = "" },
		func(s *Specification) { s.ArgumentsDigest = "" },
		func(s *Specification) { s.ExpiresAt = 0 }, func(s *Specification) { s.ExpiresAt += 121 },
		func(s *Specification) {
			s.InvocationID = strconv.FormatInt(time.Now().Unix()+60, 10) + "." + strings.Repeat("A", 22)
		},
	} {
		candidate := s
		change(&candidate)
		if _, e = c.Register(t.Context(), candidate); e != ErrDenied {
			t.Fatal("unsafe registration", e)
		}
	}
	c.authority = authority{denied, allowed}
	if _, e = c.Register(t.Context(), s); e != ErrDenied {
		t.Fatal("current policy not checked", e)
	}
	c.authority = authority{func(context.Context) error {
		c.clock = func() time.Time { return time.Unix(s.ExpiresAt, 0) }
		return nil
	}, allowed}
	if _, e = c.Register(t.Context(), s); e != ErrUnavailable {
		t.Fatal("late authorization accepted", e)
	}
}

func TestLimitsAndLifecycle(t *testing.T) {
	c, j := coordinator(t)
	s := specification()
	for n := 0; n < MaxActorRecords; n++ {
		v := s
		v.InvocationID += strconv.Itoa(n)
		if _, e := c.Register(t.Context(), v); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := c.Register(t.Context(), s); e != ErrCapacity {
		t.Fatal("actor capacity bypassed", e)
	}
	c.records = map[string]record{}
	for n := 0; n < MaxRecords; n++ {
		c.records[strconv.Itoa(n)] = record{Specification: s}
	}
	if _, e := c.Register(t.Context(), s); e != ErrCapacity {
		t.Fatal("global capacity bypassed", e)
	}
	c.records = map[string]record{}
	requireOperationLimit(t, c, s)
	requireCanceledAndClosedDenied(t, c, j, s)
}

// requireOperationLimit saturates the concurrent operation budget and checks
// that every entry point fails fast with ErrCapacity.
func requireOperationLimit(t *testing.T, c *Coordinator, s Specification) {
	t.Helper()
	for n := 0; n < MaxOperations; n++ {
		c.operations <- struct{}{}
	}
	if _, e := c.Register(t.Context(), s); e != ErrCapacity {
		t.Fatal(e)
	}
	if e := c.Claim(t.Context(), "id", worker(s, "pod")); e != ErrCapacity {
		t.Fatal(e)
	}
	if e := c.Prune(t.Context()); e != ErrCapacity {
		t.Fatal(e)
	}
	for n := 0; n < MaxOperations; n++ {
		<-c.operations
	}
}

func requireCanceledAndClosedDenied(t *testing.T, c *Coordinator, j *memoryJournal, s Specification) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := c.Register(ctx, s); e != ErrDenied {
		t.Fatal(e)
	}
	if e := c.Complete(t.Context(), "id", worker(s, "pod"), "bad"); e != ErrDenied {
		t.Fatal(e)
	}
	j.closeError = true
	if e := c.Close(); e == nil {
		t.Fatal("close error hidden")
	}
	if e := c.Close(); e != nil {
		t.Fatal("close not idempotent", e)
	}
	if _, e := c.Register(t.Context(), s); e != ErrUnavailable {
		t.Fatal("closed coordinator accepted work", e)
	}
	if e := c.authorized(t.Context(), "id", worker(s, "pod")); e != ErrDenied {
		t.Fatal(e)
	}
}

func TestJournalFailureDoesNotRegrantAnUncertainClaim(t *testing.T) {
	c, j := coordinator(t)
	s := specification()
	id, e := c.Register(t.Context(), s)
	if e != nil {
		t.Fatal(e)
	}
	j.putError = true
	if e = c.Claim(t.Context(), id, worker(s, "pod")); e != ErrUnavailable {
		t.Fatal(e)
	}
	j.putError = false
	if e = c.Claim(t.Context(), id, worker(s, "replacement")); e != ErrClaimed {
		t.Fatal("uncertain claim replayed", e)
	}
}

func TestPruneIsBoundedAndDoesNotReuseExpiredInvocation(t *testing.T) {
	c, j := coordinator(t)
	s := specification()
	id, e := c.Register(t.Context(), s)
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Prune(t.Context()); e != nil || len(c.records) != 1 {
		t.Fatal("unexpired record removed", e)
	}
	c.clock = func() time.Time { return time.Unix(s.ExpiresAt+MetadataRetentionSeconds, 0) }
	j.deleteError = true
	if e = c.Prune(t.Context()); e != ErrUnavailable || len(c.records) != 1 {
		t.Fatal(e)
	}
	j.deleteError = false
	if e = c.Prune(t.Context()); e != nil || len(c.records) != 0 {
		t.Fatal(e)
	}
	if _, e = c.Register(t.Context(), s); e != ErrDenied {
		t.Fatal("expired invocation recreated", e)
	}
	_ = id
}

func TestRecoveryRejectsInvalidJournal(t *testing.T) {
	if _, e := New(nil, authority{allowed, allowed}); e != ErrUnavailable {
		t.Fatal(e)
	}
	if _, e := New(&memoryJournal{}, nil); e != ErrUnavailable {
		t.Fatal(e)
	}
	if _, e := New(&memoryJournal{loadError: true}, authority{allowed, allowed}); e != ErrUnavailable {
		t.Fatal(e)
	}
	if _, e := New(&memoryJournal{items: make([]inbox.Item, MaxRecords+1)}, authority{allowed, allowed}); e != ErrUnavailable {
		t.Fatal(e)
	}
	s := specification()
	for _, raw := range []string{`{`, `{"unknown":1}`, `{"state":"unknown"}`, `{"state":"pending","state":"pending"}`, `{"state":3}`, `{"state":"running"}`, `{"state":"completed","pod_uid":"pod","result_digest":"bad"}`} {
		if _, e := New(&memoryJournal{items: []inbox.Item{{ID: identifier(s), Body: []byte(raw)}}}, authority{allowed, allowed}); e != ErrUnavailable {
			t.Fatal("bad journal accepted", raw, e)
		}
	}
	for _, change := range []func(*record){func(r *record) { r.Specification.InvocationID = "bad" }, func(r *record) { r.Specification.ExpiresAt = time.Now().Unix() + 151 }} {
		r := record{Specification: s, State: "pending"}
		change(&r)
		b, _ := json.Marshal(r)
		if _, e := New(&memoryJournal{items: []inbox.Item{{ID: identifier(r.Specification), Body: b}}}, authority{allowed, allowed}); e != ErrUnavailable {
			t.Fatal(e)
		}
	}
	b, _ := json.Marshal(record{Specification: s, State: "pending"})
	if _, e := New(&memoryJournal{items: []inbox.Item{{ID: "wrong-id", Body: append([]byte{}, b...)}}}, authority{allowed, allowed}); e != ErrUnavailable {
		t.Fatal(e)
	}
	if _, e := New(&memoryJournal{items: []inbox.Item{{ID: identifier(s), Body: append([]byte{}, b...)}, {ID: identifier(s), Body: append([]byte{}, b...)}}}, authority{allowed, allowed}); e != ErrUnavailable {
		t.Fatal("duplicate accepted", e)
	}
	var items []inbox.Item
	for n := 0; n < MaxActorRecords+1; n++ {
		v := s
		v.InvocationID += strconv.Itoa(n)
		body, _ := json.Marshal(record{Specification: v, State: "pending"})
		items = append(items, inbox.Item{ID: identifier(v), Body: body})
	}
	if _, e := New(&memoryJournal{items: items}, authority{allowed, allowed}); e != ErrUnavailable {
		t.Fatal("recovered actor quota exceeded", e)
	}
}

func TestRealEncryptedJournalCrashRecovery(t *testing.T) {
	directory := t.TempDir()
	if e := os.Chmod(directory, 0700); e != nil {
		t.Fatal(e)
	}
	key := make([]byte, 32)
	j, e := inbox.OpenFileJournal(directory, key)
	if e != nil {
		t.Fatal(e)
	}
	c, e := New(j, authority{allowed, allowed})
	if e != nil {
		t.Fatal(e)
	}
	s := specification()
	id, e := c.Register(t.Context(), s)
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Claim(t.Context(), id, worker(s, "original-pod")); e != nil {
		t.Fatal(e)
	}
	if e = c.Close(); e != nil {
		t.Fatal(e)
	}
	j, e = inbox.OpenFileJournal(directory, key)
	if e != nil {
		t.Fatal(e)
	}
	c, e = New(j, authority{allowed, allowed})
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = c.Close() }()
	if c.records[id].State != "indeterminate" {
		t.Fatal("dispatched effect not fenced on recovery")
	}
	if e = c.Claim(t.Context(), id, worker(s, "replacement")); e != ErrClaimed {
		t.Fatal("crashed effect replayed", e)
	}
	if e = c.Complete(t.Context(), id, worker(s, "original-pod"), strings.Repeat("a", 64)); e != ErrClaimed {
		t.Fatal("uncertain effect automatically resolved", e)
	}
}

func TestRecoveryWriteFailureAndTransitionRaces(t *testing.T) {
	s := specification()
	b, _ := json.Marshal(record{Specification: s, State: "running", PodUID: "pod"})
	j := &memoryJournal{items: []inbox.Item{{ID: identifier(s), Body: b}}, putError: true}
	if _, e := New(j, authority{allowed, allowed}); e != ErrUnavailable {
		t.Fatal("recovery write failure hidden", e)
	}
	for _, mutate := range []func(*Coordinator, string){
		func(c *Coordinator, _ string) { c.closed = true },
		func(c *Coordinator, id string) { delete(c.records, id) },
		func(c *Coordinator, _ string) { c.clock = func() time.Time { return time.Unix(s.ExpiresAt, 0) } },
	} {
		c, _ := coordinator(t)
		id, e := c.Register(t.Context(), s)
		if e != nil {
			t.Fatal(e)
		}
		c.authority = authority{allowed, func(context.Context) error { c.mu.Lock(); defer c.mu.Unlock(); mutate(c, id); return nil }}
		if e = c.Claim(t.Context(), id, worker(s, "pod")); e != ErrDenied {
			t.Fatal("transition race accepted", e)
		}
	}
	c, _ := coordinator(t)
	c.closed = true
	if e := c.Prune(t.Context()); e != ErrUnavailable {
		t.Fatal(e)
	}
	if e := c.prune(t.Context()); e != ErrUnavailable {
		t.Fatal("closure after cleanup admission was ignored", e)
	}
}

func TestUncertainRegistrationRemainsDenied(t *testing.T) {
	c, j := coordinator(t)
	j.putError = true
	s := specification()
	id, err := c.Register(t.Context(), s)
	if err != ErrUnavailable {
		t.Fatal("failed registration acknowledged", err)
	}
	r := c.records[id]
	body, _ := json.Marshal(r)
	if _, valid := decode(body); !valid || r.State != "indeterminate" || r.PodUID != "" {
		t.Fatal("uncertain registration metadata cannot be retained")
	}
	j.putError = false
	if err = c.Claim(t.Context(), id, worker(s, "pod")); err != ErrClaimed {
		t.Fatal("uncertain registration dispatched", err)
	}
}
