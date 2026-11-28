package inbox

import (
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"strings"
	"testing"
	"time"
)

func TestAdmissionReservesCapacityForEveryAcceptedResult(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	s.config.Capacity = MaxRecords
	accepted := 0
	for actor := range 40 {
		accepted += reserveUntilDenied(t, s, actor)
	}
	if accepted == 0 || accepted >= 40*MaxActorPending {
		t.Fatal("completion budget did not limit admission", accepted)
	}
	for _, record := range s.records {
		record.State = "completed"
		record.Result = json.RawMessage(`"` + strings.Repeat("x", orchestrator.MaxResultBytes-2) + `"`)
		if e := s.save(t.Context(), record); e != nil {
			t.Fatal("accepted result lacked reserved capacity", e)
		}
	}
	if s.reservedBytes > MaxJournalBytes {
		t.Fatal("aggregate completion storage exceeded ceiling")
	}
	items, _ := journal.Load(t.Context())
	if len(items) != accepted {
		t.Fatal("accepted receipt lost")
	}
}

// reserveUntilDenied reserves up to MaxActorPending receipts for one actor
// and returns how many were accepted before the first 429.
func reserveUntilDenied(t *testing.T, s *Service, actor int) int {
	t.Helper()
	subject := owner
	subject.ActorID = fmt.Sprintf("actor-%d", actor)
	for item := range MaxActorPending {
		key := fmt.Sprintf("%d.%022d", time.Now().Unix(), actor*MaxActorPending+item)
		_, code := s.reserve(t.Context(), subject, key, invocation)
		if code == 429 {
			return item
		}
		if code != 200 {
			t.Fatal(code)
		}
	}
	return MaxActorPending
}

func TestCompletionCommitFailureIsImmediatelyIndeterminate(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	journal.failAt = 4
	code, receipt := submit(t, s, runtimeKey("w"))
	if code != 503 || receipt.State != "indeterminate" || len(receipt.Result) != 0 {
		t.Fatal("uncommitted result presented as running/completed", code, receipt)
	}
	code, receipt = request(t, s, owner, "GET", "/v1/invocations/"+receipt.ID, "", "")
	if code != 200 || receipt.State != "indeterminate" {
		t.Fatal("client left waiting for a finished attempt", code, receipt)
	}
	bad := Record{ID: strings.Repeat("a", 64), Call: orchestrator.Call{Arguments: json.RawMessage(`invalid`)}}
	if e := s.save(t.Context(), bad); e == nil {
		t.Fatal("invalid JSON record accepted")
	}
}

func TestRecoveryCannotBypassCompletionReservation(t *testing.T) {
	s, journal, _ := serviceFixture(t, nil)
	s.config.Capacity = MaxRecords
	for i := range 260 {
		r := Record{ID: fmt.Sprintf("%064x", i), Subject: owner, Call: invocation, Hash: callHash(invocation), State: "pending", Expires: time.Now().Add(time.Minute)}
		body, _ := json.Marshal(r)
		journal.items[r.ID] = body
	}
	if _, e := New(s.core, journal, s.config); e == nil {
		t.Fatal("recovery bypassed completion capacity")
	}
}
