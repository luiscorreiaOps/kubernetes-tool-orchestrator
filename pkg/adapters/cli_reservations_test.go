package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"net/http"
	"strconv"
	"testing"
	"time"
)

func TestPodLeaseCannotOutliveCaller(t *testing.T) {
	k := fakeCLI(func(*http.Request) (int, string, error) { return 0, "", nil })
	deadline := time.Now().Add(time.Second)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	pod := k.pod(ctx, testSubject, k.Config.Skills["approved"], []string{"echo"}, "name")
	spec := pod["spec"].(map[string]any)
	container := spec["containers"].([]any)[0].(map[string]any)
	args := container["args"].([]string)
	expires, e := strconv.ParseInt(args[1], 10, 64)
	if e != nil || expires != deadline.UnixMilli() {
		t.Fatal("lease exceeds originating call", expires, e)
	}
}

func TestSessionDeadlineUsesTimeoutContract(t *testing.T) {
	status := `{"metadata":{"uid":"expected"},"status":{"containerStatuses":[{"state":{"terminated":{"exitCode":124,"message":"{}"}}}]}}`
	exit := -1
	_, done, e := decodePodResult([]byte(status), "expected", &exit)
	if !done || exit != 124 || orchestrator.Code(e) != "timeout" {
		t.Fatal(done, exit, e)
	}
}

func reservationMetadata(uid, owner, created string) string {
	b, _ := json.Marshal(map[string]any{"metadata": sessionMetadata{UID: uid, Created: created, Labels: map[string]string{sessionOwnerLabel: owner}}})
	return string(b)
}

type reclaimCase struct {
	name         string
	status       int
	body         string
	getError     bool
	deleteStatus int
	deleteError  bool
	reclaimed    bool
	wantError    bool
}

func TestStaleReservationReclamation(t *testing.T) {
	old := reservationMetadata("old-uid", sessionOwner(testSubject), time.Now().Add(-time.Hour).UTC().Format(time.RFC3339))
	fresh := reservationMetadata("old-uid", sessionOwner(testSubject), time.Now().UTC().Format(time.RFC3339))
	for _, test := range []reclaimCase{
		{name: "network", getError: true, wantError: true}, {name: "already-gone", status: 404, reclaimed: true},
		{name: "forbidden", status: 403, wantError: true}, {name: "malformed", status: 200, body: `{`, wantError: true},
		{name: "missing-identity", status: 200, body: `{"metadata":{}}`, wantError: true},
		{name: "wrong-owner", status: 200, body: reservationMetadata("uid", "other-owner", "invalid"), wantError: true},
		{name: "invalid-age", status: 200, body: reservationMetadata("uid", sessionOwner(testSubject), "invalid"), wantError: true},
		{name: "active-reservation", status: 200, body: fresh},
		{name: "delete-network", status: 200, body: old, deleteError: true, wantError: true},
		{name: "replacement-race", status: 200, body: old, deleteStatus: 409},
		{name: "delete-forbidden", status: 200, body: old, deleteStatus: 403, wantError: true},
		{name: "deleted", status: 200, body: old, deleteStatus: 200, reclaimed: true},
		{name: "deleting", status: 200, body: old, deleteStatus: 202, reclaimed: true},
		{name: "deleted-concurrently", status: 200, body: old, deleteStatus: 404, reclaimed: true},
	} {
		t.Run(test.name, func(t *testing.T) { checkReclaimCase(t, test) })
	}
}

func checkReclaimCase(t *testing.T, test reclaimCase) {
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		if r.Method == "GET" {
			if test.getError {
				return 0, "", errors.New("offline")
			}
			return test.status, test.body, nil
		}
		assertDeleteUID(t, r, "old-uid")
		if test.deleteError {
			return 0, "", errors.New("offline")
		}
		return test.deleteStatus, `{}`, nil
	})
	reclaimed, e := k.reclaimSlot(t.Context(), "reserved-name", sessionOwner(testSubject))
	if reclaimed != test.reclaimed || (e != nil) != test.wantError {
		t.Fatal(reclaimed, e)
	}
}

func assertDeleteUID(t *testing.T, r *http.Request, expected string) {
	t.Helper()
	var body struct {
		Preconditions struct {
			UID string `json:"uid"`
		} `json:"preconditions"`
	}
	if json.NewDecoder(r.Body).Decode(&body) != nil || body.Preconditions.UID != expected {
		t.Fatal("UID precondition missing or changed")
	}
}

func TestReservationRetryIsBoundedAndShared(t *testing.T) {
	for _, won := range []bool{true, false} {
		t.Run(map[bool]string{true: "recovered", false: "other-replica-won"}[won], func(t *testing.T) {
			checkReservationRetry(t, won)
		})
	}
}

func TestReservationRejectsMissingCreationIdentity(t *testing.T) {
	for _, body := range []string{`{`, `{"metadata":{}}`} {
		k := fakeCLI(func(*http.Request) (int, string, error) { return 201, body, nil })
		if _, _, e := k.createSessionPod(t.Context(), testSubject, k.Config.Skills["approved"], []string{"echo"}, "reserved-name"); e == nil {
			t.Fatal("missing UID accepted")
		}
	}
}

func TestOldExecutionCannotReadOrDeleteReplacement(t *testing.T) {
	deleted := false
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		switch r.Method {
		case "POST":
			return 201, `{}`, nil
		case "GET":
			return 200, `{"metadata":{"uid":"replacement-uid"},"status":{"phase":"Running"}}`, nil
		case "DELETE":
			var request struct {
				Preconditions struct {
					UID string `json:"uid"`
				} `json:"preconditions"`
			}
			if json.NewDecoder(r.Body).Decode(&request) != nil {
				t.Fatal("invalid delete request")
			}
			if request.Preconditions.UID == "replacement-uid" {
				deleted = true
				return 200, `{}`, nil
			}
			if request.Preconditions.UID != "fixture-pod-uid" {
				t.Fatal("unexpected reservation UID")
			}
			return 409, `{}`, nil
		}
		return 500, `{}`, nil
	})
	if _, e := k.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "cli", RemoteName: "approved"}, json.RawMessage(`{"argv":["echo"]}`), ""); e == nil {
		t.Fatal("replacement was accepted")
	}
	if deleted {
		t.Fatal("replacement deleted")
	}
}

func checkReservationRetry(t *testing.T, won bool) {
	posts := 0
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		if r.Method == "GET" {
			return 404, `{}`, nil
		}
		posts++
		if posts == 2 && won {
			return 201, `{}`, nil
		}
		return 409, `{}`, nil
	})
	k.Config.MaxPodsPerUser = 1
	reservation, e := k.reservePod(t.Context(), testSubject, k.Config.Skills["approved"], []string{"echo"})
	if posts != 2 {
		t.Fatal("unbounded retry", posts)
	}
	if won {
		if e != nil || reservation.UID != "fixture-pod-uid" {
			t.Fatal(reservation, e)
		}
	} else if orchestrator.Code(e) != "overloaded" {
		t.Fatal(e)
	}
}
