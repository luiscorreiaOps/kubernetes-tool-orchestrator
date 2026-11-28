package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestCLIPollCancellationDoesNotWaitForAnotherTick(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	waitTick(ctx, nil)
}

func TestCLIRejectsDuplicateArgumentsBeforeCreatingResources(t *testing.T) {
	k := fakeCLI(func(*http.Request) (int, string, error) {
		t.Fatal("ambiguous input reached Kubernetes")
		return 500, "", nil
	})
	for _, raw := range []string{
		`{"argv":["echo"],"argv":["sleep","120"]}`,
		`{"argv":["echo"],"ar\u0067v":["echo"]}`,
		`{"argv":[["echo"]]}`,
	} {
		if _, err := k.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "cli", RemoteName: "approved"}, json.RawMessage(raw), ""); err == nil {
			t.Fatal("ambiguous or nested argv accepted")
		}
	}
}

func TestCLIApiRejectsOversizedResponseWithoutPartialData(t *testing.T) {
	for _, size := range []int{256 << 10, (256 << 10) + 1} {
		k := fakeCLI(func(*http.Request) (int, string, error) {
			return 200, strings.Repeat(" ", size), nil
		})
		status, data, err := k.api(t.Context(), "GET", "/name", nil)
		if size == 256<<10 {
			if err != nil || status != 200 || len(data) != size {
				t.Fatal("response at the supported limit rejected", status, len(data), err)
			}
		} else if err == nil || data != nil || status != 0 {
			t.Fatal("oversized response was partially accepted", status, len(data), err)
		}
	}
}

func TestCLISkillDeadlineBoundsControllerAndPreservesCleanup(t *testing.T) {
	deleted := 0
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		switch r.Method {
		case "POST":
			deadline, ok := r.Context().Deadline()
			if !ok || time.Until(deadline) > time.Second {
				t.Fatal("creation has no skill deadline")
			}
			return 201, `{}`, nil
		case "GET":
			return 200, `{"status":{"phase":"Pending"}}`, nil
		case "DELETE":
			if r.Context().Err() != nil {
				t.Fatal("cleanup inherited expired execution context")
			}
			assertDeleteUID(t, r, "fixture-pod-uid")
			deleted++
			return 200, `{}`, nil
		}
		return 500, `{}`, nil
	})
	skill := k.Config.Skills["approved"]
	skill.TimeoutSeconds = 1
	k.Config.Skills["approved"] = skill
	start := time.Now()
	result, err := k.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "cli", RemoteName: "approved"}, json.RawMessage(`{"argv":["echo"]}`), "")
	if orchestrator.Code(err) != "timeout" || result != nil || deleted != 1 || time.Since(start) > 3*time.Second {
		t.Fatal("pending session did not expire and clean up", string(result), err, deleted, time.Since(start))
	}
}

func TestCLIExpiredCallerDoesNotCreateSession(t *testing.T) {
	k := fakeCLI(func(*http.Request) (int, string, error) {
		t.Fatal("expired call created a resource")
		return 500, "", nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := k.Execute(ctx, testSubject, orchestrator.Definition{Target: "cli", RemoteName: "approved"}, json.RawMessage(`{"argv":["echo"]}`), "")
	if orchestrator.Code(err) != "timeout" {
		t.Fatal("expired call did not return controlled timeout", err)
	}
}

func TestCLILateCompletionCannotBecomeSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	k := fakeCLI(func(*http.Request) (int, string, error) {
		cancel()
		return 200, completedPod, nil
	})
	exit := -1
	result, err := k.waitForPod(ctx, sessionReservation{Name: "reserved", UID: "fixture-pod-uid"}, &exit)
	if orchestrator.Code(err) != "timeout" || result != nil || exit != -1 {
		t.Fatal("late result accepted after cancellation", string(result), exit, err)
	}
}

func TestCLIExpiredWaitDoesNotPollKubernetes(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	k := fakeCLI(func(*http.Request) (int, string, error) {
		t.Fatal("expired wait contacted Kubernetes")
		return 500, `{}`, nil
	})
	exit := -1
	result, err := k.waitForPod(ctx, sessionReservation{Name: "reserved", UID: "expected"}, &exit)
	if orchestrator.Code(err) != "timeout" || result != nil {
		t.Fatal("expired wait was not rejected", err)
	}
}

func TestCLIParentCancellationInterruptsWait(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := make(chan struct{})
	k := fakeCLI(func(*http.Request) (int, string, error) {
		close(waiting)
		return 200, `{"status":{"phase":"Running"}}`, nil
	})
	done := make(chan error, 1)
	go func() {
		exit := -1
		_, err := k.waitForPod(ctx, sessionReservation{Name: "reserved", UID: "fixture-pod-uid"}, &exit)
		done <- err
	}()
	<-waiting
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancellation did not interrupt the wait")
		}
	case <-time.After(time.Second):
		t.Fatal("caller cancellation stalled")
	}
}
