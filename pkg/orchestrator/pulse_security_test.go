package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
)

func TestPulseIgnoresCallerAttributableFailures(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, stop := context.WithDeadline(context.Background(), time.Unix(1, 0))
	defer stop()
	background := context.Background()
	rejected := DownstreamError(ReasonDownstreamRejected, "downstream rejected request")
	cases := []struct {
		ctx      context.Context
		e        error
		outcome  pulse.Outcome
		recorded bool
	}{
		{cancelled, nil, 0, false}, {expired, nil, pulse.OutcomeTimeout, true},
		{background, WithDownstreamStatus(http.StatusBadRequest, rejected), 0, false},
		{background, WithDownstreamStatus(http.StatusUnauthorized, rejected), 0, false},
		{background, WithDownstreamStatus(http.StatusNotFound, rejected), 0, false},
		// A functional tool error is counted as tool_error; by default it does
		// not change health, so bad input cannot poison the shared state.
		{background, WithDownstreamStatus(http.StatusOK, rejected), pulse.OutcomeToolError, true},
		{background, WithDownstreamStatus(http.StatusRequestTimeout, rejected), pulse.OutcomeTimeout, true},
		{background, WithDownstreamStatus(http.StatusTooManyRequests, rejected), pulse.OutcomeRateLimited, true},
		{background, WithDownstreamStatus(http.StatusServiceUnavailable, rejected), pulse.OutcomeUnavailable, true},
		{background, WithDownstreamStatus(http.StatusInternalServerError, rejected), pulse.OutcomeError, true},
		{background, WithDownstreamStatus(http.StatusFound, rejected), pulse.OutcomeError, true},
	}
	for i, tc := range cases {
		if outcome, recorded := pulseOutcome(tc.ctx, tc.e); outcome != tc.outcome || recorded != tc.recorded {
			t.Fatal(i, outcome, recorded)
		}
	}
	wrapped := WithDownstreamStatus(http.StatusBadRequest, rejected)
	if wrapped.Error() != rejected.Error() || !errors.Is(wrapped, rejected) || Code(wrapped) != "execution_failed" || AuditReason(wrapped) != ReasonDownstreamRejected {
		t.Fatal("status wrapper hides the executor error", wrapped)
	}
	if WithDownstreamStatus(http.StatusBadRequest, nil) != nil {
		t.Fatal("wrapped a nil error")
	}
	registry := pulseRegistry(t)
	c := pulseServer(t, registry, nil).Core
	for range 5 {
		c.recordPulse(cancelled, "worker", time.Now(), nil)
		c.recordPulse(background, "worker", time.Now(), wrapped)
	}
	if status := mustStatus(t, registry, "target:worker"); status.Samples != 0 || status.State != pulse.StateUnknown {
		t.Fatal("a caller could mark a shared target offline", status)
	}
}
