package adapters

import (
	"context"
	"testing"
	"time"
)

func TestDeadlinePassedBeforeTheContextTimerFires(t *testing.T) {
	if deadlinePassed(t.Context()) {
		t.Fatal("a live context without a deadline")
	}
	past, cancel := context.WithDeadline(context.WithoutCancel(t.Context()), time.Now().Add(time.Hour))
	defer cancel()
	if deadlinePassed(past) {
		t.Fatal("a future deadline")
	}
	expired := deadlineOnly{Context: t.Context(), deadline: time.Now().Add(-time.Millisecond)}
	if !deadlinePassed(expired) {
		t.Fatal("a passed deadline whose context is not yet done must count")
	}
	cancelled, stop := context.WithCancel(t.Context())
	stop()
	if !deadlinePassed(cancelled) {
		t.Fatal("a cancelled context")
	}
}

// deadlineOnly reports a deadline without being done, as a context does in
// the moment between its deadline and its timer firing.
type deadlineOnly struct {
	context.Context
	deadline time.Time
}

func (d deadlineOnly) Deadline() (time.Time, bool) { return d.deadline, true }
