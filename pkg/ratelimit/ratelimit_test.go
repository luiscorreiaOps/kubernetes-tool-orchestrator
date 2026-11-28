package ratelimit

import (
	"math"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func TestTakeRefillsAndReportsWait(t *testing.T) {
	c := &clock{t: time.Unix(100, 0)}
	k := New(2, 4, 8, c.now)
	for range 4 {
		if wait := k.Take("a", 1); wait != 0 {
			t.Fatal("burst", wait)
		}
	}
	if wait := k.Take("a", 1); wait != 500*time.Millisecond {
		t.Fatal("empty bucket wait", wait)
	}
	if wait := k.Wait("a", 1); wait != 500*time.Millisecond {
		t.Fatal("wait without taking", wait)
	}
	if k.Take("b", 1) != 0 {
		t.Fatal("one key exhausted another")
	}
	c.t = c.t.Add(time.Second)
	if k.Take("a", 2) != 0 || k.Take("a", 1) == 0 {
		t.Fatal("refill")
	}
	if k.Wait("missing", 1) != 0 || k.Len() != 2 {
		t.Fatal("a check allocated a bucket", k.Len())
	}
	if k.Wait("missing", 5) != time.Duration(math.MaxInt64) || k.Take("a", 5) != time.Duration(math.MaxInt64) {
		t.Fatal("a request above the burst must never pass")
	}
	if New(0, 1, 1, nil).Wait("x", 2) != time.Duration(math.MaxInt64) {
		t.Fatal("zero rate")
	}
}

func TestEvictionKeepsTheMapBounded(t *testing.T) {
	c := &clock{t: time.Unix(100, 0)}
	k := New(1, 2, 2, c.now)
	k.Take("a", 2)
	k.Take("b", 1)
	k.Take("c", 1)
	if k.Len() != 2 || k.Wait("a", 1) == 0 {
		t.Fatal("the fullest bucket must go first, keeping the exhausted one", k.Len())
	}
	c.t = c.t.Add(10 * time.Second)
	k.Take("d", 1)
	if k.Len() != 1 {
		t.Fatal("idle buckets must be evicted", k.Len())
	}
	if New(1, 1, 0, nil).maxKeys != 1 {
		t.Fatal("minimum keys")
	}
}

func TestRetryAfterSecondsAndSemaphore(t *testing.T) {
	for wait, want := range map[time.Duration]int{0: 1, 100 * time.Millisecond: 1, 1500 * time.Millisecond: 2, 10 * time.Hour: 3600} {
		if got := RetryAfterSeconds(wait); got != want {
			t.Fatal(wait, got)
		}
	}
	s := make(Semaphore, 1)
	if !s.TryAcquire() || s.TryAcquire() {
		t.Fatal("semaphore")
	}
	s.Release()
	if !s.TryAcquire() {
		t.Fatal("release")
	}
}
