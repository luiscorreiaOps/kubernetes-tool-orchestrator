// Package ratelimit provides bounded token buckets keyed by a string, for
// per-actor, per-source, and global request limits.
package ratelimit

import (
	"math"
	"sync"
	"time"
)

// Keyed is a set of token buckets, one per key, with at most MaxKeys buckets.
// A missing key behaves as a full bucket, so checks never allocate. When the
// map is full, buckets that have refilled completely (idle keys) are evicted
// first, then the fullest one: a full bucket and a missing one are equivalent,
// so eviction forgets the least possible debt.
type Keyed struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	maxKeys int
	now     func() time.Time
	buckets map[string]*bucket
}

type bucket struct {
	tokens  float64
	updated time.Time
}

// New returns a limiter that refills rate tokens per second up to burst, for
// at most maxKeys keys. now defaults to time.Now.
func New(rate, burst float64, maxKeys int, now func() time.Time) *Keyed {
	if now == nil {
		now = time.Now
	}
	return &Keyed{rate: rate, burst: burst, maxKeys: max(maxKeys, 1), now: now, buckets: map[string]*bucket{}}
}

// Take removes n tokens from key's bucket. It returns 0 when they were taken,
// or how long the caller must wait before n tokens are available.
func (k *Keyed) Take(key string, n float64) time.Duration {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.now()
	b := k.buckets[key]
	if b == nil {
		if len(k.buckets) >= k.maxKeys {
			k.evict(now)
		}
		b = &bucket{tokens: k.burst, updated: now}
		k.buckets[key] = b
	}
	k.refill(b, now)
	if b.tokens < n {
		return k.wait(b.tokens, n)
	}
	b.tokens -= n
	return 0
}

// Wait reports how long until key's bucket holds n tokens, without taking any.
func (k *Keyed) Wait(key string, n float64) time.Duration {
	k.mu.Lock()
	defer k.mu.Unlock()
	b := k.buckets[key]
	if b == nil {
		return k.wait(k.burst, n)
	}
	k.refill(b, k.now())
	return k.wait(b.tokens, n)
}

// Len returns the number of tracked keys.
func (k *Keyed) Len() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.buckets)
}

func (k *Keyed) refill(b *bucket, now time.Time) {
	if elapsed := now.Sub(b.updated).Seconds(); elapsed > 0 {
		b.tokens = min(k.burst, b.tokens+elapsed*k.rate)
		b.updated = now
	}
}

func (k *Keyed) wait(tokens, n float64) time.Duration {
	if tokens >= n {
		return 0
	}
	if n > k.burst || k.rate <= 0 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(math.Ceil((n - tokens) / k.rate * float64(time.Second)))
}

func (k *Keyed) evict(now time.Time) {
	fullest, most := "", -1.0
	for key, b := range k.buckets {
		k.refill(b, now)
		if b.tokens >= k.burst {
			delete(k.buckets, key)
			continue
		}
		if b.tokens > most {
			fullest, most = key, b.tokens
		}
	}
	if len(k.buckets) >= k.maxKeys {
		delete(k.buckets, fullest)
	}
}

// RetryAfterSeconds converts a wait into a Retry-After value: whole seconds,
// rounded up, between 1 and 3600.
func RetryAfterSeconds(wait time.Duration) int {
	return int(min(max(math.Ceil(wait.Seconds()), 1), 3600))
}

// Semaphore bounds concurrent work without queueing.
type Semaphore chan struct{}

// TryAcquire takes a slot when one is free.
func (s Semaphore) TryAcquire() bool {
	select {
	case s <- struct{}{}:
		return true
	default:
		return false
	}
}

// Release returns a slot taken by TryAcquire.
func (s Semaphore) Release() { <-s }
