package pulse

import (
	"testing"
	"time"
)

func histogram(at map[int]int) []int {
	buckets := make([]int, len(LatencyBuckets)+1)
	for index, count := range at {
		buckets[index] = count
	}
	return buckets
}

func TestMergedPercentilesComeFromAllSamples(t *testing.T) {
	// 99 fast samples on one replica, one slow sample on the other: the merged
	// p95 is fast, not the slow replica's own p95.
	fast := Status{Samples: 99, P50MS: 20, P95MS: 25, LatencyBuckets: histogram(map[int]int{1: 99})}
	slow := Status{Samples: 1, P50MS: 9000, P95MS: 9000, LatencyBuckets: histogram(map[int]int{9: 1})}
	merged := mergeStatus(fast, slow)
	if merged.P95MS != 25 || merged.P50MS != 25 || merged.LatencyBuckets[1] != 99 || merged.LatencyBuckets[9] != 1 {
		t.Fatal(merged.P50MS, merged.P95MS, merged.LatencyBuckets)
	}
	legacy := mergeStatus(fast, Status{Samples: 1, P95MS: 9000})
	if legacy.P95MS != 9000 || legacy.LatencyBuckets != nil {
		t.Fatal("peer without a histogram must fall back to the worst value", legacy.P95MS)
	}
}

func TestBucketPercentileAndPeerValidation(t *testing.T) {
	if bucketPercentile(histogram(nil), 95) != 0 {
		t.Fatal("empty histogram")
	}
	if got := bucketPercentile(histogram(map[int]int{len(LatencyBuckets): 3}), 95); got != LatencyBuckets[len(LatencyBuckets)-1] {
		t.Fatal(got)
	}
	if bucketOf(time.Hour) != len(LatencyBuckets) || bucketOf(time.Millisecond) != 0 {
		t.Fatal("bucket bounds")
	}
	r, _, _ := stateRegistry(t)
	r.RecordTarget("api", OutcomeOK, 30*time.Millisecond)
	own := stateOf(t, r, "target:api")
	if own.LatencyBuckets[2] != 1 {
		t.Fatal(own.LatencyBuckets)
	}
	for _, bad := range [][]int{{1, 2}, histogram(map[int]int{0: -1}), histogram(map[int]int{0: MaxSamples + 1})} {
		if peer := r.peerStatus(own, Status{LatencyBuckets: bad}); peer.LatencyBuckets != nil {
			t.Fatal("invalid peer histogram accepted", bad)
		}
	}
	if peer := r.peerStatus(own, Status{LatencyBuckets: histogram(map[int]int{3: 2})}); peer.LatencyBuckets[3] != 2 {
		t.Fatal("valid peer histogram dropped")
	}
}
