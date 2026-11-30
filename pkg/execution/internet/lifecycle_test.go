package internet

import (
	"context"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"testing"
	"time"
)

type blockingPolicy struct {
	started chan struct{}
	release chan struct{}
	chain   []ScopedPolicy
}

func (p *blockingPolicy) ResolveInternetPolicy(context.Context, orchestrator.Subject) ([]ScopedPolicy, error) {
	close(p.started)
	<-p.release
	return p.chain, nil
}

func TestCloseDoesNotWipeAnActiveCallsKeyOrWaitIndefinitely(t *testing.T) {
	x, source, _ := newFixture(t)
	policy := &blockingPolicy{started: make(chan struct{}), release: make(chan struct{}), chain: source.chain}
	x.source = policy
	result := make(chan error, 1)
	go func() {
		_, e := x.Execute(t.Context(), testSubject(), testDefinition("web_search"), []byte(`{"query":"docs"}`), "")
		result <- e
	}()
	<-policy.started
	start := time.Now()
	x.Close()
	if time.Since(start) > time.Second {
		t.Fatal("close blocked on an integration")
	}
	x.lifecycle.Lock()
	retained := len(x.key) > 0
	x.lifecycle.Unlock()
	if !retained {
		t.Fatal("active signing key wiped concurrently")
	}
	if _, e := x.Execute(t.Context(), testSubject(), testDefinition("web_search"), []byte(`{"query":"docs"}`), ""); orchestrator.Code(e) != "unavailable" {
		t.Fatal("closed worker accepted new work", e)
	}
	close(policy.release)
	t.Log("active call finished:", <-result)
	x.lifecycle.Lock()
	retained = len(x.key) > 0
	active := x.active
	x.lifecycle.Unlock()
	if retained || active != 0 {
		t.Fatal("closed worker retained completed execution state")
	}
}

func TestIdleRateStateExpiresWithoutRetainingRawIdentity(t *testing.T) {
	x, source, _ := newFixture(t)
	if e := x.reserveRequest(source.chain); e != nil {
		t.Fatal(e)
	}
	x.mu.Lock()
	for key, bucket := range x.rates {
		if len(key) != 64 {
			t.Error("raw identity retained")
		}
		bucket.expires = time.Now().Add(-time.Second)
		x.rates[key] = bucket
	}
	x.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { x.Run(ctx); close(done) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		x.mu.Lock()
		count := len(x.rates)
		x.mu.Unlock()
		if count == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("idle actor state retained after expiry")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
}
