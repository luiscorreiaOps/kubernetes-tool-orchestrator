package orchestrator

import "sync"

// actorKey identifies the user whose calls share one per-replica admission
// share. Product agents, sessions, batches, and delegated tasks of the same
// tenant actor all count against the same key.
type actorKey struct{ tenant, actor string }

type actorGate struct {
	running chan struct{}
	refs    int
}

// actorAdmission is an in-process fairness bound, not a distributed quota. An
// entry exists only while the actor holds a core queue reservation, so the map
// never exceeds the configured queue size and entries are freed at zero.
type actorAdmission struct {
	mu       sync.Mutex
	running  int
	admitted int
	gates    map[actorKey]*actorGate
}

func newActorAdmission(running, admitted int) *actorAdmission {
	return &actorAdmission{running: running, admitted: admitted, gates: map[actorKey]*actorGate{}}
}

// join reserves one admitted entry for the actor. It fails when the actor
// already holds its share of admitted (queued plus running) core work.
func (a *actorAdmission) join(key actorKey) (*actorGate, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	gate := a.gates[key]
	if gate == nil {
		gate = &actorGate{running: make(chan struct{}, a.running)}
		a.gates[key] = gate
	}
	if gate.refs >= a.admitted {
		return nil, false
	}
	gate.refs++
	return gate, true
}

func (a *actorAdmission) leave(key actorKey, gate *actorGate) {
	a.mu.Lock()
	defer a.mu.Unlock()
	gate.refs--
	if gate.refs == 0 {
		delete(a.gates, key)
	}
}

func (a *actorAdmission) size() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.gates)
}
