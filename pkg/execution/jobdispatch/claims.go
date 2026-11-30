// Package jobdispatch provides optional durable, one-time worker dispatch claims.
// It does not launch Jobs or authorize workers from model-supplied identity.
package jobdispatch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/inbox"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
)

const MaxRecords = 1024
const MaxActorRecords = 32
const MaxOperations = 32
const MaxRecordBytes = 8192
const MaxLifetimeSeconds = 120
const MetadataRetentionSeconds = 60

var ErrDenied = errors.New("job dispatch denied")
var ErrConflict = errors.New("job dispatch registration conflict")
var ErrClaimed = errors.New("job dispatch already claimed or uncertain")
var ErrCapacity = errors.New("job dispatch capacity reached")
var ErrUnavailable = errors.New("job dispatch journal unavailable")

// Claim states persisted in the journal.
const (
	statePending       = "pending"
	stateRunning       = "running"
	stateCompleted     = "completed"
	stateIndeterminate = "indeterminate"
)

var invocationPattern = regexp.MustCompile(`^([0-9]{1,12})\.([A-Za-z0-9_-]{22,64})$`)
var digestPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

type Specification struct {
	Subject         orchestrator.Subject `json:"subject"`
	InvocationID    string               `json:"invocation_id"`
	ToolID          string               `json:"tool_id"`
	ToolVersion     string               `json:"tool_version"`
	ArgumentsDigest string               `json:"arguments_digest"`
	ProfileRevision string               `json:"profile_revision"`
	JobUID          string               `json:"job_uid"`
	ExpiresAt       int64                `json:"expires_at"`
}

type Worker struct {
	Subject         orchestrator.Subject
	JobUID          string
	PodUID          string
	ProfileRevision string
	ArgumentsDigest string
}

// Authority must use the platform's verified identity and current policy. Attest
// must independently verify the Pod UID, controller Job UID, and execution scope.
// Never implement it as acceptance of labels, JSON ownership, or a shared token.
type Authority interface {
	Authorize(context.Context, Specification) error
	Attest(context.Context, Specification, Worker) error
}

type record struct {
	Specification Specification `json:"specification"`
	State         string        `json:"state"`
	PodUID        string        `json:"pod_uid,omitempty"`
	ResultDigest  string        `json:"result_digest,omitempty"`
}

type Coordinator struct {
	mu         sync.Mutex
	journal    inbox.Journal
	authority  Authority
	records    map[string]record
	operations chan struct{}
	clock      func() time.Time
	closed     bool
}

func New(journal inbox.Journal, authority Authority) (*Coordinator, error) {
	if journal == nil || authority == nil {
		return nil, ErrUnavailable
	}
	c := &Coordinator{journal: journal, authority: authority, records: map[string]record{}, operations: make(chan struct{}, MaxOperations), clock: time.Now}
	items, err := journal.Load(context.Background())
	if err != nil || len(items) > MaxRecords {
		return nil, ErrUnavailable
	}
	for _, item := range items {
		if err = c.restore(item); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// restore validates one journal item and restores it. A claim that was running
// when the coordinator stopped becomes indeterminate and is never re-granted.
func (c *Coordinator) restore(item inbox.Item) error {
	r, valid := decode(item.Body)
	clear(item.Body)
	if !valid || identifier(r.Specification) != item.ID || !validSpecification(r.Specification) || r.Specification.ExpiresAt > c.clock().Unix()+150 {
		return ErrUnavailable
	}
	if _, exists := c.records[item.ID]; exists || actorCount(c.records, r.Specification.Subject) >= MaxActorRecords {
		return ErrUnavailable
	}
	if r.State == stateRunning {
		r.State = stateIndeterminate
		return c.save(context.Background(), item.ID, r)
	}
	c.records[item.ID] = r
	return nil
}

func validSpecification(s Specification) bool {
	match := invocationPattern.FindStringSubmatch(s.InvocationID)
	if !s.Subject.Valid() || len(match) != 3 {
		return false
	}
	created, err := strconv.ParseInt(match[1], 10, 64)
	return err == nil && s.ExpiresAt > created && s.ExpiresAt <= created+MaxLifetimeSeconds &&
		digestPattern.MatchString(s.ArgumentsDigest) &&
		orchestrator.ValidText(s.ToolID, 128) && orchestrator.ValidText(s.ToolVersion, 128) &&
		orchestrator.ValidText(s.ProfileRevision, 128) && orchestrator.ValidText(s.JobUID, 128)
}

func identifier(s Specification) string {
	b, _ := json.Marshal(struct {
		Subject      orchestrator.Subject
		InvocationID string
	}{s.Subject, s.InvocationID})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func actorCount(records map[string]record, s orchestrator.Subject) int {
	count := 0
	for _, r := range records {
		if r.Specification.Subject.TenantID == s.TenantID && r.Specification.Subject.ActorID == s.ActorID {
			count++
		}
	}
	return count
}

func (c *Coordinator) enter(ctx context.Context) (func(), error) {
	if ctx.Err() != nil {
		return nil, ErrDenied
	}
	select {
	case c.operations <- struct{}{}:
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			<-c.operations
			return nil, ErrUnavailable
		}
		return func() { <-c.operations }, nil
	default:
		return nil, ErrCapacity
	}
}

func (c *Coordinator) Register(ctx context.Context, s Specification) (string, error) {
	release, err := c.enter(ctx)
	if err != nil {
		return "", err
	}
	defer release()
	now := c.clock().Unix()
	if !validSpecification(s) || s.ExpiresAt <= now || s.ExpiresAt > now+MaxLifetimeSeconds {
		return "", ErrDenied
	}
	created, _ := strconv.ParseInt(strings.SplitN(s.InvocationID, ".", 2)[0], 10, 64)
	if created > now+30 || c.authority.Authorize(ctx, s) != nil {
		return "", ErrDenied
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || ctx.Err() != nil || c.clock().Unix() >= s.ExpiresAt {
		return "", ErrUnavailable
	}
	id := identifier(s)
	if prior, exists := c.records[id]; exists {
		if prior.Specification != s {
			return "", ErrConflict
		}
		return id, nil
	}
	if len(c.records) >= MaxRecords || actorCount(c.records, s.Subject) >= MaxActorRecords {
		return "", ErrCapacity
	}
	return id, c.save(ctx, id, record{Specification: s, State: statePending})
}

func (c *Coordinator) authorized(ctx context.Context, id string, worker Worker) error {
	c.mu.Lock()
	r, exists := c.records[id]
	closed := c.closed
	c.mu.Unlock()
	if closed || !exists || worker.Subject != r.Specification.Subject || worker.JobUID != r.Specification.JobUID || worker.ProfileRevision != r.Specification.ProfileRevision || worker.ArgumentsDigest != r.Specification.ArgumentsDigest || !orchestrator.ValidText(worker.PodUID, 128) || c.clock().Unix() >= r.Specification.ExpiresAt {
		return ErrDenied
	}
	if c.authority.Authorize(ctx, r.Specification) != nil || c.authority.Attest(ctx, r.Specification, worker) != nil {
		return ErrDenied
	}
	return nil
}

// Claim grants dispatch exactly once at this coordinator boundary. Even a retry
// by the same Pod UID is denied. A lost successful response is not permission to
// execute again. A worker must never execute after any non-nil error.
func (c *Coordinator) Claim(ctx context.Context, id string, worker Worker) error {
	return c.transition(ctx, id, worker, "", false)
}

// Complete records only a digest, never output or secrets. It cannot resolve a
// recovered indeterminate effect; target reconciliation is a separate operation.
func (c *Coordinator) Complete(ctx context.Context, id string, worker Worker, resultDigest string) error {
	if !digestPattern.MatchString(resultDigest) {
		return ErrDenied
	}
	return c.transition(ctx, id, worker, resultDigest, true)
}

func (c *Coordinator) transition(ctx context.Context, id string, worker Worker, resultDigest string, complete bool) error {
	release, err := c.enter(ctx)
	if err != nil {
		return err
	}
	defer release()
	if c.authorized(ctx, id, worker) != nil {
		return ErrDenied
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	r, exists := c.records[id]
	if c.closed || !exists || ctx.Err() != nil || c.clock().Unix() >= r.Specification.ExpiresAt {
		return ErrDenied
	}
	if complete {
		if r.State == stateCompleted && r.PodUID == worker.PodUID && r.ResultDigest == resultDigest {
			return nil
		}
		if r.State != stateRunning || r.PodUID != worker.PodUID {
			return ErrClaimed
		}
		r.State, r.ResultDigest = stateCompleted, resultDigest
	} else {
		if r.State != statePending {
			return ErrClaimed
		}
		r.State, r.PodUID = stateRunning, worker.PodUID
	}
	return c.save(ctx, id, r)
}

func (c *Coordinator) save(ctx context.Context, id string, r record) error {
	body, _ := json.Marshal(r)
	if err := c.journal.Put(ctx, id, body); err != nil {
		// A failed fsync can still have published a running/completed record.
		// Never permit another attempt based on that uncertain outcome.
		r.State, r.ResultDigest = stateIndeterminate, ""
		c.records[id] = r
		return ErrUnavailable
	}
	c.records[id] = r
	return nil
}

// Prune removes only expired metadata after the additional retention window.
// Call it on a bounded platform maintenance schedule; no goroutine is spawned.
func (c *Coordinator) Prune(ctx context.Context) error {
	release, err := c.enter(ctx)
	if err != nil {
		return err
	}
	defer release()
	return c.prune(ctx)
}

func (c *Coordinator) prune(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrUnavailable
	}
	for id, r := range c.records {
		if c.clock().Unix() < r.Specification.ExpiresAt+MetadataRetentionSeconds {
			continue
		}
		if c.journal.Delete(ctx, id) != nil {
			return ErrUnavailable
		}
		delete(c.records, id)
	}
	return nil
}

func (c *Coordinator) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.journal.Close()
}

func decode(body []byte) (record, bool) {
	var r record
	if _, err := jsonlimit.Decode(body, jsonlimit.Limits{Bytes: MaxRecordBytes, Depth: 4, Nodes: 32, Collection: 16, NumberBytes: 20, Exponent: 0}); err != nil {
		return r, false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&r) != nil {
		return r, false
	}
	switch r.State {
	case statePending:
		return r, r.PodUID == "" && r.ResultDigest == ""
	case stateRunning:
		return r, orchestrator.ValidText(r.PodUID, 128) && r.ResultDigest == ""
	case stateIndeterminate:
		// Registration publication may fail before any Pod has been admitted.
		return r, (r.PodUID == "" || orchestrator.ValidText(r.PodUID, 128)) && r.ResultDigest == ""
	case stateCompleted:
		return r, orchestrator.ValidText(r.PodUID, 128) && digestPattern.MatchString(r.ResultDigest)
	default:
		return r, false
	}
}
