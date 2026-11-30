package inbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const MaxActorRecords = 128
const MaxActorPending = 8

// Receipt states persisted in the journal and exposed to clients.
const (
	statePending       = "pending"
	stateLeased        = "leased"
	stateRunning       = "running"
	stateCompleted     = "completed"
	stateRejected      = "rejected"
	stateIndeterminate = "indeterminate"
	stateExpired       = "expired"
)

const (
	codeOverloaded             = "overloaded"
	codeReceiptExpired         = "receipt_expired"
	codeDispatchOutcomeUnknown = "dispatch_outcome_unknown"
	invocationsPath            = "/v1/invocations"
	invocationsPrefix          = invocationsPath + "/"
)

type Config struct {
	Directory        string `json:"directory"`
	KeyFile          string `json:"key_file"`
	Capacity         int    `json:"capacity"`
	RetentionSeconds int    `json:"retention_seconds"`
}

type Record struct {
	ID           string               `json:"id"`
	Subject      orchestrator.Subject `json:"subject"`
	Call         orchestrator.Call    `json:"call"`
	Hash         string               `json:"hash"`
	State        string               `json:"state"`
	Expires      time.Time            `json:"expires_at"`
	InvocationID string               `json:"invocation_id,omitempty"`
	Result       json.RawMessage      `json:"result,omitempty"`
	ErrorCode    string               `json:"error_code,omitempty"`
}

type Receipt struct {
	ID           string          `json:"id"`
	State        string          `json:"state"`
	Expires      time.Time       `json:"expires_at"`
	InvocationID string          `json:"invocation_id,omitempty"`
	Result       json.RawMessage `json:"result,omitempty"`
	ErrorCode    string          `json:"error_code,omitempty"`
}

type Service struct {
	mu            sync.Mutex
	journal       Journal
	core          *orchestrator.Core
	config        Config
	records       map[string]Record
	costs         map[string]int
	reservedBytes int
	clock         func() time.Time
	closed        bool
	metrics       serviceMetrics
}

func New(core *orchestrator.Core, journal Journal, config Config) (*Service, error) {
	if core == nil || journal == nil || config.Capacity < 1 || config.Capacity > MaxRecords || config.RetentionSeconds < 10 || config.RetentionSeconds > 3600 {
		return nil, fmt.Errorf("invalid bounded inbox configuration")
	}
	s := &Service{core: core, journal: journal, config: config, records: map[string]Record{}, costs: map[string]int{}, clock: time.Now}
	items, e := journal.Load(context.Background())
	if e != nil || len(items) > config.Capacity {
		return nil, fmt.Errorf("inbox recovery failed")
	}
	for _, item := range items {
		if e = s.recoverItem(item); e != nil {
			return nil, e
		}
		clear(item.Body)
	}
	s.metrics.reservedBytes.Store(int64(s.reservedBytes))
	return s, nil
}

// recoverItem validates one journal item and restores it. Records that were
// leased are requeued; records that were running become indeterminate.
func (s *Service) recoverItem(item Item) error {
	var record Record
	if !decodeRecord(item.Body, &record) || record.ID != item.ID || !validRecord(record) {
		return fmt.Errorf("inbox recovery integrity failed")
	}
	if record.Expires.After(s.clock().Add(3630 * time.Second)) {
		return fmt.Errorf("inbox receipt lifetime exceeds ceiling")
	}
	if _, exists := s.records[record.ID]; exists {
		return fmt.Errorf("duplicate recovered receipt")
	}
	switch record.State {
	case stateLeased:
		record.State = statePending
		return s.save(context.Background(), record)
	case stateRunning:
		record.State, record.ErrorCode = stateIndeterminate, codeDispatchOutcomeUnknown
		return s.save(context.Background(), record)
	}
	cost := recordCost(record, len(item.Body))
	if s.reservedBytes+cost > MaxJournalBytes {
		return fmt.Errorf("recovered inbox exceeds completion budget")
	}
	s.trackRecord(record)
	s.costs[record.ID] = cost
	s.reservedBytes += cost
	return nil
}

func decodeRecord(body []byte, value any) bool {
	_, e := jsonlimit.Decode(body, jsonlimit.Limits{Bytes: MaxRecordBytes, Depth: 40, Nodes: 16384, Collection: 512, NumberBytes: 128, Exponent: 1024})
	if e != nil {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	return decoder.Decode(value) == nil
}

func validRecord(r Record) bool {
	if !receiptID.MatchString(r.ID) || !receiptID.MatchString(r.Hash) || !r.Subject.Valid() || r.Expires.IsZero() || !orchestrator.ValidText(r.Call.ToolID, orchestrator.MaxIdentifierBytes) || !orchestrator.ValidText(r.Call.Version, orchestrator.MaxVersionBytes) || len(r.Call.Arguments) > orchestrator.MaxArgumentBytes || len(r.Result) > orchestrator.MaxResultBytes || len(r.InvocationID) > 128 || len(r.ErrorCode) > 64 {
		return false
	}
	if r.State != stateExpired && (len(r.Call.Arguments) == 0 || r.Hash != callHash(r.Call)) {
		return false
	}
	switch r.State {
	case statePending, stateLeased, stateRunning, stateCompleted, stateRejected, stateIndeterminate, stateExpired:
		return true
	}
	return false
}

func (s *Service) save(ctx context.Context, record Record) error {
	body, encodingError := json.Marshal(record)
	defer clear(body)
	if encodingError != nil || len(body) > MaxRecordBytes {
		return fmt.Errorf("inbox record outside envelope")
	}
	cost := recordCost(record, len(body))
	if s.reservedBytes-s.costs[record.ID]+cost > MaxJournalBytes {
		s.metrics.capacityDenials.Add(1)
		return &orchestrator.Error{Code: codeOverloaded, Message: "inbox completion capacity reached"}
	}
	if s.journal.Put(ctx, record.ID, body) != nil {
		s.metrics.storageFailures.Add(1)
		return fmt.Errorf("inbox record could not be committed")
	}
	s.reservedBytes += cost - s.costs[record.ID]
	s.costs[record.ID] = cost
	s.trackRecord(record)
	s.metrics.reservedBytes.Store(int64(s.reservedBytes))
	return nil
}

func recordCost(record Record, encodedBytes int) int {
	cost := encodedBytes + 28 // AES-GCM nonce and authentication tag.
	if active(record.State) {
		cost += orchestrator.MaxResultBytes + 1024
	}
	return cost
}

func (s *Service) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	clear(s.records)
	clear(s.costs)
	s.reservedBytes = 0
	s.resetGauges()
	return s.journal.Close()
}

func (s *Service) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()
			_ = s.expire(ctx)
			s.mu.Unlock()
		}
	}
}

func (s *Service) expire(ctx context.Context) error {
	for id, record := range s.records {
		if s.clock().Before(record.Expires) {
			continue
		}
		if !s.clock().Before(record.Expires.Add(time.Minute)) {
			if e := s.journal.Delete(ctx, id); e != nil {
				s.metrics.storageFailures.Add(1)
				return e
			}
			delete(s.records, id)
			s.adjustState(record.State, -1)
			s.metrics.retainedRecords.Add(-1)
			s.reservedBytes -= s.costs[id]
			s.metrics.reservedBytes.Store(int64(s.reservedBytes))
			delete(s.costs, id)
		} else if record.State != stateExpired {
			record.State, record.ErrorCode = stateExpired, codeReceiptExpired
			record.Call.Arguments, record.Result = nil, nil
			if e := s.save(ctx, record); e != nil {
				return e
			}
		}
	}
	return nil
}

var keySuffix = regexp.MustCompile(`^[A-Za-z0-9_-]{22,64}$`)

func (s *Service) key(subject orchestrator.Subject, key string) (string, time.Time, bool) {
	parts := strings.Split(key, ".")
	if len(parts) != 2 || len(parts[0]) > 12 || !keySuffix.MatchString(parts[1]) {
		return "", time.Time{}, false
	}
	seconds, e := strconv.ParseInt(parts[0], 10, 64)
	created := time.Unix(seconds, 0)
	expires := created.Add(time.Duration(s.config.RetentionSeconds) * time.Second)
	if e != nil || created.After(s.clock().Add(30*time.Second)) || !s.clock().Before(expires) {
		return "", time.Time{}, false
	}
	body, _ := json.Marshal(struct {
		Subject orchestrator.Subject
		Key     string
	}{subject, key})
	return fmt.Sprintf("%x", sha256.Sum256(body)), expires, true
}

func callHash(call orchestrator.Call) string {
	body, _ := json.Marshal(call)
	return fmt.Sprintf("%x", sha256.Sum256(body))
}

// canonicalCall also refuses get_vault secret handles: they are single-use,
// short-lived and bound to one dispatch, and must never be journaled.
func canonicalCall(call orchestrator.Call) (orchestrator.Call, bool) {
	if len(call.SecretHandles) > 0 || !orchestrator.ValidText(call.ToolID, orchestrator.MaxIdentifierBytes) || !orchestrator.ValidText(call.Version, orchestrator.MaxVersionBytes) {
		return call, false
	}
	value, e := jsonlimit.Decode(call.Arguments, jsonlimit.Limits{Bytes: orchestrator.MaxArgumentBytes, Depth: 32, Nodes: 4096, Collection: 512, NumberBytes: 128, Exponent: 1024})
	if e != nil {
		return call, false
	}
	call.Arguments, _ = json.Marshal(value)
	return call, true
}

func active(state string) bool {
	return state == statePending || state == stateLeased || state == stateRunning
}

func (s *Service) reserve(ctx context.Context, subject orchestrator.Subject, key string, call orchestrator.Call) (Record, int) {
	id, expires, valid := s.key(subject, key)
	if !valid {
		return Record{}, 400
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.expire(ctx) != nil {
		return Record{}, 503
	}
	if record, exists := s.records[id]; exists {
		if record.Subject != subject || record.Hash != callHash(call) {
			return Record{}, 409
		}
		return record, 200
	}
	count, pending := s.actorUsage(subject)
	if len(s.records) >= s.config.Capacity || count >= MaxActorRecords || pending >= MaxActorPending {
		s.metrics.capacityDenials.Add(1)
		return Record{}, 429
	}
	record := Record{ID: id, Subject: subject, Call: call, Hash: callHash(call), State: statePending, Expires: expires}
	if e := s.save(ctx, record); e != nil {
		if orchestrator.Code(e) == codeOverloaded {
			return Record{}, 429
		}
		return Record{}, 503
	}
	return record, 200
}

// actorUsage counts the retained and active records of the subject's actor.
// The caller holds the service lock.
func (s *Service) actorUsage(subject orchestrator.Subject) (count, pending int) {
	for _, record := range s.records {
		if record.Subject.TenantID != subject.TenantID || record.Subject.ActorID != subject.ActorID {
			continue
		}
		count++
		if active(record.State) {
			pending++
		}
	}
	return count, pending
}

func (s *Service) lookup(ctx context.Context, subject orchestrator.Subject, id string) (Record, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.expire(ctx) != nil {
		return Record{}, 503
	}
	record, exists := s.records[id]
	if !exists || record.Subject != subject {
		return Record{}, 404
	}
	return record, 200
}

func (s *Service) execute(ctx context.Context, record Record) (Record, int) {
	current, status, leased := s.lease(ctx, record)
	if !leased {
		return current, status
	}
	dispatched := false
	work, cancel := context.WithDeadline(ctx, current.Expires)
	defer cancel()
	output, e := s.core.ExecuteWithCheckpoint(work, current.Subject, current.Call, func(dispatch context.Context) error {
		if e := s.checkpoint(dispatch, &current); e != nil {
			return e
		}
		dispatched = true
		return nil
	})
	return s.finish(ctx, current, output, e, dispatched)
}

// lease authorizes the call and durably moves a pending record to leased.
// When leased is false, the returned record and status answer the request.
func (s *Service) lease(ctx context.Context, record Record) (Record, int, bool) {
	if record.State != statePending && record.State != stateCompleted {
		return record, receiptStatus(record), false
	}
	if e := s.core.CheckInvocation(ctx, record.Subject, record.Call); e != nil {
		return Record{}, 403, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists := s.records[record.ID]
	if s.closed || !exists {
		return Record{}, 503, false
	}
	if current.State != statePending {
		return current, receiptStatus(current), false
	}
	current.State = stateLeased
	if s.save(ctx, current) != nil {
		return Record{}, 503, false
	}
	return current, 0, true
}

// checkpoint durably records that the call is about to be dispatched.
func (s *Service) checkpoint(dispatch context.Context, current *Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || !s.clock().Before(current.Expires) {
		return fmt.Errorf("inbox closed or expired")
	}
	current.State, current.InvocationID = stateRunning, orchestrator.InvocationID(dispatch)
	return s.save(dispatch, *current)
}

// finish commits the outcome of an execution attempt.
func (s *Service) finish(ctx context.Context, current Record, output json.RawMessage, executionError error, dispatched bool) (Record, int) {
	finalize, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Record{}, 503
	}
	if _, exists := s.records[current.ID]; !exists {
		return Record{}, 410
	}
	current = s.settle(current, output, executionError, dispatched)
	if s.save(finalize, current) != nil {
		// The dispatch checkpoint is already durable. Do not expose a completed
		// result or leave clients believing the finished attempt is still running.
		current.State, current.Result, current.ErrorCode = stateIndeterminate, nil, "completion_commit_unavailable"
		s.trackRecord(current)
		return current, 503
	}
	return current, receiptStatus(current)
}

// settle derives the next record state from an execution attempt.
func (s *Service) settle(current Record, output json.RawMessage, executionError error, dispatched bool) Record {
	switch {
	case !s.clock().Before(current.Expires):
		current.State, current.ErrorCode = stateExpired, codeReceiptExpired
		current.Call.Arguments, current.Result = nil, nil
	case executionError == nil:
		current.State, current.Result, current.ErrorCode = stateCompleted, output, ""
	case dispatched:
		current.State, current.ErrorCode = stateIndeterminate, codeDispatchOutcomeUnknown
	default:
		current.ErrorCode = orchestrator.Code(executionError)
		current.State = stateRejected
		if retryable(current.ErrorCode) {
			current.State = statePending
		}
	}
	return current
}

func retryable(code string) bool {
	return code == codeOverloaded || code == "timeout" || code == "unavailable"
}

func receiptStatus(record Record) int {
	switch record.State {
	case statePending, stateLeased, stateRunning:
		return 202
	case stateIndeterminate, stateRejected:
		return 409
	case stateExpired:
		return 410
	}
	return 200
}

func reply(w http.ResponseWriter, status int, record Record) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if status == 202 || status == 429 {
		w.Header().Set("Retry-After", "1")
	}
	w.WriteHeader(status)
	if record.ID == "" {
		_ = json.NewEncoder(w).Encode(map[string]string{"code": "inbox_request_unavailable"})
	} else {
		_ = json.NewEncoder(w).Encode(Receipt{record.ID, record.State, record.Expires, record.InvocationID, record.Result, record.ErrorCode})
	}
}

func (s *Service) Handle(w http.ResponseWriter, r *http.Request, subject orchestrator.Subject) bool {
	if r.URL.Path != invocationsPath && !strings.HasPrefix(r.URL.Path, invocationsPrefix) {
		if r.URL.Path == "/v1/search" || r.URL.Path == "/v1/describe" || r.URL.Path == "/v1/groups" {
			return false
		}
		reply(w, 404, Record{})
		return true
	}
	if !subject.Valid() || r.URL.RawQuery != "" {
		reply(w, 400, Record{})
		return true
	}
	if r.URL.Path == invocationsPath && r.Method == "POST" {
		s.submit(w, r, subject)
	} else {
		s.receipt(w, r, subject)
	}
	return true
}

// submit admits a new invocation and executes it once reserved.
func (s *Service) submit(w http.ResponseWriter, r *http.Request, subject orchestrator.Subject) {
	body, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 80<<10))
	defer clear(body)
	var call orchestrator.Call
	if e != nil || !decodeRecord(body, &call) {
		reply(w, 400, Record{})
		return
	}
	call, valid := canonicalCall(call)
	if !valid {
		reply(w, 400, Record{})
		return
	}
	if s.core.CheckInvocation(r.Context(), subject, call) != nil {
		reply(w, 403, Record{})
		return
	}
	record, status := s.reserve(r.Context(), subject, r.Header.Get("Idempotency-Key"), call)
	if status == 200 {
		record, status = s.execute(r.Context(), record)
	}
	reply(w, status, record)
}

// receipt reads a receipt (GET) or resumes its execution (POST .../resume).
func (s *Service) receipt(w http.ResponseWriter, r *http.Request, subject orchestrator.Subject) {
	path := strings.TrimPrefix(r.URL.Path, invocationsPrefix)
	resume := strings.HasSuffix(path, "/resume")
	id := strings.TrimSuffix(path, "/resume")
	if !receiptID.MatchString(id) || (resume && r.Method != "POST") || (!resume && r.Method != "GET") {
		reply(w, 400, Record{})
		return
	}
	if resume && !emptyResumeBody(w, r) {
		reply(w, 400, Record{})
		return
	}
	record, status := s.lookup(r.Context(), subject, id)
	if status != 200 {
		reply(w, status, record)
		return
	}
	if resume {
		record, status = s.execute(r.Context(), record)
	} else if record.State == stateCompleted && s.core.CheckInvocation(r.Context(), subject, record.Call) != nil {
		record, status = Record{}, 403
	}
	reply(w, status, record)
}

// emptyResumeBody accepts an empty body or an empty JSON object.
func emptyResumeBody(w http.ResponseWriter, r *http.Request) bool {
	body, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 256))
	if e != nil {
		return false
	}
	trimmed := bytes.TrimSpace(body)
	return len(trimmed) == 0 || string(trimmed) == "{}"
}
