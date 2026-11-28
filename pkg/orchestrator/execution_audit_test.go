package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Marker strings that must never reach an audit event.
const (
	argumentMarker   = "argument-marker-7f3a"
	resultMarker     = "result-marker-91bc"
	credentialMarker = "credential-marker-c0de"
	downstreamMarker = "downstream-marker-5e11 https://private.example/path?token=x"
)

var auditMarkers = []string{argumentMarker, resultMarker, credentialMarker, "downstream-marker", "private.example", "token=x", "Bearer"}

// kindExecutor is an executor that also names its target kind.
type kindExecutor struct {
	executeFunc
	kind string
}

func (k kindExecutor) TargetKind(string) string { return k.kind }

func recordEvents(events *[]Event) Observer {
	return ObserverFunc(func(e Event) { *events = append(*events, e) })
}

func assertNoPayload(t *testing.T, events []Event) {
	t.Helper()
	for _, event := range events {
		encoded, _ := json.Marshal(event)
		for _, marker := range auditMarkers {
			if strings.Contains(string(encoded), marker) {
				t.Fatalf("audit event carries payload %q: %s", marker, encoded)
			}
		}
	}
}

func markerCall() Call {
	return Call{ToolID: call.ToolID, Version: call.Version, Arguments: json.RawMessage(`{"message":"` + argumentMarker + `"}`)}
}

func credentialRegistry() *fakeRegistry {
	return &fakeRegistry{definition: func(string) (Definition, error) { d := definition; d.SecretRef = "ref"; return d, nil }}
}

func credentialOption(o *Options) {
	o.Credentials = credentialsFunc(func(context.Context, Subject, string) (string, error) { return credentialMarker, nil })
}

func TestExecutionAuditSuccessFields(t *testing.T) {
	var events []Event
	result := `{"text":"` + resultMarker + `","echo":"` + credentialMarker + `"}`
	c := fixture(t, credentialRegistry(), func(o *Options) {
		credentialOption(o)
		o.Observer = recordEvents(&events)
		o.Executor = kindExecutor{executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			return json.RawMessage(result), nil
		}), "mcp"}
	})
	out, e := c.Execute(t.Context(), subject, markerCall())
	if e != nil || len(events) != 1 {
		t.Fatal(e, events)
	}
	event := events[0]
	if event.TargetKind != "mcp" || event.Target != "worker" || event.QueueMS == nil || event.ExecutionMS == nil || event.ResultBytes != len(out) || event.LargeResult || event.CacheHit || event.ErrorStage != "" || event.ErrorReason != "" {
		t.Fatalf("success fields %#v", event)
	}
	encoded, _ := json.Marshal(event)
	for _, field := range []string{`"target_kind":"mcp"`, `"target":"worker"`, `"queue_ms":`, `"execution_ms":`, `"result_bytes":`} {
		if !strings.Contains(string(encoded), field) {
			t.Fatal("missing field", field, string(encoded))
		}
	}
	for _, field := range []string{"error_stage", "error_reason", "large_result", "cache_hit"} {
		if strings.Contains(string(encoded), field) {
			t.Fatal("unexpected field", field, string(encoded))
		}
	}
	assertNoPayload(t, events)
}

func TestExecutionAuditOmitsUnknownTargetKind(t *testing.T) {
	var events []Event
	c := fixture(t, nil, func(o *Options) {
		o.Observer = recordEvents(&events)
		o.Executor = kindExecutor{executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			return json.RawMessage(`{}`), nil
		}), "https://private.example"}
	})
	if _, e := c.Execute(t.Context(), subject, call); e != nil || events[0].TargetKind != "" || events[0].Target != "worker" {
		t.Fatal(e, events)
	}
	assertNoPayload(t, events)
}

func TestExecutionAuditDownstreamReasons(t *testing.T) {
	cases := []struct {
		err          error
		code, reason string
	}{
		{DownstreamError(ReasonDownstreamRejected, downstreamMarker), "execution_failed", ReasonDownstreamRejected},
		{DownstreamError(ReasonResponseTooLarge, downstreamMarker), "execution_failed", ReasonResponseTooLarge},
		{DownstreamError(ReasonInvalidResult, downstreamMarker), "execution_failed", ReasonInvalidResult},
		{DownstreamError("unavailable", downstreamMarker), "execution_failed", "unavailable"},
		{DownstreamError(downstreamMarker, downstreamMarker), "execution_failed", "execution_failed"},
		{errors.New(downstreamMarker), "execution_failed", "execution_failed"},
		{&Error{Code: "timeout", Message: downstreamMarker}, "timeout", "timeout"},
		{&Error{Code: "overloaded", Message: downstreamMarker}, "overloaded", "overloaded"},
		{&Error{Code: "forbidden", Message: downstreamMarker}, "forbidden", "forbidden"},
		{&Error{Code: "unavailable", Message: downstreamMarker}, "unavailable", "unavailable"},
		{&Error{Code: "limit_exceeded", Message: downstreamMarker}, "limit_exceeded", "limit_exceeded"},
	}
	for _, test := range cases {
		var events []Event
		c := fixture(t, credentialRegistry(), func(o *Options) {
			credentialOption(o)
			o.Observer = recordEvents(&events)
			o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
				return nil, test.err
			})
		})
		_, e := c.Execute(t.Context(), subject, markerCall())
		event := events[0]
		if Code(e) != test.code || strings.Contains(e.Error(), "downstream-marker") || event.ErrorStage != StageDownstream || event.ErrorReason != test.reason || event.ExecutionMS == nil || event.ResultBytes != 0 {
			t.Fatalf("%v: %v %#v", test.err, e, event)
		}
		assertNoPayload(t, events)
	}
}

func TestExecutionAuditAdmissionFailures(t *testing.T) {
	var events []Event
	c := fixture(t, nil, func(o *Options) {
		o.Concurrency, o.QueueSize = 1, 1
		o.Observer = recordEvents(&events)
	})
	c.pending <- struct{}{}
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "overloaded" {
		t.Fatal(e)
	}
	<-c.pending
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := c.Execute(canceled, subject, call); Code(e) != "timeout" {
		t.Fatal(e)
	}
	queued, early := events[0], events[1]
	if queued.ErrorStage != StageAdmission || queued.ErrorReason != "overloaded" || queued.QueueMS == nil || queued.ExecutionMS != nil {
		t.Fatalf("queue failure %#v", queued)
	}
	if early.ErrorStage != StageAdmission || early.ErrorReason != "timeout" || early.QueueMS != nil || early.Target != "" {
		t.Fatalf("early failure %#v", early)
	}
}

func TestExecutionAuditErrorStages(t *testing.T) {
	want := map[string][2]string{
		"missing": {StageValidation, "invalid_arguments"}, "binding-error": {StageAuthorization, "forbidden"},
		"version": {StageAuthorization, "version_conflict"}, "invalid-schema": {StageValidation, "invalid_schema"},
		"secret-resolution-error": {StageCredential, "unavailable"}, "bad-output": {StageProtection, ReasonInvalidResult},
		"large-output": {StageProtection, ReasonResponseTooLarge}, "timeout": {StageDownstream, "timeout"},
	}
	for name, expected := range want {
		r := credentialRegistry()
		in := markerCall()
		var events []Event
		c := fixture(t, r, func(o *Options) {
			credentialOption(o)
			o.Observer = recordEvents(&events)
			stageSetup(name)(r, o, &in)
		})
		if _, e := c.Execute(t.Context(), subject, in); e == nil || events[0].ErrorStage != expected[0] || events[0].ErrorReason != expected[1] {
			t.Fatalf("%s: %v %#v", name, e, events)
		}
		assertNoPayload(t, events)
	}
}

// stageSetup returns the failure injected for one named stage case.
func stageSetup(name string) func(*fakeRegistry, *Options, *Call) {
	respond := func(o *Options, value string, err error) {
		o.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
			if err != nil {
				<-ctx.Done()
				return nil, err
			}
			return json.RawMessage(value), nil
		})
	}
	return func(r *fakeRegistry, o *Options, c *Call) {
		switch name {
		case "missing":
			c.ToolID = ""
		case "binding-error":
			r.bindings = func() (AgentBindings, error) { return AgentBindings{}, errors.New(downstreamMarker) }
		case "version":
			c.Version = "2"
		case "invalid-schema":
			r.definition = func(string) (Definition, error) { d := definition; d.Schema = nil; return d, nil }
		case "secret-resolution-error":
			o.Credentials = credentialsFunc(func(context.Context, Subject, string) (string, error) { return "", errors.New(credentialMarker) })
		case "bad-output":
			respond(o, `{"`+resultMarker, nil)
		case "large-output":
			respond(o, `{"text":"`+strings.Repeat(resultMarker, (1<<20)/len(resultMarker)+1)+`"}`, nil)
		case "timeout":
			o.Timeout = 50 * time.Millisecond
			respond(o, "", errors.New(downstreamMarker))
		}
	}
}

func TestExecutionAuditCacheHit(t *testing.T) {
	var events []Event
	c, _ := cachedCore(t, func(o *Options) { o.Observer = recordEvents(&events) })
	for range 2 {
		if _, e := c.Execute(t.Context(), subject, call); e != nil {
			t.Fatal(e)
		}
	}
	miss, hit := events[0], events[1]
	if miss.CacheHit || miss.ExecutionMS == nil || hit.TargetKind != TargetKindCache || !hit.CacheHit || hit.ExecutionMS != nil || hit.ResultBytes != len(`{"public":"documentation"}`) {
		t.Fatalf("cache audit %#v %#v", miss, hit)
	}
}

func TestExecutionAuditCacheFailures(t *testing.T) {
	var events []Event
	checks := atomic.Int32{}
	c, _ := cachedCore(t, func(o *Options) {
		o.Observer = recordEvents(&events)
		// The third check is the recheck before the first cache hit.
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error {
			if checks.Add(1) == 3 {
				return errors.New("denied")
			}
			return nil
		})
	})
	if _, e := c.Execute(t.Context(), subject, call); e != nil {
		t.Fatal(e)
	}
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	c.cache.mu.Lock()
	for key, entry := range c.cache.entries {
		entry.value = json.RawMessage(`{"` + resultMarker)
		c.cache.entries[key] = entry
	}
	c.cache.mu.Unlock()
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "execution_failed" {
		t.Fatal(e)
	}
	if events[1].ErrorStage != StageCache || events[1].ErrorReason != "forbidden" {
		t.Fatalf("cache recheck %#v", events[1])
	}
	if events[2].ErrorStage != StageProtection || events[2].ErrorReason != ReasonInvalidResult || !events[2].CacheHit {
		t.Fatalf("cache protection %#v", events[2])
	}
	assertNoPayload(t, events)
}

func TestExecutionAuditLargeResult(t *testing.T) {
	var events []Event
	result := `{"text":"` + strings.Repeat(resultMarker+" ", 400) + `"}`
	c := largeCore(t, output(result), func(o *Options) { o.Observer = recordEvents(&events) })
	out, e := c.Execute(t.Context(), subject, markerCall())
	if e != nil {
		t.Fatal(e)
	}
	envelope := parseEnvelope(t, out)
	if !events[0].LargeResult || events[0].ResultBytes != envelope.LargeResult.TotalBytes || events[0].ResultBytes == len(out) {
		t.Fatalf("large result audit %#v", events[0])
	}
	assertNoPayload(t, events)
}

func TestAuditReasonIsControlled(t *testing.T) {
	cases := map[error]string{
		errors.New(downstreamMarker):                      "internal",
		&Error{Code: downstreamMarker}:                    "internal",
		&Error{Code: "forbidden", Reason: "unknown-text"}: "forbidden",
		DownstreamError(ReasonInvalidResult, "x"):         ReasonInvalidResult,
	}
	for err, want := range cases {
		if got := AuditReason(err); got != want {
			t.Fatal(err, got, want)
		}
	}
	if staged(context.Background(), StageCache, nil) != nil || traceOf(context.Background()).stage != "" {
		t.Fatal("detached trace leaked state")
	}
}

func lockedEvents(lock *sync.Mutex, events *[]Event) Observer {
	return ObserverFunc(func(e Event) { lock.Lock(); defer lock.Unlock(); *events = append(*events, e) })
}

func TestBatchAndPlanAuditCarryReportFields(t *testing.T) {
	var lock sync.Mutex
	var events []Event
	c := taskCore(t, func(o *Options) {
		o.Observer = lockedEvents(&lock, &events)
		o.Executor = kindExecutor{executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			return json.RawMessage(`{"text":"` + resultMarker + `"}`), nil
		}), "http"}
	})
	unbound := markerCall()
	unbound.ToolID = "other"
	batch := []BatchCall{{CallID: "a", Call: markerCall()}, {CallID: "b", Call: unbound}}
	if _, e := c.ExecuteBatch(t.Context(), subject, batch); e != nil {
		t.Fatal(e)
	}
	plan := TaskPlan{Nodes: []PlanNode{{ID: "n", AgentID: "child", ToolIDs: []string{call.ToolID}, TimeoutMS: 1000, Calls: []BatchCall{{CallID: "c", Call: markerCall()}}}}}
	results, e := c.ExecutePlan(t.Context(), subject, plan, taskPolicy())
	if e != nil || results[0].Error != nil {
		t.Fatal(e, results)
	}
	ok, failed := 0, 0
	for _, event := range events {
		switch {
		case event.ErrorStage == StageAuthorization && event.ErrorReason == "forbidden" && event.Target == "":
			failed++
		case event.ErrorStage == "" && event.TargetKind == "http" && event.Target == "worker" && event.ResultBytes > 0 && event.QueueMS != nil && event.ExecutionMS != nil:
			ok++
		}
	}
	planned := events[len(events)-1]
	if ok != 2 || failed != 1 || planned.TaskID != results[0].TaskID || planned.ParentTaskID == "" {
		t.Fatalf("batch/plan audit %#v", events)
	}
	assertNoPayload(t, events)
}
