package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRegistryEnvelopeRejections(t *testing.T) {
	r := &fakeRegistry{}
	c := fixture(t, r, nil)
	r.bindings = func() (AgentBindings, error) {
		return AgentBindings{Revision: "1", Tools: make([]Binding, MaxBindingsPerAgent+1)}, nil
	}
	if _, e := c.Index(t.Context(), subject); Code(e) != "limit_exceeded" {
		t.Fatal(e)
	}
	r.bindings = nil
	r.metadata = func() ([]Entry, error) { return make([]Entry, MaxBindingsPerAgent+1), nil }
	if _, e := c.Index(t.Context(), subject); Code(e) != "limit_exceeded" {
		t.Fatal(e)
	}
	r.metadata = func() ([]Entry, error) { return []Entry{{}}, nil }
	if _, e := c.Index(t.Context(), subject); Code(e) != "limit_exceeded" {
		t.Fatal(e)
	}
	r.metadata = nil
	r.definition = func(string) (Definition, error) { d := definition; d.Schema = json.RawMessage(`{}`); return d, nil }
	if _, e := c.Search(t.Context(), subject, "echo", 1); Code(e) != "invalid_schema" {
		t.Fatal(e)
	}
}

func TestDiscoveryResponseBudget(t *testing.T) {
	entries := []Entry{}
	bindings := []Binding{}
	for i := 0; i < 5; i++ {
		id := fmt.Sprint("id-", i)
		entries = append(entries, Entry{id, "echo", "Echo text", "1"})
		bindings = append(bindings, Binding{id, "echo"})
	}
	r := &fakeRegistry{metadata: func() ([]Entry, error) { return entries, nil }, bindings: func() (AgentBindings, error) { return AgentBindings{"1", bindings}, nil }}
	r.definition = func(id string) (Definition, error) {
		d := definition
		d.ID = id
		d.Schema = json.RawMessage(`{"type":"object","description":"` + strings.Repeat("x", 15500) + `"}`)
		return d, nil
	}
	c := fixture(t, r, nil)
	out, e := c.Search(t.Context(), subject, "echo", 5)
	if e != nil || len(out) != 3 {
		t.Fatal(len(out), e)
	}
	b, _ := json.Marshal(map[string]any{"tools": out})
	if len(b) > MaxSearchBytes {
		t.Fatal("response budget exceeded")
	}
}

func TestResultDepthAndRedactionExpansionAreBounded(t *testing.T) {
	for _, value := range []string{strings.Repeat("[", 40) + "0" + strings.Repeat("]", 40), `"` + strings.Repeat("a@b.co ", 8000) + `"`} {
		c := fixture(t, nil, func(o *Options) {
			o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
				return json.RawMessage(value), nil
			})
		})
		if _, e := c.Execute(t.Context(), subject, call); Code(e) != "execution_failed" {
			t.Fatal("unsafe output accepted", e)
		}
	}
}

func TestStructureEnvelopes(t *testing.T) {
	collection := map[string]any{}
	for i := 0; i < 513; i++ {
		collection[fmt.Sprint(i)] = nil
	}
	for _, value := range []any{collection, make([]any, 513)} {
		count := 0
		if boundedJSON(value, 0, &count, false) {
			t.Fatal("unbounded collection accepted")
		}
	}
	count := 4096
	if boundedJSON(nil, 0, &count, false) {
		t.Fatal("node limit ignored")
	}
	count = 0
	if boundedJSON(nil, 33, &count, false) {
		t.Fatal("depth limit ignored")
	}
	count = 0
	if boundedJSON([]any{map[string]any{"$dynamicRef": "https://forbidden.test"}}, 0, &count, true) {
		t.Fatal("dynamic reference accepted")
	}
}

func TestHTTPConcurrencyAndTelemetryBoundary(t *testing.T) {
	s, _ := serverFixture(t)
	s.once.Do(s.initialize)
	for i := 0; i < MaxHTTPRequests; i++ {
		s.requests <- struct{}{}
	}
	if w := request(s, "GET", "/v1/catalog", ""); w.Code != 429 {
		t.Fatal(w.Code)
	}
	for i := 0; i < MaxHTTPRequests; i++ {
		<-s.requests
	}
	r := httptest.NewRequest("GET", "/v1/catalog", nil)
	r.Header.Set("Authorization", strings.Repeat("x", MaxRuntimeAuthorizationBytes+1))
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != 401 {
		t.Fatal(w.Code)
	}
	s.MetricsToken = func() string { return strings.Repeat("t", 24) }
	r = httptest.NewRequest("GET", "/metrics", nil)
	r.Header.Set("Authorization", "Bearer "+strings.Repeat("t", 24))
	w = httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "tool_orchestrator_execution_duration_seconds_bucket") {
		t.Fatal(w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), subject.ActorID) {
		t.Fatal("identity entered metric labels")
	}
	if outcomeIndex("unknown") != outcomeIndex("internal") {
		t.Fatal("unbounded outcome label")
	}
	w = httptest.NewRecorder()
	respondError(w, fail("limit_exceeded", "bounded"))
	if w.Code != 413 {
		t.Fatal(w.Code)
	}
}

func TestConfiguredLimitsCannotExpandEnvelope(t *testing.T) {
	for _, change := range []func(*Options){
		func(o *Options) { o.Concurrency = 65; o.QueueSize = 65 },
		func(o *Options) { o.QueueSize = 257 },
		func(o *Options) { o.Timeout = 121 * time.Second },
		func(o *Options) { o.QueueTimeout = 3 * time.Second },
	} {
		core := fixture(t, &fakeRegistry{}, nil)
		options := core.options
		change(&options)
		if _, e := New(options); e == nil {
			t.Fatal("unsupported envelope accepted")
		}
	}
}
