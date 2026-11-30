package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

var subject = Subject{"tenant-a", "user-a", "product-a", "chat-a"}
var definition = Definition{Entry: Entry{"id-a", "echo", "Echo a message", "1"}, Schema: json.RawMessage(`{"type":"object","properties":{"message":{"type":"string"}},"required":["message"],"additionalProperties":false}`), Target: "worker", RemoteName: "echo", Effect: "read"}
var call = Call{ToolID: "id-a", Version: "1", Arguments: json.RawMessage(`{"message":"hello"}`)}

type fakeRegistry struct {
	bindings   func() (AgentBindings, error)
	metadata   func() ([]Entry, error)
	definition func(string) (Definition, error)
}

func (r *fakeRegistry) Bindings(context.Context, Subject) (AgentBindings, error) {
	if r.bindings != nil {
		return r.bindings()
	}
	return AgentBindings{"1", []Binding{{"id-a", "echo"}}}, nil
}
func (r *fakeRegistry) Metadata(context.Context, Subject, []string) ([]Entry, error) {
	if r.metadata != nil {
		return r.metadata()
	}
	return []Entry{definition.Entry}, nil
}
func (r *fakeRegistry) Definition(_ context.Context, _ Subject, id string) (Definition, error) {
	if r.definition != nil {
		return r.definition(id)
	}
	return definition, nil
}

type executeFunc func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error)

func (f executeFunc) Execute(c context.Context, s Subject, d Definition, a json.RawMessage, k string) (json.RawMessage, error) {
	return f(c, s, d, a, k)
}

type credentialsFunc func(context.Context, Subject, string) (string, error)

func (f credentialsFunc) ResolveTool(c context.Context, s Subject, d Definition) (string, error) {
	return f(c, s, d.SecretRef)
}
func fixture(t *testing.T, r *fakeRegistry, change func(*Options)) *Core {
	t.Helper()
	if r == nil {
		r = &fakeRegistry{}
	}
	o := Options{Registry: r, Executor: executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	})}
	if change != nil {
		change(&o)
	}
	c, e := New(o)
	if e != nil {
		t.Fatal(e)
	}
	return c
}
func TestOptionsAndErrors(t *testing.T) {
	if _, e := New(Options{}); e == nil {
		t.Fatal("missing dependencies")
	}
	c := fixture(t, nil, nil)
	if c.options.Timeout != 5*time.Second || c.options.Concurrency != 8 || c.options.QueueSize != 64 {
		t.Fatal("defaults")
	}
	if _, e := New(Options{Registry: &fakeRegistry{}, Executor: c.options.Executor, Concurrency: 2, QueueSize: 1}); e == nil {
		t.Fatal("unsafe limits")
	}
	if Code(errors.New("raw")) != "internal" || Code(fail("test", "safe")) != "test" || fail("test", "safe").Error() != "safe" {
		t.Fatal("error contract")
	}
}
func TestDiscoveryIsLazyAndScoped(t *testing.T) {
	r := &fakeRegistry{}
	loads := 0
	r.definition = func(string) (Definition, error) { loads++; return definition, nil }
	c := fixture(t, r, nil)
	if _, e := c.Index(t.Context(), subject); e != nil || loads != 0 {
		t.Fatal("index loaded schemas")
	}
	found, e := c.Search(t.Context(), subject, "echo", 1)
	if e != nil || len(found) != 1 || loads != 1 {
		t.Fatal(found, e, loads)
	}
	b, _ := json.Marshal(found)
	if strings.Contains(string(b), "worker") || strings.Contains(string(b), "secret_ref") {
		t.Fatal("execution metadata leaked")
	}
	found, e = c.Search(t.Context(), subject, "nonexistent", 5)
	if e != nil || len(found) != 0 {
		t.Fatal(found, e)
	}
	for _, q := range []string{"", " ", strings.Repeat("x", 1025)} {
		if _, e = c.Search(t.Context(), subject, q, 1); Code(e) != "invalid_arguments" {
			t.Fatal(e)
		}
	}
	for _, limit := range []int{0, 6} {
		if _, e = c.Search(t.Context(), subject, "echo", limit); Code(e) != "invalid_arguments" {
			t.Fatal(e)
		}
	}
	if _, e = c.Index(t.Context(), Subject{}); Code(e) != "unauthorized" {
		t.Fatal(e)
	}
}
func TestDiscoveryDependencyFailures(t *testing.T) {
	r := &fakeRegistry{}
	c := fixture(t, r, nil)
	var e error
	r.bindings = func() (AgentBindings, error) { return AgentBindings{}, errors.New("private") }
	if _, e = c.Index(t.Context(), subject); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	if _, e = c.Search(t.Context(), subject, "echo", 1); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	r.bindings = nil
	r.metadata = func() ([]Entry, error) { return nil, errors.New("private") }
	if _, e = c.Index(t.Context(), subject); Code(e) != "unavailable" {
		t.Fatal(e)
	}
	r.metadata = nil
	r.definition = func(string) (Definition, error) { return Definition{}, errors.New("private") }
	if _, e = c.Search(t.Context(), subject, "echo", 1); Code(e) != "unavailable" {
		t.Fatal(e)
	}
	r.definition = func(string) (Definition, error) { d := definition; d.Version = "2"; return d, nil }
	if _, e = c.Search(t.Context(), subject, "echo", 1); Code(e) != "version_conflict" {
		t.Fatal(e)
	}
}
func TestSearchRankingAndFiltering(t *testing.T) {
	r := &fakeRegistry{bindings: func() (AgentBindings, error) {
		return AgentBindings{"1", []Binding{{"id-a", "echo"}, {"id-b", "echo"}, {"id-c", "echo"}}}, nil
	}, metadata: func() ([]Entry, error) {
		return []Entry{{"id-c", "echo", "echo", "1"}, {"unbound", "echo", "echo", "1"}, {"id-b", "echo", "echo", "1"}, {"id-a", "other", "echo", "1"}}, nil
	}, definition: func(id string) (Definition, error) { d := definition; d.ID = id; return d, nil }}
	c := fixture(t, r, nil)
	entries, e := c.Index(t.Context(), subject)
	if e != nil || len(entries) != 3 || entries[0].ID != "id-a" {
		t.Fatal(entries, e)
	}
	found, e := c.Search(t.Context(), subject, "echo", 2)
	if e != nil || len(found) != 2 || found[0].ID != "id-b" || found[1].ID != "id-c" {
		t.Fatal(found, e)
	}
}
func TestSchemaRestrictions(t *testing.T) {
	for _, schema := range []string{"", strings.Repeat("x", (128<<10)+1), "{", `false`, `{"type":"string"}`, `{"type":"object","properties":{"x":{"$ref":"file:///etc/passwd"}}}`, `{"type":"object","allOf":[{"$dynamicRef":"http://example.test"}]}`, `{"type":"object","properties":{"x":{"type":42}}}`} {
		if ValidateSchema(json.RawMessage(schema)) == nil {
			t.Fatal(schema)
		}
	}
	for _, schema := range []string{`{"type":"object"}`, `{"type":"object","required":["x"],"properties":{"x":{"enum":[1,"a",true,null]}}}`} {
		if e := ValidateSchema(json.RawMessage(schema)); e != nil {
			t.Fatal(e)
		}
	}
}
func TestExecuteErrorPaths(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*fakeRegistry, *Options, *Call)
		want  string
	}{
		{"missing", func(_ *fakeRegistry, _ *Options, c *Call) { c.ToolID = "" }, "invalid_arguments"},
		{"missing-version", func(_ *fakeRegistry, _ *Options, c *Call) { c.Version = "" }, "invalid_arguments"},
		{"oversized", func(_ *fakeRegistry, _ *Options, c *Call) {
			c.Arguments = json.RawMessage(strings.Repeat("x", (128<<10)+1))
		}, "invalid_arguments"},
		{"binding-error", func(r *fakeRegistry, _ *Options, _ *Call) {
			r.bindings = func() (AgentBindings, error) { return AgentBindings{}, errors.New("secret") }
		}, "forbidden"},
		{"unbound", func(_ *fakeRegistry, _ *Options, c *Call) { c.ToolID = "other" }, "forbidden"},
		{"definition-error", func(r *fakeRegistry, _ *Options, _ *Call) {
			r.definition = func(string) (Definition, error) { return Definition{}, errors.New("secret") }
		}, "forbidden"},
		{"version", func(_ *fakeRegistry, _ *Options, c *Call) { c.Version = "2" }, "version_conflict"},
		{"remote-binding", func(r *fakeRegistry, _ *Options, _ *Call) {
			r.bindings = func() (AgentBindings, error) { return AgentBindings{"1", []Binding{{"id-a", "other"}}}, nil }
		}, "forbidden"},
		{"invalid-schema", func(r *fakeRegistry, _ *Options, _ *Call) {
			r.definition = func(string) (Definition, error) { d := definition; d.Schema = nil; return d, nil }
		}, "invalid_schema"},
		{"invalid-arguments", func(_ *fakeRegistry, _ *Options, c *Call) { c.Arguments = json.RawMessage(`{"message":3}`) }, "invalid_arguments"},
		{"bad-json", func(_ *fakeRegistry, _ *Options, c *Call) { c.Arguments = json.RawMessage(`{`) }, "invalid_arguments"},
		{"secret-resolver-missing", func(r *fakeRegistry, _ *Options, _ *Call) {
			r.definition = func(string) (Definition, error) { d := definition; d.SecretRef = "ref"; return d, nil }
		}, "unavailable"},
		{"secret-resolution-error", func(r *fakeRegistry, o *Options, _ *Call) {
			r.definition = func(string) (Definition, error) { d := definition; d.SecretRef = "ref"; return d, nil }
			o.Credentials = credentialsFunc(func(context.Context, Subject, string) (string, error) { return "", errors.New("secret") })
		}, "unavailable"},
		{"backend-error", func(_ *fakeRegistry, o *Options, _ *Call) {
			o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
				return nil, errors.New("secret")
			})
		}, "execution_failed"},
		{"timeout", func(_ *fakeRegistry, o *Options, _ *Call) {
			o.Timeout = time.Millisecond
			o.Executor = executeFunc(func(c context.Context, _ Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
				<-c.Done()
				return nil, c.Err()
			})
		}, "timeout"},
		{"bad-output", func(_ *fakeRegistry, o *Options, _ *Call) {
			o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
				return json.RawMessage(`{`), nil
			})
		}, "execution_failed"},
		{"large-output", func(_ *fakeRegistry, o *Options, _ *Call) {
			o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
				return json.RawMessage(strings.Repeat("x", (1<<20)+1)), nil
			})
		}, "execution_failed"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			r := &fakeRegistry{}
			in := call
			observed := []Event{}
			c := fixture(t, r, func(o *Options) {
				test.setup(r, o, &in)
				o.Observer = ObserverFunc(func(e Event) { observed = append(observed, e) })
			})
			_, e := c.Execute(t.Context(), subject, in)
			if Code(e) != test.want || len(observed) != 1 || strings.Contains(e.Error(), "secret") {
				t.Fatalf("%s %v %#v", Code(e), e, observed)
			}
			calls, failures := c.Stats()
			if calls != 1 || failures != 1 {
				t.Fatal(calls, failures)
			}
		})
	}
}
func TestCredentialLazinessAndRechecks(t *testing.T) {
	r := &fakeRegistry{}
	resolved := 0
	r.definition = func(string) (Definition, error) { d := definition; d.SecretRef = "credential"; return d, nil }
	c := fixture(t, r, func(o *Options) {
		o.Credentials = credentialsFunc(func(_ context.Context, s Subject, ref string) (string, error) {
			resolved++
			if s != subject || ref != "credential" {
				t.Fatal("scope")
			}
			return "sensitive", nil
		})
		o.Executor = executeFunc(func(_ context.Context, _ Subject, _ Definition, _ json.RawMessage, key string) (json.RawMessage, error) {
			if key != "sensitive" {
				t.Fatal("credential")
			}
			return json.RawMessage(`{}`), nil
		})
	})
	if _, e := c.Search(t.Context(), subject, "echo", 1); e != nil || resolved != 0 {
		t.Fatal("search fetched credential")
	}
	if _, e := c.Execute(t.Context(), subject, call); e != nil || resolved != 1 {
		t.Fatal(e, resolved)
	}
}
func TestBindingRechecks(t *testing.T) {
	for _, kind := range []string{"lookup-error", "revoked", "revision", "definition"} {
		t.Run(kind, func(t *testing.T) { testBindingRecheck(t, kind) })
	}
}
func testBindingRecheck(t *testing.T, kind string) {
	r := &fakeRegistry{}
	c := fixture(t, r, nil)

	calls := 0
	r.bindings = func() (AgentBindings, error) {
		calls++
		if calls > 1 {
			switch kind {
			case "lookup-error":
				return AgentBindings{}, errors.New("denied")
			case "revoked":
				return AgentBindings{"2", nil}, nil
			case "revision":
				return AgentBindings{"2", []Binding{{"id-a", "echo"}}}, nil
			}
		}
		return AgentBindings{"1", []Binding{{"id-a", "echo"}}}, nil
	}
	loads := 0
	r.definition = func(string) (Definition, error) {
		loads++
		d := definition
		if kind == "definition" && loads > 1 {
			d.Version = "2"
		}
		return d, nil
	}
	_, e := c.Execute(t.Context(), subject, call)
	if e == nil {
		t.Fatal("revocation ignored")
	}
}

func TestQueueLimits(t *testing.T) {
	c := fixture(t, nil, func(o *Options) { o.Concurrency = 1; o.QueueSize = 1; o.QueueTimeout = time.Millisecond })
	c.pending <- struct{}{}
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "overloaded" {
		t.Fatal(e)
	}
	<-c.pending
	c.slots <- struct{}{}
	if _, e := c.Execute(t.Context(), subject, call); Code(e) != "overloaded" {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := c.Execute(ctx, subject, call); Code(e) != "timeout" {
		t.Fatal(e)
	}
	<-c.slots
}
func TestConcurrentSubjects(t *testing.T) {
	c := fixture(t, nil, nil)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		actor := subject
		actor.ActorID = fmt.Sprint("user-", i%4)
		go func() {
			defer wg.Done()
			if _, e := c.Execute(t.Context(), actor, call); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
}
