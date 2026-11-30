package internet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"net/http"
	"testing"
	"time"
)

func TestReadRejectsEveryBoundaryBeforeReturningContent(t *testing.T) {
	x, source, guard := newFixture(t)
	fingerprint := policyFingerprint(source.chain, nil)
	reference := signReference(x.key, "https://example.com/docs", fingerprint, x.clock())
	read := func(reference string) error {
		_, e := callInternet(t, x, "web_read", map[string]string{"source_id": reference})
		return e
	}
	if _, e := callInternet(t, x, "web_read", map[string]string{"focus": string(make([]byte, MaxQueryBytes+1))}); e == nil {
		t.Fatal("focus limit")
	}
	source.chain[0].Policy.FetchEnabled = false
	if e := read(reference); e == nil {
		t.Fatal("disabled fetch")
	}
	source.chain[0].Policy.FetchEnabled = true
	unsafe := signReference(x.key, "http://localhost", fingerprint, x.clock())
	if e := read(unsafe); e == nil {
		t.Fatal("unsafe signed destination")
	}
	guard.denyStage = "fetch_destination"
	if e := read(reference); e == nil {
		t.Fatal("destination guard")
	}
	guard.denyStage = ""
	key := cacheKey(x.key, fingerprint, "https://example.com/docs")
	x.cache.put(key, document{Text: "cached"}, x.clock())
	guard.public = false
	if e := read(reference); e != nil {
		t.Fatal(e)
	}
	if _, hit := x.cache.get(key, x.clock()); hit {
		t.Fatal("classification change retained cached content")
	}
	source.chain[0].Policy.PublicCache = false
	reference = signReference(x.key, "https://example.com/docs", policyFingerprint(source.chain, nil), x.clock())
	x.fetcher.client.Transport = roundTrip(func(*http.Request) (*http.Response, error) { return nil, errors.New("private failure") })
	if e := read(reference); e == nil {
		t.Fatal("site failure hidden")
	}
	source.chain[0].Policy.RequestsPerMinute = 1
	reference = signReference(x.key, "https://example.com/docs", policyFingerprint(source.chain, nil), x.clock())
	x.rates = map[string]rateBucket{}
	if e := x.reserveRequest(source.chain); e != nil {
		t.Fatal(e)
	}
	if e := read(reference); e == nil {
		t.Fatal("fetch rate limit")
	}
	if _, e := callInternet(t, x, "web_search", map[string]string{"query": "docs"}); e == nil {
		t.Fatal("search rate limit")
	}
	x.rates = map[string]rateBucket{}
	source.chain[0].Policy.BraveFallback = true
	source.chain[0].Policy.PreferredProvider = "searxng"
	if _, e := callInternet(t, x, "web_search", map[string]string{"query": "docs"}); e == nil {
		t.Fatal("fallback rate limit")
	}
	source.chain[0].Policy.ExternalQueries = false
	if _, e := callInternet(t, x, "web_search", map[string]string{"query": "docs"}); e == nil {
		t.Fatal("provider policy")
	}
	source.chain[0].Subject.TenantID = "foreign"
	if validatePolicyChain(source.chain, testSubject()) == nil {
		t.Fatal("chain scope")
	}
	var buffer bytes.Buffer
	if appendText(&buffer, "", 10) {
		t.Fatal("empty text")
	}
	buffer.WriteString("full")
	if !appendText(&buffer, "more", 4) {
		t.Fatal("text limit")
	}
}

type ancestryRegistry struct{ definition orchestrator.Definition }

func (r ancestryRegistry) Bindings(context.Context, orchestrator.Subject) (orchestrator.AgentBindings, error) {
	return orchestrator.AgentBindings{Revision: "1", Tools: []orchestrator.Binding{{ToolID: r.definition.ID, RemoteName: r.definition.RemoteName}}}, nil
}
func (r ancestryRegistry) Metadata(context.Context, orchestrator.Subject, []string) ([]orchestrator.Entry, error) {
	return []orchestrator.Entry{r.definition.Entry}, nil
}
func (r ancestryRegistry) Definition(context.Context, orchestrator.Subject, string) (orchestrator.Definition, error) {
	return r.definition, nil
}

type ancestryExecutor func(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error)

func (f ancestryExecutor) Execute(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, key string) (json.RawMessage, error) {
	return f(ctx, s, d, args, key)
}

type ancestryPolicy struct{}

func (ancestryPolicy) Authorize(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage) error {
	return nil
}

func TestEmbeddedTaskCannotReplaceVerifiedInternetAncestry(t *testing.T) {
	d := testDefinition("web_search")
	d.Schema = []byte(`{"type":"object"}`)
	core, e := orchestrator.New(orchestrator.Options{Registry: ancestryRegistry{d}, Policy: ancestryPolicy{}, Executor: ancestryExecutor(func(ctx context.Context, s orchestrator.Subject, _ orchestrator.Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
		root := s
		root.AgentID = "agent"
		chain := []ScopedPolicy{{root, testPolicy()}, {s, testPolicy()}}
		if !sameAncestry(ctx, chain) || sameAncestry(ctx, chain[1:]) {
			t.Error("ancestry depth mismatch")
		}
		chain[0].Subject.AgentID = "foreign"
		if sameAncestry(ctx, chain) {
			t.Error("ancestry replacement")
		}
		return []byte(`{}`), nil
	})})
	if e != nil {
		t.Fatal(e)
	}
	defer core.Close()
	root, e := core.BeginTask(t.Context(), testSubject(), orchestrator.TaskPolicy{AllowedAgents: []string{"child"}, MaxTasks: 2, MaxDepth: 1, MaxCalls: 1, Parallelism: 1, Timeout: time.Second})
	if e != nil {
		t.Fatal(e)
	}
	defer root.Cancel()
	child, e := root.Delegate("child", []string{d.ID}, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	future, e := child.Start(orchestrator.Call{ToolID: d.ID, Version: d.Version, Arguments: []byte(`{}`)})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = future.Wait(t.Context()); e != nil {
		t.Fatal(e)
	}
}
