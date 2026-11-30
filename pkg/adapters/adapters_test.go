package adapters

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

var testSubject = orchestrator.Subject{TenantID: "tenant-a", ActorID: "user-a", AgentID: "product-a", SessionID: "chat-a"}

func testSnapshot() Snapshot {
	return Snapshot{Agents: []Agent{{TenantID: "tenant-a", ID: "product-a", Actors: []string{"user-a"}, Revision: "1", Bindings: []orchestrator.Binding{{ToolID: "echo-id", RemoteName: "echo"}}}}, Tools: []RegisteredTool{{TenantID: "tenant-a", Definition: orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo-id", Name: "echo", Description: "Echo text", Version: "1"}, Schema: json.RawMessage(`{"type":"object"}`), Target: "http", RemoteName: "echo", Effect: "read"}}}}
}
func TestMemoryRegistryIsolationAndVersions(t *testing.T) {
	r, e := NewMemoryRegistry(testSnapshot())
	if e != nil {
		t.Fatal(e)
	}
	if _, e = r.Bindings(t.Context(), testSubject); e != nil {
		t.Fatal(e)
	}
	for _, s := range []orchestrator.Subject{{TenantID: "tenant-b", ActorID: "user-a", AgentID: "product-a", SessionID: "chat-a"}, {TenantID: "tenant-a", ActorID: "user-b", AgentID: "product-a", SessionID: "chat-a"}} {
		if _, e = r.Bindings(t.Context(), s); e == nil {
			t.Fatal("identity bypass")
		}
	}
	entries, e := r.Metadata(t.Context(), testSubject, []string{"missing", "echo-id"})
	if e != nil || len(entries) != 1 {
		t.Fatal(entries, e)
	}
	d, e := r.Definition(t.Context(), testSubject, "echo-id")
	if e != nil {
		t.Fatal(e)
	}
	d.Schema[0] = 'x'
	if _, e = r.Definition(t.Context(), testSubject, "missing"); e == nil {
		t.Fatal("unknown")
	}
	if e = r.Replace(testSnapshot()); e != nil {
		t.Fatal(e)
	}
	cases := []func(*Snapshot){
		func(s *Snapshot) { s.Tools = make([]RegisteredTool, 4097) }, func(s *Snapshot) { s.Agents = make([]Agent, 4097) },
		func(s *Snapshot) { s.Tools[0].TenantID = "" }, func(s *Snapshot) { s.Tools = append(s.Tools, s.Tools[0]) }, func(s *Snapshot) { s.Tools[0].Definition.Schema = nil },
		func(s *Snapshot) { s.Agents[0].Revision = "" }, func(s *Snapshot) { s.Agents = append(s.Agents, s.Agents[0]) },
		func(s *Snapshot) { s.Agents[0].Bindings[0].RemoteName = "other" }, func(s *Snapshot) { s.Agents[0].Bindings = append(s.Agents[0].Bindings, s.Agents[0].Bindings[0]) },
		func(s *Snapshot) { s.Tools[0].Definition.Description = "changed" }, func(s *Snapshot) { s.Agents[0].Actors = append(s.Agents[0].Actors, "other") },
		func(s *Snapshot) { s.Tools[0].Definition.ID = "tool_orchestrator_get_vault" }, func(s *Snapshot) { s.Tools[0].Definition.Name = "TOOL-ORCHESTRATOR.search" },
	}
	for i, change := range cases {
		s := testSnapshot()
		change(&s)
		if e = r.Replace(s); e == nil {
			t.Fatal("accepted invalid mutation", i)
		}
	}
	s := testSnapshot()
	s.Tools[0].Definition.Version = "2"
	s.Tools[0].Definition.Description = "new"
	s.Agents[0].Revision = "2"
	if e = r.Replace(s); e != nil {
		t.Fatal(e)
	}
}
func TestEnvironmentIdentityAndCredentials(t *testing.T) {
	t.Setenv("IDENTITY_A", "local-runtime-credential-a")
	t.Setenv("IDENTITY_B", "local-runtime-credential-b")
	entries := []Identity{{TokenEnv: "IDENTITY_A", Subject: testSubject}}
	a, e := NewEnvironmentAuth(entries)
	if e != nil {
		t.Fatal(e)
	}
	req := httptest.NewRequest("POST", "/v1/execute", nil)
	req.Header.Set("Authorization", "Bearer "+"local-runtime-credential-a")
	req.Header.Set("X-Tenant-ID", "tenant-b")
	actual, e := a.Authenticate(t.Context(), req)
	if e != nil || actual != testSubject {
		t.Fatal(actual, e)
	}
	for _, header := range []string{"", "Basic xx", "Bearer invalid"} {
		req.Header.Set("Authorization", header)
		if _, e = a.Authenticate(t.Context(), req); e == nil {
			t.Fatal("unauthenticated")
		}
	}
	for _, bad := range [][]Identity{nil, {{TokenEnv: "MISSING", Subject: testSubject}}, {{TokenEnv: "IDENTITY_A", Subject: orchestrator.Subject{}}}, {entries[0], entries[0]}} {
		if _, e = NewEnvironmentAuth(bad); e == nil {
			t.Fatal("bad identities")
		}
	}
	t.Setenv("WORKER_SECRET", "sensitive")
	creds := EnvironmentCredentials{Variables: map[string]string{"tenant-a/user-a/echo-id/ref": "WORKER_SECRET", "tenant-a/user-a/echo-id/absent": "ABSENT_SECRET"}}
	if value, e := creds.ResolveTool(t.Context(), testSubject, orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo-id"}, SecretRef: "ref"}); e != nil || value != "sensitive" {
		t.Fatal(e)
	}
	for _, ref := range []string{"unknown", "absent"} {
		if _, e = creds.ResolveTool(t.Context(), testSubject, orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo-id"}, SecretRef: ref}); e == nil {
			t.Fatal("missing credentials")
		}
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestRemoteSendsTheEnvironment(t *testing.T) {
	t.Setenv("REMOTE_TOKEN", "service-credential")
	seen := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get("X-KTO-Environment") + "|" + fmt.Sprint(len(r.Header.Values("X-KTO-Environment")))
		_ = json.NewEncoder(w).Encode(orchestrator.AgentBindings{Revision: "1"})
	}))
	defer server.Close()
	r, e := NewRemote(server.URL, "REMOTE_TOKEN")
	if e != nil {
		t.Fatal(e)
	}
	for _, environment := range []string{"", "hml"} {
		r.Environment = environment
		if _, e = r.Bindings(t.Context(), testSubject); e != nil {
			t.Fatal(e)
		}
		want := "|0"
		if environment != "" {
			want = environment + "|1"
		}
		if got := <-seen; got != want {
			t.Fatal(environment, got)
		}
	}
}

func TestRemotePorts(t *testing.T) {
	t.Setenv("REMOTE_TOKEN", "service-credential")
	server := remotePortsServer(t)
	defer server.Close()
	r, e := NewRemote(server.URL+"/", "REMOTE_TOKEN")
	if e != nil {
		t.Fatal(e)
	}
	req := httptest.NewRequest("POST", "/", nil)
	req.Header.Set("Authorization", "Bearer runtime-token")
	assertRemotePortsSucceed(t, r, req)
	for _, endpoint := range []string{"%", "file:///etc/passwd", "http://user:pass@example.test", "http://example.test/#secret"} {
		if _, e = NewRemote(endpoint, ""); e == nil {
			t.Fatal("invalid endpoint")
		}
	}
	assertRemoteCallFailures(t, r)
	assertRemoteRejectsInvalidResponses(t, r, req)
	// No redirects may carry runtime or service credentials to another host.
	originalRequest := httptest.NewRequest("POST", "http://example.test", nil)
	client, _ := NewRemote(server.URL, "REMOTE_TOKEN")
	if e = client.Client.CheckRedirect(originalRequest, nil); e != http.ErrUseLastResponse {
		t.Fatal(e)
	}
}

func remotePortsServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer service-credential" {
			t.Error("service identity")
		}
		switch r.URL.Path {
		case "/identity":
			if r.Header.Get("X-Runtime-Authorization") != "Bearer runtime-token" {
				t.Error("runtime identity")
			}
			_ = json.NewEncoder(w).Encode(testSubject)
		case "/bindings":
			_ = json.NewEncoder(w).Encode(orchestrator.AgentBindings{Revision: "1"})
		case "/metadata":
			_ = json.NewEncoder(w).Encode([]orchestrator.Entry{})
		case "/definition":
			_ = json.NewEncoder(w).Encode(testSnapshot().Tools[0].Definition)
		case "/credential":
			_, _ = fmt.Fprint(w, `{"credential":"scoped-value","tool_bound":true}`)
		}
	}))
}

func assertRemotePortsSucceed(t *testing.T, r *Remote, req *http.Request) {
	t.Helper()
	if _, e := r.Authenticate(t.Context(), req); e != nil {
		t.Fatal(e)
	}
	if _, e := r.Bindings(t.Context(), testSubject); e != nil {
		t.Fatal(e)
	}
	if _, e := r.Metadata(t.Context(), testSubject, []string{"echo-id"}); e != nil {
		t.Fatal(e)
	}
	if _, e := r.Definition(t.Context(), testSubject, "echo-id"); e != nil {
		t.Fatal(e)
	}
	if value, e := r.ResolveTool(credentialContext(t), testSubject, orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo-id"}, SecretRef: "ref"}); e != nil || value != "scoped-value" {
		t.Fatal(value, e)
	}
}

func assertRemoteCallFailures(t *testing.T, r *Remote) {
	t.Helper()
	var out any
	if e := r.call(t.Context(), "/", func() {}, &out, ""); e == nil {
		t.Fatal("unserializable")
	}
	original := r.Endpoint
	r.Endpoint = "http://%"
	if e := r.call(t.Context(), "/", nil, &out, ""); e == nil {
		t.Fatal("URL")
	}
	r.Endpoint = original
	t.Setenv("REMOTE_TOKEN", "")
	if e := r.call(t.Context(), "/", nil, &out, ""); e == nil {
		t.Fatal("missing service token")
	}
	t.Setenv("REMOTE_TOKEN", "service-credential")
	r.Client = &http.Client{Transport: roundTripper(func(*http.Request) (*http.Response, error) { return nil, errors.New("secret transport error") })}
	if e := r.call(t.Context(), "/", nil, &out, ""); e == nil {
		t.Fatal("transport")
	}
}

func assertRemoteRejectsInvalidResponses(t *testing.T, r *Remote, req *http.Request) {
	t.Helper()
	for _, response := range []struct {
		status int
		body   string
	}{{403, `{}`}, {200, `{`}, {200, `{}`}} {
		r.Client = &http.Client{Transport: roundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: response.status, Body: io.NopCloser(strings.NewReader(response.body))}, nil
		})}
		if _, e := r.Authenticate(t.Context(), req); e == nil {
			t.Fatal("invalid identity response")
		}
		if _, e := r.ResolveTool(credentialContext(t), testSubject, orchestrator.Definition{Entry: orchestrator.Entry{ID: "echo-id"}, SecretRef: "ref"}); e == nil {
			t.Fatal("invalid credential response")
		}
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, errors.New("read error") }
func TestProxyTargetSecurity(t *testing.T) {
	x, e := NewProxyExecutor(map[string]Target{"http": {Kind: "http", URL: "http://example.test"}, "mcp": {Kind: "mcp", URL: "http://example.test"}})
	if e != nil {
		t.Fatal(e)
	}
	for _, target := range []Target{{Kind: "http", URL: "%"}, {Kind: "http", URL: "file:///etc/passwd"}, {Kind: "http", URL: "http://u:p@example.test"}, {Kind: "http", URL: "http://example.test/#x"}, {Kind: "unknown", URL: "http://example.test"}} {
		if _, e = NewProxyExecutor(map[string]Target{"a": target}); e == nil {
			t.Fatal("unsafe target")
		}
	}
	req := httptest.NewRequest("POST", "http://example.test", nil)
	if e = x.client.CheckRedirect(req, nil); e != http.ErrUseLastResponse {
		t.Fatal(e)
	}
	if _, e = x.Execute(t.Context(), testSubject, orchestrator.Definition{}, json.RawMessage(`{}`), ""); e == nil {
		t.Fatal("unlisted destination")
	}
}
func TestProxyIdentityAndSessions(t *testing.T) {
	x, e := NewProxyExecutor(map[string]Target{"http": {Kind: "http", URL: "http://example.test"}, "mcp": {Kind: "mcp", URL: "http://example.test"}})
	if e != nil {
		t.Fatal(e)
	}
	d := testSnapshot().Tools[0].Definition
	var methods []string
	session := "session-scoped-to-caller"
	x.client.Transport = roundTripper(func(r *http.Request) (*http.Response, error) { return recordedProxyResponse(t, r, &methods, session) })
	if _, e = x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), "scoped-credential"); e != nil {
		t.Fatal(e)
	}
	d.Target = "mcp"
	if _, e = x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), "scoped-credential"); e != nil {
		t.Fatal(e)
	}
	if strings.Join(methods, ",") != "initialize,notifications/initialized,tools/call,DELETE" {
		t.Fatal(methods)
	}
}
func TestProxyTransportFailures(t *testing.T) {
	x, e := NewProxyExecutor(map[string]Target{"http": {Kind: "http", URL: "http://example.test"}, "mcp": {Kind: "mcp", URL: "http://example.test"}})
	if e != nil {
		t.Fatal(e)
	}
	d := testSnapshot().Tools[0].Definition
	d.Target = "mcp"
	target := Target{Kind: "http", URL: "http://example.test"}
	if _, _, e = x.do(t.Context(), testSubject, target, "", "", "POST", func() {}); e == nil {
		t.Fatal("marshal")
	}
	if _, _, e = x.do(t.Context(), testSubject, Target{URL: "http://%"}, "", "", "POST", nil); e == nil {
		t.Fatal("request")
	}
	for _, response := range []struct {
		status  int
		content string
		body    io.Reader
	}{{403, "", strings.NewReader(`{}`)}, {200, "text/event-stream", strings.NewReader(`data: {}`)}, {200, "", errorReader{}}, {200, "", strings.NewReader(strings.Repeat("x", (1<<20)+1))}} {
		x.client.Transport = roundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: response.status, Header: http.Header{"Content-Type": []string{response.content}}, Body: io.NopCloser(response.body)}, nil
		})
		if _, _, e = x.do(t.Context(), testSubject, target, "", "", "POST", nil); e == nil {
			t.Fatal("bad response")
		}
	}
	x.client.Transport = roundTripper(func(*http.Request) (*http.Response, error) { return nil, errors.New("transport") })
	if _, _, e = x.do(t.Context(), testSubject, target, "", "", "POST", nil); e == nil {
		t.Fatal("transport")
	}
	if _, e = x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), ""); e == nil {
		t.Fatal("initialize transport")
	}
	for _, body := range []string{`{`, `{"error":{"message":"failure"}}`, `{"result":{"protocolVersion":"bad"}}`} {
		x.client.Transport = roundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
		if _, e = x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), ""); e == nil {
			t.Fatal("invalid MCP initialize")
		}
	}
}
func TestMCPStageFailures(t *testing.T) {
	x, e := NewProxyExecutor(map[string]Target{"mcp": {Kind: "mcp", URL: "http://example.test"}})
	if e != nil {
		t.Fatal(e)
	}
	d := testSnapshot().Tools[0].Definition
	d.Target = "mcp"
	for _, stage := range []string{"notification", "call", "result-error", "result-is-error"} {
		n := 0
		x.client.Transport = roundTripper(func(*http.Request) (*http.Response, error) {
			n++
			body := `{"result":{"protocolVersion":"2025-11-25"}}`
			if n == 2 && stage == "notification" {
				return nil, errors.New("notification")
			}
			if n == 3 {
				switch stage {
				case "call":
					return nil, errors.New("call")
				case "result-error":
					body = `{"error":{}}`
				case "result-is-error":
					body = `{"result":{"isError":true}}`
				}
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
		if _, e = x.Execute(t.Context(), testSubject, d, json.RawMessage(`{}`), ""); e == nil {
			t.Fatal(stage)
		}
	}
}

func checkForwardedContext(t *testing.T, r *http.Request) {
	if r.Header.Get("X-Tenant-ID") != "tenant-a" || r.Header.Get("X-Actor-ID") != "user-a" || r.Header.Get("X-Agent-ID") != "product-a" || r.Header.Get("X-Session-ID") != "chat-a" {
		t.Error("context lost")
	}
	if r.Header.Get("Authorization") != "Bearer scoped-credential" {
		t.Error("credential lost")
	}

}
func recordedProxyResponse(t *testing.T, r *http.Request, methods *[]string, session string) (*http.Response, error) {
	checkForwardedContext(t, r)
	response := `{"ok":true}`
	headers := http.Header{}
	if r.Method == "DELETE" {
		*methods = append(*methods, "DELETE")
	} else {
		var q struct {
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&q)
		if q.Method != "" {
			*methods = append(*methods, q.Method)
		}
		switch q.Method {
		case "initialize":
			response = `{"result":{"protocolVersion":"2025-11-25"}}`
			headers.Set("Mcp-Session-Id", session)
		case "notifications/initialized":
			response = ""
		case "tools/call":
			if r.Header.Get("Mcp-Session-Id") != session {
				t.Error("session lost")
			}
			response = `{"result":{"content":[{"type":"text","text":"ok"}]}}`
		}
	}
	return &http.Response{StatusCode: 200, Header: headers, Body: io.NopCloser(strings.NewReader(response))}, nil
}
