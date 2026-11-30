package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func serverFixture(t *testing.T) (*Server, *fakeRegistry) {
	r := &fakeRegistry{}
	return &Server{Core: fixture(t, r, nil), Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}, r
}
func request(s *Server, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	return w
}
func TestHTTPContractsAndSpoofing(t *testing.T) {
	s, r := serverFixture(t)
	cases := []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/healthz", "", 200}, {"GET", "/readyz", "", 200}, {"GET", "/metrics", "", 403}, {"GET", "/v1/catalog", "", 200},
		{"POST", "/v1/search", `{"query":"echo"}`, 200}, {"POST", "/v1/execute", `{"tool_id":"id-a","version":"1","arguments":{"message":"hello"}}`, 200},
		{"POST", "/v1/search", `{"query":""}`, 400}, {"POST", "/v1/search", `{`, 400}, {"POST", "/v1/search", `{} {}`, 400},
		{"POST", "/v1/execute", `{`, 400}, {"POST", "/v1/execute", `{"tool_id":"id-a","version":"1","arguments":{"message":"hello"},"tenant_id":"victim"}`, 400},
		{"POST", "/v1/search", `{"query":"echo","agent_id":"admin"}`, 400}, {"POST", "/v1/execute", `{}`, 400},
		{"GET", "/v1/execute", "", 405}, {"PUT", "/v1/catalog", "", 405}, {"POST", "/not-found", `{}`, 404},
		{"POST", "/v1/search", strings.Repeat(" ", 256<<10) + `{"query":""}`, 400},
		{"POST", "/v1/search", strings.Repeat(" ", MaxRequestBodyBytes) + `{}`, 413},
	}
	for _, test := range cases {
		w := request(s, test.method, test.path, test.body)
		if w.Code != test.status {
			t.Fatalf("%s %s: %d %s", test.method, test.path, w.Code, w.Body.String())
		}
	}
	s.Ready = func() bool { return false }
	if w := request(s, "GET", "/readyz", ""); w.Code != 503 {
		t.Fatal(w.Code)
	}
	if w := request(s, "POST", "/v1/search", `{"query":"echo"}`); w.Code != 503 {
		t.Fatal(w.Code)
	}
	s.Ready = func() bool { return true }
	r.bindings = func() (AgentBindings, error) { return AgentBindings{}, errors.New("private") }
	if w := request(s, "GET", "/v1/catalog", ""); w.Code != 403 {
		t.Fatal(w.Code)
	}
	s.Auth = AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return Subject{}, nil })
	if w := request(s, "POST", "/v1/search", `{}`); w.Code != 401 {
		t.Fatal(w.Code)
	}
	s.Auth = AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, errors.New("token") })
	if w := request(s, "POST", "/v1/search", `{}`); w.Code != 401 {
		t.Fatal(w.Code)
	}
	s.Auth = nil
	if w := request(s, "POST", "/v1/search", `{}`); w.Code != 503 {
		t.Fatal(w.Code)
	}
}
func TestErrorStatusMapping(t *testing.T) {
	for code, status := range map[string]int{"unauthorized": 401, "forbidden": 403, "version_conflict": 409, "overloaded": 429, "timeout": 504, "unavailable": 503, "internal": 503, "invalid_schema": 503, "execution_failed": 502, "invalid_arguments": 400} {
		w := httptest.NewRecorder()
		respondError(w, fail(code, "safe"))
		if w.Code != status {
			t.Fatal(code, w.Code)
		}
	}
}
func TestRPCContracts(t *testing.T) {
	s, _ := serverFixture(t)
	cases := []struct {
		body   string
		status int
		error  bool
	}{
		{`{`, 400, false}, {`{"jsonrpc":"1.0","id":1,"method":"ping"}`, 400, false}, {`{"jsonrpc":"2.0","method":"ping"}`, 400, false},
		{`{"jsonrpc":"2.0","method":"notifications/initialized"}`, 202, false},
		{`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, 200, false},
		{`{"jsonrpc":"2.0","id":1,"method":"ping"}`, 200, false},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, 200, false},
		{`{"jsonrpc":"2.0","id":1,"method":"unknown"}`, 200, true},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":[]}`, 200, true},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"unknown","arguments":{}}}`, 200, true},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tool_orchestrator_search_tools","arguments":[]}}`, 200, true},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tool_orchestrator_execute_tool","arguments":[]}}`, 200, true},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tool_orchestrator_search_tools","arguments":{"query":"echo"}}}`, 200, false},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tool_orchestrator_execute_tool","arguments":{"tool_id":"id-a","version":"1","arguments":{"message":"hi"}}}}`, 200, false},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tool_orchestrator_execute_tool","arguments":{"tool_id":"unbound","version":"1","arguments":{}}}}`, 200, true},
	}
	for _, test := range cases {
		w := request(s, "POST", "/mcp", test.body)
		if w.Code != test.status {
			t.Fatalf("%s: %d %s", test.body, w.Code, w.Body.String())
		}
		if test.status == 200 {
			var out map[string]json.RawMessage
			if json.Unmarshal(w.Body.Bytes(), &out) != nil {
				t.Fatal(w.Body.String())
			}
			if (len(out["error"]) > 0) != test.error {
				t.Fatal(test.body, w.Body.String())
			}
		}
	}
	if strictJSON([]byte(`{} {}`), &Call{}) {
		t.Fatal("trailing JSON accepted")
	}
}

func TestRequestBodyAllowsAggregateArgumentsPlusEnvelope(t *testing.T) {
	s, _ := serverFixture(t)
	calls := make([]BatchCall, MaxBatchCalls)
	perCall := MaxBatchArgumentBytes / MaxBatchCalls
	for i := range calls {
		id := fmt.Sprintf("%0*d", MaxIdentifierBytes, i)
		message := strings.Repeat("x", perCall-len(`{"message":""}`))
		calls[i] = BatchCall{id, Call{ToolID: call.ToolID, Version: call.Version, Arguments: json.RawMessage(`{"message":"` + message + `"}`)}}
	}
	b, _ := json.Marshal(map[string]any{"calls": calls})
	if len(b) <= MaxBatchArgumentBytes || len(b) > MaxRequestBodyBytes {
		t.Fatalf("fixture size %d", len(b))
	}
	if w := request(s, "POST", "/v1/execute-batch", string(b)); w.Code != 200 || strings.Contains(w.Body.String(), `"error"`) {
		t.Fatal(w.Code, w.Body.String()[:min(w.Body.Len(), 512)])
	}
	oversized := `{"calls":[{"call_id":"a","tool_id":"id-a","version":"1","arguments":{"message":"` + strings.Repeat("x", MaxRequestBodyBytes) + `"}}]}`
	for _, test := range []struct{ path, body string }{
		{"/v1/execute-batch", oversized},
		{"/v1/execute", `{"tool_id":"id-a","version":"1","arguments":{"message":"` + strings.Repeat("x", MaxRequestBodyBytes) + `"}}`},
		{"/v1/execute-batch", `{"calls":[]}` + strings.Repeat(" ", MaxRequestBodyBytes)},
		{"/mcp", `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"pad":"` + strings.Repeat("x", MaxRequestBodyBytes) + `"}}`},
	} {
		w := request(s, "POST", test.path, test.body)
		if w.Code != 413 || !strings.Contains(w.Body.String(), `"code":"limit_exceeded"`) {
			t.Fatal(test.path, w.Code, w.Body.String())
		}
	}
	s.TaskPolicies = planPolicyFunc(func(context.Context, Subject) (TaskPolicy, error) { return TaskPolicy{}, nil })
	if w := request(s, "POST", "/v1/tasks/execute", oversized); w.Code != 413 || !strings.Contains(w.Body.String(), `"code":"limit_exceeded"`) {
		t.Fatal(w.Code, w.Body.String())
	}
}
