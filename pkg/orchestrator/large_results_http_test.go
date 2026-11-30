package orchestrator

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

const runtimeToken = "Bearer runtime-context-bound-token"

type peerSet struct {
	allowed string
	asked   atomic.Int32
}

func (p *peerSet) Contains(_ context.Context, address string) bool {
	p.asked.Add(1)
	return address == p.allowed
}

func forgedRef(owner string) string {
	return largeResultRefPrefix + base64.RawURLEncoding.EncodeToString([]byte(owner)) + ".forged"
}

func largeServer(t *testing.T, self string, peers LargeResultPeers) *Server {
	t.Helper()
	c := largeCore(t, output(textResult(8<<10)), func(o *Options) {
		o.LargeResults.Self, o.LargeResults.Peers = self, peers
	})
	return &Server{Core: c, Auth: AuthenticatorFunc(func(_ context.Context, r *http.Request) (Subject, error) {
		if r.Header.Get(authorizationHeader) != runtimeToken {
			return Subject{}, errors.New("token")
		}
		return subject, nil
	})}
}

func testTLSPeerClient(server *httptest.Server) *http.Client {
	return NewPeerClient(server.Client().Transport.(*http.Transport).TLSClientConfig)
}

func readRequest(s http.Handler, body string, headers map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/results/read", strings.NewReader(body))
	r.Header.Set(authorizationHeader, runtimeToken)
	for name, value := range headers {
		if value == "" {
			r.Header.Del(name)
			continue
		}
		r.Header.Set(name, value)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func readBody(ref string, extra string) string {
	return `{"result_ref":"` + ref + `"` + extra + `}`
}

func errorCode(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var failure struct {
		Code string `json:"code"`
	}
	if json.Unmarshal(w.Body.Bytes(), &failure) != nil {
		t.Fatal(w.Body.String())
	}
	return failure.Code
}

func TestReadResultHTTPRoute(t *testing.T) {
	s := largeServer(t, "", nil)
	ref := keepResult(t, s.Core, subject).LargeResult.ResultRef
	w := readRequest(s, readBody(ref, `,"limit":100`), nil)
	var page ResultPage
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || page.ResultRef != ref || len(page.Content) != 100 || page.NextOffset != 100 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = readRequest(s, readBody(ref, `,"query":"STATUS","max_matches":2`), nil); w.Code != 200 || strings.Count(w.Body.String(), `"offset"`) != 3 {
		t.Fatal("search over HTTP", w.Body.String())
	}
	for body, status := range map[string]int{readBody("kr1__missing", ""): 404, readBody(ref, `,"offset":-1`): 400, `{"result_ref":1}`: 400, readBody(ref, `,"bogus":1`): 400} {
		if w = readRequest(s, body, nil); w.Code != status {
			t.Fatal(body, w.Code, w.Body.String())
		}
	}
	if w = readRequest(s, readBody(ref, ""), map[string]string{"X-Actor-ID": "user-b"}); w.Code != 401 {
		t.Fatal("context header mismatch", w.Code)
	}
}

type ownerReplica struct {
	server   *httptest.Server
	core     *Core
	requests atomic.Int32
	mu       sync.Mutex
	headers  http.Header
}

// startOwner runs a replica on a loopback listener whose Self is its address.
func startOwner(t *testing.T) *ownerReplica {
	t.Helper()
	owner := &ownerReplica{server: httptest.NewUnstartedServer(nil)}
	address := owner.server.Listener.Addr().String()
	s := largeServer(t, address, &peerSet{})
	owner.core = s.Core
	owner.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		owner.requests.Add(1)
		owner.mu.Lock()
		owner.headers = r.Header.Clone()
		owner.mu.Unlock()
		s.ServeHTTP(w, r)
	})
	owner.server.StartTLS()
	t.Cleanup(owner.server.Close)
	return owner
}

func (o *ownerReplica) seen() http.Header {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.headers
}

func TestReadResultForwardsToConfirmedOwner(t *testing.T) {
	owner := startOwner(t)
	address := owner.server.Listener.Addr().String()
	ref := keepResult(t, owner.core, subject).LargeResult.ResultRef
	if LargeResultOwner(ref) != address {
		t.Fatal("reference does not name its owner", ref)
	}
	peers := &peerSet{allowed: address}
	front := largeServer(t, "192.0.2.10:8080", peers)
	if w := readRequest(front, readBody(ref, ""), nil); w.Code != http.StatusServiceUnavailable || owner.requests.Load() != 0 {
		t.Fatal("forwarded without peer TLS", w.Code)
	}
	front.PeerClient = testTLSPeerClient(owner.server)
	w := readRequest(front, readBody(ref, `,"limit":64`), map[string]string{"X-Tenant-ID": "tenant-a", "X-Session-ID": "chat-a"})
	var page ResultPage
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Content) != 64 || owner.requests.Load() != 1 {
		t.Fatal("forwarded read", w.Code, w.Body.String())
	}
	local, _ := owner.core.ReadResult(subject, ResultRead{ResultRef: ref, Limit: 64})
	headers := owner.seen()
	if page.Content != local.Content || headers.Get(authorizationHeader) != runtimeToken || headers.Get(forwardedReadHeader) != "1" || headers.Get("X-Tenant-ID") != "tenant-a" || headers.Get("X-Session-ID") != "chat-a" || headers.Get("X-Agent-ID") != "" {
		t.Fatal("forwarded headers", headers)
	}
	cases := []struct {
		body    string
		headers map[string]string
		status  int
		code    string
	}{
		{readBody(forgedRef(address), ""), nil, 404, "not_found"},
		{readBody(ref, `,"offset":-1`), nil, 400, "invalid_arguments"},
		{readBody(ref, ""), map[string]string{authorizationHeader: "Bearer other-runtime-bound-token"}, 401, "unauthorized"},
	}
	for _, test := range cases {
		front.Auth = AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })
		if w = readRequest(front, test.body, test.headers); w.Code != test.status || errorCode(t, w) != test.code {
			t.Fatal(test.body, w.Code, w.Body.String())
		}
	}
	if owner.requests.Load() != 4 {
		t.Fatal("owner requests", owner.requests.Load())
	}
}

func TestReadResultNeverContactsUnconfirmedOwners(t *testing.T) {
	owner := startOwner(t)
	address := owner.server.Listener.Addr().String()
	ref := keepResult(t, owner.core, subject).LargeResult.ResultRef
	peers := &peerSet{allowed: "192.0.2.99:8080"}
	front := largeServer(t, "192.0.2.10:8080", peers)
	// A forged reference naming an address that is not a confirmed peer.
	if w := readRequest(front, readBody(ref, ""), nil); w.Code != 404 || errorCode(t, w) != "not_found" || peers.asked.Load() != 1 {
		t.Fatal("unconfirmed owner", w.Code, w.Body.String())
	}
	// An already forwarded read is served locally: no second hop.
	peers.allowed = address
	if w := readRequest(front, readBody(ref, ""), map[string]string{forwardedReadHeader: "1"}); w.Code != 404 || peers.asked.Load() != 1 {
		t.Fatal("forwarded read hopped again", w.Code)
	}
	// A reference owned by this replica is never forwarded.
	if w := readRequest(front, readBody(forgedRef("192.0.2.10:8080"), ""), nil); w.Code != 404 || peers.asked.Load() != 1 {
		t.Fatal("self reference forwarded", w.Code)
	}
	if owner.requests.Load() != 0 {
		t.Fatal("unconfirmed owner contacted", owner.requests.Load())
	}
	if front.Core.LargeResultPeer(t.Context(), "192.0.2.10:8080") || !front.Core.LargeResultPeer(t.Context(), address) || front.Core.LargeResultSelf() != "192.0.2.10:8080" {
		t.Fatal("peer confirmation")
	}
}

func TestReadResultOwnerFailuresMapToSafeErrors(t *testing.T) {
	var status atomic.Int32
	var body atomic.Value
	fake := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "http://192.0.2.1/elsewhere")
		w.WriteHeader(int(status.Load()))
		_, _ = io.WriteString(w, body.Load().(string))
	}))
	t.Cleanup(fake.Close)
	address := fake.Listener.Addr().String()
	peers := &peerSet{allowed: address}
	front := largeServer(t, "192.0.2.10:8080", peers)
	front.PeerClient = testTLSPeerClient(fake)
	cases := []struct {
		status      int
		body, code  string
		httpStatus  int
		messageHint string
	}{
		{404, `{"code":"not_found"}`, "not_found", 404, "expired"},
		{401, `{"code":"unauthorized"}`, "unauthorized", 401, "identity"},
		{400, `{"code":"invalid_arguments"}`, "invalid_arguments", 400, "invalid result read"},
		{403, `{"code":"forbidden"}`, "unavailable", 503, "owner unavailable"},
		{500, `not json`, "unavailable", 503, "owner unavailable"},
		{200, `not json`, "unavailable", 503, "invalid result owner response"},
		{302, ``, "unavailable", 503, "owner unavailable"},
	}
	for _, test := range cases {
		status.Store(int32(test.status))
		body.Store(test.body)
		w := readRequest(front, readBody(forgedRef(address), ""), nil)
		if w.Code != test.httpStatus || errorCode(t, w) != test.code || !strings.Contains(w.Body.String(), test.messageHint) {
			t.Fatal(test.status, test.body, w.Code, w.Body.String())
		}
	}
	fake.Close()
	if w := readRequest(front, readBody(forgedRef(address), ""), nil); w.Code != 503 || errorCode(t, w) != "unavailable" {
		t.Fatal("transport failure", w.Code, w.Body.String())
	}
	peers.allowed = "bad host"
	if w := readRequest(front, readBody(forgedRef("bad host"), ""), nil); w.Code != 503 || errorCode(t, w) != "unavailable" {
		t.Fatal("invalid owner address", w.Code, w.Body.String())
	}
}

type failingBody struct{}

func (failingBody) Read([]byte) (int, error) { return 0, errors.New("read") }

func TestDecodePeerPageReadFailure(t *testing.T) {
	if _, e := decodePeerPage(&http.Response{StatusCode: 200, Body: io.NopCloser(failingBody{})}); Code(e) != "unavailable" {
		t.Fatal(e)
	}
}

func rpcCall(t *testing.T, s *Server, body string) map[string]json.RawMessage {
	t.Helper()
	r := httptest.NewRequest("POST", "/mcp", strings.NewReader(body))
	r.Header.Set(authorizationHeader, runtimeToken)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	var out map[string]json.RawMessage
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil {
		t.Fatal(w.Code, w.Body.String())
	}
	return out
}

func TestMCPReadResultTool(t *testing.T) {
	enabled := largeServer(t, "", nil)
	disabled, _ := serverFixture(t)
	list := `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`
	for _, test := range []struct {
		server *Server
		tools  int
	}{{enabled, 3}, {disabled, 2}} {
		var result struct {
			Tools []Discovered `json:"tools"`
		}
		if json.Unmarshal(rpcCall(t, test.server, list)["result"], &result) != nil || len(result.Tools) != test.tools {
			t.Fatal("tools/list", len(result.Tools))
		}
	}
	if tool := ReadResultTool(); tool.Name != "tool_orchestrator_read_result" || !json.Valid(tool.Schema) {
		t.Fatal(tool)
	}
	ref := keepResult(t, enabled.Core, subject).LargeResult.ResultRef
	out := rpcCall(t, enabled, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"tool_orchestrator_read_result","arguments":{"result_ref":"`+ref+`","limit":50}}}`)
	var result struct {
		Content []struct{ Text string } `json:"content"`
	}
	var page ResultPage
	if json.Unmarshal(out["result"], &result) != nil || len(result.Content) != 1 || json.Unmarshal([]byte(result.Content[0].Text), &page) != nil || len(page.Content) != 50 {
		t.Fatal("tools/call read_result", string(out["result"]))
	}
	invalid := map[*Server]string{
		enabled:  `{"result_ref":"` + ref + `","bogus":1}`,
		disabled: `{"result_ref":"` + ref + `"}`,
	}
	for s, arguments := range invalid {
		out = rpcCall(t, s, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"tool_orchestrator_read_result","arguments":`+arguments+`}}`)
		if !strings.Contains(string(out["error"]), `"code":"invalid_arguments"`) {
			t.Fatal("invalid read_result call", string(out["error"]))
		}
	}
	out = rpcCall(t, enabled, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"tool_orchestrator_read_result","arguments":{"result_ref":"kr1__missing"}}}`)
	if !strings.Contains(string(out["error"]), `"code":"not_found"`) {
		t.Fatal("missing reference over MCP", string(out["error"]))
	}
}
