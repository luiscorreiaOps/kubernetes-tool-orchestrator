package secrets

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// events captures every audit event as JSON, like the service audit sink.
type events struct {
	mu    sync.Mutex
	lines []orchestrator.Event
	queue *orchestrator.AuditQueue
}

func (e *events) Observe(event orchestrator.Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.lines = append(e.lines, event)
}

func (e *events) all() (string, []orchestrator.Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	b, _ := json.Marshal(e.lines)
	return string(b), append([]orchestrator.Event(nil), e.lines...)
}

type flow struct {
	server  *orchestrator.Server
	target  *httptest.Server
	mu      sync.Mutex
	seen    []string
	headers []http.Header
	audit   *events
}

var (
	alice   = orchestrator.Subject{TenantID: "tenant-a", ActorID: "alice", AgentID: "billing-agent", SessionID: "chat-1"}
	mallory = orchestrator.Subject{TenantID: "tenant-b", ActorID: "mallory", AgentID: "billing-agent", SessionID: "chat-9"}
)

// newFlow wires a real broker (AWS Secrets Manager over TLS) into a real core,
// proxy executor and HTTP server. The tool target echoes what it receives.
func newFlow(t *testing.T, backend func(http.ResponseWriter, *http.Request, []byte), registryAliases []string) *flow {
	t.Helper()
	f := &flow{audit: &events{}}
	f.target = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.seen = append(f.seen, r.URL.String()+" "+string(body))
		f.headers = append(f.headers, r.Header.Clone())
		f.mu.Unlock()
		_, _ = io.WriteString(w, `{"api_key_seen":"`+r.Header.Get("X-Api-Key")+`","message":"called with key `+r.Header.Get("X-Api-Key")+`"}`)
	}))
	t.Cleanup(f.target.Close)
	aws := newBackendServer(t, backend)
	useAWSIdentity(t, aws)
	config := smConfig(t, aws)
	alias := config.Aliases["billing"]
	alias.Tools = []string{tool, "billing.report"}
	config.Aliases["billing"] = alias
	other := baseAlias()
	other.Backend, other.SecretID, other.Tools = "aws", secretARNValue, []string{"crm.lookup"}
	config.Aliases["crm"] = other
	broker := newBroker(t, config)
	proxy, e := adapters.NewProxyExecutor(map[string]adapters.Target{target: {Kind: "http", URL: f.target.URL + "/invoke"}})
	if e != nil {
		t.Fatal(e)
	}
	d := orchestrator.Definition{Entry: orchestrator.Entry{ID: tool, Name: "billing lookup", Description: "Look up an invoice", Version: "1"}, Schema: json.RawMessage(`{"type":"object","properties":{"invoice":{"type":"string"}}}`), Target: target, RemoteName: "lookup", Effect: "read", SecretAliases: registryAliases}
	report := d
	report.ID, report.Name, report.SecretAliases = "billing.report", "billing report", []string{"billing"}
	report.Target = "reports"
	var agents []adapters.Agent
	var tools []adapters.RegisteredTool
	for _, s := range []orchestrator.Subject{alice, mallory} {
		agents = append(agents, adapters.Agent{TenantID: s.TenantID, ID: s.AgentID, Actors: []string{s.ActorID}, Revision: "1", Bindings: []orchestrator.Binding{{ToolID: tool, RemoteName: "lookup"}, {ToolID: "billing.report", RemoteName: "lookup"}}})
		tools = append(tools, adapters.RegisteredTool{TenantID: s.TenantID, Definition: d}, adapters.RegisteredTool{TenantID: s.TenantID, Definition: report})
	}
	registry, e := adapters.NewMemoryRegistry(adapters.Snapshot{Agents: agents, Tools: tools})
	if e != nil {
		t.Fatal(e)
	}
	queue, _ := orchestrator.NewAuditQueue(64, f.audit)
	f.audit.queue = queue
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { queue.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	core, e := orchestrator.New(orchestrator.Options{Registry: registry, Executor: proxy, Secrets: broker, Observer: queue})
	if e != nil {
		t.Fatal(e)
	}
	f.server = &orchestrator.Server{Core: core, Auth: orchestrator.AuthenticatorFunc(func(_ context.Context, r *http.Request) (orchestrator.Subject, error) {
		if r.Header.Get("X-Test-User") == "mallory" {
			return mallory, nil
		}
		return alice, nil
	})}
	return f
}

func (f *flow) post(path, user, body string) (int, string) {
	w := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("X-Test-User", user)
	f.server.ServeHTTP(w, request)
	return w.Code, w.Body.String()
}

func (f *flow) grant(t *testing.T, user, alias, toolID string) (int, string, string) {
	t.Helper()
	status, body := f.post("/v1/get-vault", user, `{"alias":"`+alias+`","tool_id":"`+toolID+`","purpose":"invoice lookup"}`)
	var g orchestrator.VaultGrant
	_ = json.Unmarshal([]byte(body), &g)
	return status, body, g.Handle
}

func execute(handle string) string {
	return `{"tool_id":"` + tool + `","version":"1","arguments":{"invoice":"42"},"secret_handles":["` + handle + `"]}`
}

func TestEndToEndSecretNeverReachesTheModelOrAudit(t *testing.T) {
	f := newFlow(t, answer(200, secretString(testValue)), []string{"billing"})
	status, body, handle := f.grant(t, "alice", "billing", tool)
	if status != 200 || handle == "" || strings.Contains(body, testValue) {
		t.Fatal(status, body)
	}
	status, body = f.post("/v1/execute", "alice", execute(handle))
	if status != 200 || strings.Contains(body, testValue) || !strings.Contains(body, "[REDACTED]") {
		t.Fatal("model response", status, body)
	}
	if len(f.seen) != 1 || f.headers[0].Get("X-Api-Key") != testValue || strings.Contains(f.seen[0], testValue) || strings.Contains(f.seen[0], "kvh_") {
		t.Fatal("injection", f.seen, f.headers)
	}
	// Replay: refused uniformly, the target is not called again.
	replayStatus, replay := f.post("/v1/execute", "alice", execute(handle))
	if replayStatus != 503 || replay != `{"code":"unavailable","message":"secret handle unavailable"}`+"\n" || len(f.seen) != 1 {
		t.Fatal(replayStatus, replay)
	}
	all, list := f.audit.all()
	for deadline := time.Now().Add(2 * time.Second); len(list) < 6 && time.Now().Before(deadline); all, list = f.audit.all() {
		time.Sleep(5 * time.Millisecond)
	}
	if strings.Contains(all, testValue) || strings.Contains(all, handle) || strings.Contains(all, handle[4:20]) {
		t.Fatal("audit leaked a value or a handle", all)
	}
	var components []string
	for _, event := range list {
		components = append(components, event.Component+":"+event.Outcome)
	}
	if strings.Join(components, ",") != "secret-grant:granted,secret-consume:consumed,secret-resolve:resolved,tool-execution:ok,secret-consume:rejected,tool-execution:unavailable" {
		t.Fatal(components)
	}
	// Exported spans are built from the same events and carry no value.
	var exported strings.Builder
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		exported.Write(body)
	}))
	defer collector.Close()
	exporter, e := orchestrator.NewOTLPExporter(orchestrator.OTLPConfig{Endpoint: collector.URL, AllowHTTP: true}, collector.Client())
	if e != nil {
		t.Fatal(e)
	}
	for _, event := range list {
		exporter.Observe(event)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	exporter.Run(ctx)
	if exported.Len() == 0 || strings.Contains(exported.String(), testValue) || strings.Contains(exported.String(), "kvh_") {
		t.Fatal("span export", exported.String())
	}
}

// S01: an alias unknown to the operator, one the registry does not grant, one
// that does not allow the tool, and a tool of another target all answer with
// byte-identical responses.
func TestEndToEndRefusalsAreByteIdentical(t *testing.T) {
	f := newFlow(t, answer(200, secretString(testValue)), []string{"billing", "crm", "ghost"})
	cases := map[string][2]string{
		"alias unknown to the operator":    {"ghost", tool},
		"alias not granted by registry":    {"payroll", tool},
		"alias does not allow the tool":    {"crm", tool},
		"tool on a target not in the list": {"billing", "billing.report"},
		"tool not bound":                   {"billing", "admin.tool"},
	}
	var reference string
	for name, test := range cases {
		status, body, handle := f.grant(t, "alice", test[0], test[1])
		if status != 200 || handle != "" {
			t.Fatal(name, status, body)
		}
		if reference == "" {
			reference = body
		}
		if body != reference || body != `{"state":"unavailable"}`+"\n" {
			t.Fatal(name, body)
		}
	}
}

func TestEndToEndCrossTenantAndArgumentHandles(t *testing.T) {
	f := newFlow(t, answer(200, secretString(testValue)), []string{"billing"})
	_, _, handle := f.grant(t, "alice", "billing", tool)
	// A handle placed in the tool arguments is refused and never injected.
	status, body := f.post("/v1/execute", "alice", `{"tool_id":"`+tool+`","version":"1","arguments":{"invoice":"`+handle+`"}}`)
	if status != 400 || len(f.seen) != 0 {
		t.Fatal(status, body)
	}
	// Another tenant presenting the handle is refused and burns it.
	if status, body = f.post("/v1/execute", "mallory", execute(handle)); status != 503 || len(f.seen) != 0 {
		t.Fatal("cross-tenant", status, body)
	}
	if status, _ = f.post("/v1/execute", "alice", execute(handle)); status != 503 || len(f.seen) != 0 {
		t.Fatal("handle not burned after a cross-tenant attempt")
	}
	// The vendor error (which here echoes the value) never reaches the caller.
	g := newFlow(t, answer(400, `{"__type":"AccessDeniedException","Message":"`+testValue+`"}`), []string{"billing"})
	_, _, handle = g.grant(t, "alice", "billing", tool)
	if status, body = g.post("/v1/execute", "alice", execute(handle)); status != 503 || strings.Contains(body, testValue) || strings.Contains(body, "AccessDenied") || len(g.seen) != 0 {
		t.Fatal(status, body)
	}
}
