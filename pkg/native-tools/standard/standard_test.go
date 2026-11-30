package standard

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

var subject = orchestrator.Subject{TenantID: "acme", ActorID: "ana", AgentID: "frontend", SessionID: "chat-1"}

type validator struct {
	mu       sync.Mutex
	requests []map[string]any
	headers  []http.Header
	status   int
	answer   string
	server   *httptest.Server
}

func newValidator(t *testing.T) *validator {
	v := &validator{status: 200, answer: `{"checks":["eslint"],"violations":[]}`}
	v.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var request map[string]any
		_ = json.Unmarshal(body, &request)
		v.mu.Lock()
		v.requests, v.headers = append(v.requests, request), append(v.headers, r.Header.Clone())
		status, answer := v.status, v.answer
		v.mu.Unlock()
		if status == 302 {
			w.Header().Set("Location", "/elsewhere")
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(v.server.Close)
	return v
}

func (v *validator) set(status int, answer string) {
	v.mu.Lock()
	v.status, v.answer = status, answer
	v.mu.Unlock()
}

func (v *validator) calls() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.requests)
}

func tokenFile(t *testing.T) string {
	path := filepath.Join(t.TempDir(), "token")
	if e := os.WriteFile(path, []byte(strings.Repeat("v", 40)), 0o600); e != nil {
		t.Fatal(e)
	}
	return path
}

func config(t *testing.T, url string) Config {
	return Config{ValidatorURL: url, ServiceTokenFile: tokenFile(t), Profiles: map[string]Profile{
		"frontend-react": {Checks: []string{"eslint", "prettier"}, Mode: ModeEnforce, Agents: []string{"frontend"}, Enforce: []Guard{
			{ToolID: "repo.write_file", PathPointer: "/path", ContentPointer: "/content"},
			{ToolID: "repo.open_pr", FilesPointer: "/changes/files"},
		}},
		"docs": {Checks: []string{"prettier"}},
	}}
}

func service(t *testing.T, v *validator) *Service {
	s, e := New(config(t, v.server.URL+"/"), egress.Config{}, "dev")
	if e != nil {
		t.Fatal(e)
	}
	return s
}

var tsx = []orchestrator.StandardFile{{Path: "src/App.tsx", Content: "export const App = () => <div/>;\n"}}

func TestCheckSendsTheProfileChecksAndReports(t *testing.T) {
	v := newValidator(t)
	v.set(200, `{"checks":["eslint","prettier"],"violations":[
		{"file":"src/App.tsx","line":1,"column":8,"check":"eslint","rule":"react/no-danger","severity":"error","message":"no dangerouslySetInnerHTML"},
		{"file":"src/App.tsx","line":2,"check":"prettier","severity":"warning","message":"`+strings.Repeat("m", 600)+`"}]}`)
	out, e := service(t, v).Check(t.Context(), subject, orchestrator.StandardRequest{Profile: "frontend-react", Files: tsx})
	if e != nil || !out.OK || out.Passed || out.Mode != ModeEnforce || len(*out.Violations) != 2 || len((*out.Violations)[1].Message) != maxMessageBytes {
		t.Fatalf("%+v %v", out, e)
	}
	request, header := v.requests[0], v.headers[0]
	if request["profile"] != "frontend-react" || len(request["checks"].([]any)) != 2 || header.Get(TokenHeader) != strings.Repeat("v", 40) || header.Get("X-KTO-Environment") != "dev" {
		t.Fatal(request, header)
	}
	v.set(200, `{"violations":[{"file":"src/App.tsx","check":"prettier","severity":"warning","message":"format"}]}`)
	if out, _ = service(t, v).Check(t.Context(), subject, orchestrator.StandardRequest{Profile: "docs", Files: tsx}); !out.Passed || out.Mode != ModeAdvise {
		t.Fatal("warnings must not fail a check", out)
	}
}

func TestProfilesAreScopedToAgents(t *testing.T) {
	s := service(t, newValidator(t))
	other := subject
	other.AgentID = "support"
	out, _ := s.Check(t.Context(), other, orchestrator.StandardRequest{Profile: "frontend-react", Files: tsx})
	if out.Error != "unknown_profile" || strings.Contains(out.Message, "frontend-react") || !strings.Contains(out.Message, "docs") {
		t.Fatal(out)
	}
}

func TestFilesAreBounded(t *testing.T) {
	v := newValidator(t)
	s := service(t, v)
	many := make([]orchestrator.StandardFile, orchestrator.MaxStandardFiles+1)
	for i := range many {
		many[i] = orchestrator.StandardFile{Path: "f" + strings.Repeat("x", i) + ".js", Content: "x"}
	}
	big := strings.Repeat("a", orchestrator.MaxStandardFileBytes)
	for name, files := range map[string][]orchestrator.StandardFile{
		"none":      nil,
		"too many":  many,
		"traversal": {{Path: "../etc/passwd", Content: "x"}},
		"absolute":  {{Path: "/etc/passwd", Content: "x"}},
		"inner ..":  {{Path: "a/../../b.js", Content: "x"}},
		"duplicate": {{Path: "a.js", Content: "x"}, {Path: "a.js", Content: "y"}},
		"too large": {{Path: "a.js", Content: big + "a"}},
		"not utf8":  {{Path: "a.js", Content: "\xff"}},
		"total":     {{Path: "a.js", Content: big}, {Path: "b.js", Content: big}},
	} {
		if out, _ := s.Check(t.Context(), subject, orchestrator.StandardRequest{Profile: "docs", Files: files}); out.Error != "invalid_files" {
			t.Fatal(name, out)
		}
	}
	if v.calls() != 0 {
		t.Fatal("invalid files reached the validator")
	}
}

func TestValidatorFailuresAreErrors(t *testing.T) {
	v := newValidator(t)
	s := service(t, v)
	for name, c := range map[string]struct {
		status int
		answer string
	}{
		"status":         {500, `{}`},
		"redirect":       {302, `{}`},
		"json":           {200, `{`},
		"too large":      {200, strings.Repeat(" ", maxResponseBytes+1)},
		"foreign file":   {200, `{"violations":[{"file":"other.js","check":"prettier","severity":"error","message":"x"}]}`},
		"foreign check":  {200, `{"violations":[{"file":"src/App.tsx","check":"semgrep","severity":"error","message":"x"}]}`},
		"severity":       {200, `{"violations":[{"file":"src/App.tsx","check":"prettier","severity":"fatal","message":"x"}]}`},
		"negative line":  {200, `{"violations":[{"file":"src/App.tsx","line":-1,"check":"prettier","severity":"error","message":"x"}]}`},
		"long rule name": {200, `{"violations":[{"file":"src/App.tsx","rule":"` + strings.Repeat("r", 129) + `","check":"prettier","severity":"error","message":"x"}]}`},
	} {
		v.set(c.status, c.answer)
		if _, e := s.Check(t.Context(), subject, orchestrator.StandardRequest{Profile: "docs", Files: tsx}); orchestrator.Code(e) != "unavailable" {
			t.Fatal(name, e)
		}
	}
	s.config.ServiceTokenFile = "/nonexistent"
	if _, e := s.Check(t.Context(), subject, orchestrator.StandardRequest{Profile: "docs", Files: tsx}); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	down, _ := New(config(t, "http://127.0.0.1:1"), egress.Config{}, "")
	if _, e := down.Check(t.Context(), subject, orchestrator.StandardRequest{Profile: "docs", Files: tsx}); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := down.Check(ctx, subject, orchestrator.StandardRequest{Profile: "docs", Files: tsx}); e != context.Canceled {
		t.Fatal(e)
	}
}

func TestViolationsAreTruncated(t *testing.T) {
	v := newValidator(t)
	items := make([]string, orchestrator.MaxStandardViolations+5)
	for i := range items {
		items[i] = `{"file":"src/App.tsx","check":"prettier","severity":"warning","message":"x"}`
	}
	items[len(items)-1] = `{"file":"src/App.tsx","check":"prettier","severity":"error","message":"last"}`
	v.set(200, `{"violations":[`+strings.Join(items, ",")+`]}`)
	out, _ := service(t, v).Check(t.Context(), subject, orchestrator.StandardRequest{Profile: "docs", Files: tsx})
	if !out.Truncated || len(*out.Violations) != orchestrator.MaxStandardViolations || out.Passed {
		t.Fatal("an error past the limit must still fail the check", out.Truncated, out.Passed)
	}
}

func TestEnforceReadsTheGuardedContent(t *testing.T) {
	v := newValidator(t)
	s := service(t, v)
	if out, e := s.Enforce(t.Context(), subject, "repo.read_file", json.RawMessage(`{}`)); out != nil || e != nil {
		t.Fatal("an unguarded tool must not be checked")
	}
	out, e := s.Enforce(t.Context(), subject, "repo.write_file", json.RawMessage(`{"path":"src/App.tsx","content":"x"}`))
	if e != nil || out == nil || !out.OK || out.Profile != "frontend-react" {
		t.Fatal(out, e)
	}
	files := v.requests[0]["files"].([]any)[0].(map[string]any)
	if files["path"] != "src/App.tsx" || files["content"] != "x" {
		t.Fatal(files)
	}
	out, _ = s.Enforce(t.Context(), subject, "repo.open_pr", json.RawMessage(`{"changes":{"files":[{"path":"a.css","content":"a{}"},{"path":"b/c~d.js","content":"1"}]}}`))
	if !out.OK || v.calls() != 2 {
		t.Fatal(out)
	}
	checkContentNotFound(t, s)
	if out, _ := s.Enforce(t.Context(), subject, "repo.write_file", json.RawMessage(`{"path":"../x","content":"y"}`)); out.Error != "invalid_files" {
		t.Fatal(out)
	}
	v.set(500, `{}`)
	if _, e := s.Enforce(t.Context(), subject, "repo.write_file", json.RawMessage(`{"path":"a.js","content":"y"}`)); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
}

// checkContentNotFound sends guarded calls whose content is missing or of
// the wrong shape: each is refused without reaching the validator.
func checkContentNotFound(t *testing.T, s *Service) {
	t.Helper()
	for name, c := range map[string]struct{ tool, args string }{
		"not json":      {"repo.write_file", `{`},
		"no content":    {"repo.write_file", `{"path":"a.js"}`},
		"content type":  {"repo.write_file", `{"path":"a.js","content":1}`},
		"files missing": {"repo.open_pr", `{"changes":{}}`},
		"files empty":   {"repo.open_pr", `{"changes":{"files":[]}}`},
		"files shape":   {"repo.open_pr", `{"changes":{"files":"x"}}`},
	} {
		if out, e := s.Enforce(t.Context(), subject, c.tool, json.RawMessage(c.args)); e != nil || out.Error != "content_not_found" {
			t.Fatal(name, out, e)
		}
	}
}

func TestResolvePointer(t *testing.T) {
	var document any
	_ = json.Unmarshal([]byte(`{"a/b":{"~k":[10,{"x":"y"}]}}`), &document)
	if value, ok := resolve(document, "/a~1b/~0k/1/x"); !ok || value != "y" {
		t.Fatal(value)
	}
	for _, pointer := range []string{"/missing", "/a~1b/~0k/9", "/a~1b/~0k/x", "/a~1b/~0k/0/deeper"} {
		if _, ok := resolve(document, pointer); ok {
			t.Fatal(pointer)
		}
	}
}

func TestConfigValidation(t *testing.T) {
	valid := config(t, "http://validator:8080")
	if guarded, e := valid.Validate(); e != nil || guarded["repo.open_pr"] != "frontend-react" {
		t.Fatal(guarded, e)
	}
	mutate := func(change func(*Config)) Config {
		c := config(t, "http://validator:8080")
		change(&c)
		return c
	}
	profile := func(p Profile) func(*Config) { return func(c *Config) { c.Profiles["x"] = p } }
	for i, bad := range []Config{
		mutate(func(c *Config) { c.ValidatorURL = "ftp://x" }),
		mutate(func(c *Config) { c.ValidatorURL = "http://u@x" }),
		mutate(func(c *Config) { c.ServiceTokenFile = "" }),
		mutate(func(c *Config) { c.Profiles = nil }),
		mutate(func(c *Config) { c.Profiles["Bad_Name"] = Profile{Checks: []string{"eslint"}} }),
		mutate(profile(Profile{})),
		mutate(profile(Profile{Checks: []string{"eslint", "eslint"}})),
		mutate(profile(Profile{Checks: []string{"tsc"}})),
		mutate(profile(Profile{Checks: []string{"eslint"}, Mode: "strict"})),
		mutate(profile(Profile{Checks: []string{"eslint"}, Agents: make([]string, orchestrator.MaxScheduleAgents+1)})),
		mutate(profile(Profile{Checks: []string{"eslint"}, Agents: []string{""}})),
		mutate(profile(Profile{Checks: []string{"eslint"}, Enforce: []Guard{{ToolID: "t", FilesPointer: "/f"}}})),
		mutate(profile(Profile{Checks: []string{"eslint"}, Mode: ModeEnforce, Enforce: make([]Guard, maxGuards+1)})),
		mutate(profile(Profile{Checks: []string{"eslint"}, Mode: ModeEnforce, Enforce: []Guard{{ToolID: "t"}}})),
		mutate(profile(Profile{Checks: []string{"eslint"}, Mode: ModeEnforce, Enforce: []Guard{{ToolID: "t", PathPointer: "/p", ContentPointer: "/c", FilesPointer: "/f"}}})),
		mutate(profile(Profile{Checks: []string{"eslint"}, Mode: ModeEnforce, Enforce: []Guard{{ToolID: "t", PathPointer: "p", ContentPointer: "/c"}}})),
		mutate(profile(Profile{Checks: []string{"eslint"}, Mode: ModeEnforce, Enforce: []Guard{{ToolID: "repo.write_file", FilesPointer: "/f"}}})),
	} {
		if _, e := bad.Validate(); e == nil {
			t.Fatal(i)
		}
	}
	if _, e := New(mutate(func(c *Config) { c.ValidatorURL = "" }), egress.Config{}, ""); e == nil {
		t.Fatal("invalid config accepted")
	}
	if _, e := New(valid, egress.Config{CAFile: "/nonexistent"}, ""); e == nil {
		t.Fatal("invalid outbound accepted")
	}
	if _, e := New(valid, egress.Config{Direct: true}, ""); e != nil {
		t.Fatal(e)
	}
}

func TestMetricsCountChecksAndEnforcements(t *testing.T) {
	v := newValidator(t)
	s := service(t, v)
	_, _ = s.Check(t.Context(), subject, orchestrator.StandardRequest{Profile: "docs", Files: tsx})
	_, _ = s.Check(t.Context(), subject, orchestrator.StandardRequest{Profile: "unknown", Files: tsx})
	_, _ = s.Enforce(t.Context(), subject, "repo.write_file", json.RawMessage(`{}`))
	v.set(200, `{"violations":[{"file":"a.js","check":"eslint","severity":"error","message":"x"}]}`)
	_, _ = s.Enforce(t.Context(), subject, "repo.write_file", json.RawMessage(`{"path":"a.js","content":"x"}`))
	v.set(500, `{}`)
	_, _ = s.Enforce(t.Context(), subject, "repo.write_file", json.RawMessage(`{"path":"a.js","content":"x"}`))
	_, _ = s.Enforce(t.Context(), subject, "unguarded", json.RawMessage(`{}`))
	var out strings.Builder
	s.WriteMetrics(&out)
	for _, line := range []string{
		`tool_orchestrator_standard_checks_total{operation="check",result="passed"} 1`,
		`tool_orchestrator_standard_checks_total{operation="check",result="refused"} 1`,
		`tool_orchestrator_standard_checks_total{operation="enforce",result="refused"} 1`,
		`tool_orchestrator_standard_checks_total{operation="enforce",result="violations"} 1`,
		`tool_orchestrator_standard_checks_total{operation="enforce",result="error"} 1`,
		`tool_orchestrator_standard_checks_total{operation="enforce",result="passed"} 0`,
	} {
		if !strings.Contains(out.String(), line) {
			t.Fatal(line, out.String())
		}
	}
}
