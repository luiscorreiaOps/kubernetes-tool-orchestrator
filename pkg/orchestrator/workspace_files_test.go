package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeFiles struct {
	executeFunc
	mu      sync.Mutex
	files   map[string][]byte
	limit   int64
	enabled bool
	fail    error
	replace bool
}

func (f *fakeFiles) WorkspaceFileLimit(Definition) (int64, bool) { return f.limit, f.enabled }
func (f *fakeFiles) UploadWorkspaceFile(_ context.Context, _ Subject, _ Definition, name string, size int64, body io.Reader, replace bool) error {
	data, err := io.ReadAll(body)
	if err != nil || int64(len(data)) != size {
		return fail(codeInvalidArguments, "short upload")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.files[name] = data
	f.replace = replace
	return f.fail
}
func (f *fakeFiles) DownloadWorkspaceFile(_ context.Context, _ Subject, _ Definition, name string, w io.Writer) error {
	if f.fail != nil {
		return f.fail
	}
	_, _ = w.Write(f.files[name])
	return nil
}
func (f *fakeFiles) ListWorkspaceFiles(context.Context, Subject, Definition) (json.RawMessage, error) {
	if f.fail != nil {
		return nil, f.fail
	}
	return json.RawMessage(`{"entries":[{"path":"a.bin","bytes":3}]}`), nil
}

func filesServer(t *testing.T, files *fakeFiles, events *[]Event, change func(*Options)) *Server {
	t.Helper()
	var mu sync.Mutex
	c := fixture(t, nil, func(o *Options) {
		o.Executor = files
		o.Policy = policyFunc(func(context.Context, Subject, Definition, json.RawMessage) error { return nil })
		o.Observer = ObserverFunc(func(e Event) { mu.Lock(); defer mu.Unlock(); *events = append(*events, e) })
		if change != nil {
			change(o)
		}
	})
	return &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
}

func filesRequest(s *Server, method, query string, body io.Reader) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, workspaceFilesPath+"?tool_id=id-a&version=1"+query, body)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestWorkspaceFilesUploadDownloadAndList(t *testing.T) {
	var events []Event
	files := &fakeFiles{files: map[string][]byte{}, limit: 8, enabled: true}
	s := filesServer(t, files, &events, nil)
	binary := []byte{0, 0xff, '+'}
	if w := filesRequest(s, http.MethodPut, "&path=a.bin", bytes.NewReader(binary)); w.Code != 201 || !strings.Contains(w.Body.String(), `"bytes":3`) {
		t.Fatal(w.Code, w.Body.String())
	}
	w := filesRequest(s, http.MethodGet, "&path=a.bin", nil)
	if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), binary) || w.Header().Get("Content-Length") != "3" || w.Header().Get("Content-Type") != "application/octet-stream" {
		t.Fatal(w.Code, w.Body.Bytes(), w.Header())
	}
	if w = filesRequest(s, http.MethodGet, "", nil); w.Code != 200 || !strings.Contains(w.Body.String(), `"a.bin"`) {
		t.Fatal(w.Code, w.Body.String())
	}
	operations := map[string]bool{}
	for _, e := range events {
		if e.Component == workspaceFilesComponent && e.Outcome == "ok" && e.ToolID != "" && e.InvocationID != "" {
			operations[e.Operation] = true
		}
	}
	if len(operations) != 3 || files.replace {
		t.Fatal("transfer audit missing", events)
	}
	if w = filesRequest(s, http.MethodPut, "&path=a.bin&replace=true", bytes.NewReader([]byte("new"))); w.Code != 201 || !files.replace || string(files.files["a.bin"]) != "new" {
		t.Fatal(w.Code, w.Body.String())
	}
	if last := events[len(events)-1]; last.Operation != "replace" || last.Outcome != "ok" {
		t.Fatal("replace audit", last)
	}
	for _, query := range []string{"&path=a.bin&replace=yes", "&path=a.bin&replace=true&replace=true"} {
		if w = filesRequest(s, http.MethodPut, query, bytes.NewReader([]byte("x"))); w.Code != 400 {
			t.Fatal(query, w.Code)
		}
	}
	if w = filesRequest(s, http.MethodGet, "&path=a.bin&replace=true", nil); w.Code != 400 {
		t.Fatal("replace on GET", w.Code)
	}
}

func TestWorkspaceFilesRejections(t *testing.T) {
	var events []Event
	files := &fakeFiles{files: map[string][]byte{}, limit: 4, enabled: true}
	s := filesServer(t, files, &events, nil)
	chunked := httptest.NewRequest(http.MethodPut, workspaceFilesPath+"?tool_id=id-a&version=1&path=x", strings.NewReader("data"))
	chunked.ContentLength = -1
	w := httptest.NewRecorder()
	s.ServeHTTP(w, chunked)
	if w.Code != 411 {
		t.Fatal("upload without a declared size accepted", w.Code)
	}
	if w = filesRequest(s, http.MethodPut, "&path=x", strings.NewReader("too large")); w.Code != 413 {
		t.Fatal(w.Code)
	}
	for _, query := range []string{"&path=x&version=", "&path=" + strings.Repeat("p", maxWorkspacePathBytes+1)} {
		r := httptest.NewRequest(http.MethodGet, workspaceFilesPath+"?tool_id=id-a"+query, nil)
		w = httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != 400 {
			t.Fatal(query, w.Code)
		}
	}
	files.fail = fail(codeUnavailable, "storage")
	for _, method := range []string{http.MethodGet + " &path=x", http.MethodGet + " ", http.MethodPut + " &path=y"} {
		parts := strings.SplitN(method, " ", 2)
		if w = filesRequest(s, parts[0], parts[1], strings.NewReader("ab")); w.Code != 503 {
			t.Fatal(method, w.Code)
		}
	}
	files.enabled = false
	if w = filesRequest(s, http.MethodGet, "", nil); w.Code != 403 {
		t.Fatal("files served while disabled", w.Code)
	}
	failed := 0
	for _, e := range events {
		if e.Component == workspaceFilesComponent && e.Outcome != "ok" {
			failed++
		}
	}
	if failed == 0 {
		t.Fatal("failed transfers not audited")
	}
}

func TestWorkspaceFilesAuthorization(t *testing.T) {
	var events []Event
	files := &fakeFiles{files: map[string][]byte{}, limit: 4, enabled: true}
	writer := definition
	writer.Effect = "write"
	s := filesServer(t, files, &events, func(o *Options) {
		o.Registry = &fakeRegistry{definition: func(string) (Definition, error) { return writer, nil }}
		o.Policy = policyFunc(func(_ context.Context, _ Subject, _ Definition, arguments json.RawMessage) error {
			if !strings.Contains(string(arguments), `"operation":"upload"`) {
				return errors.New("policy did not receive the operation")
			}
			return fail(codeForbidden, "approval required")
		})
	})
	if w := filesRequest(s, http.MethodPut, "&path=x", strings.NewReader("ab")); w.Code != 403 || len(s.Core.pending) != 0 {
		t.Fatal("write-effect upload not authorized by policy, or slot leaked", w.Code, len(s.Core.pending))
	}
	r := httptest.NewRequest(http.MethodGet, workspaceFilesPath+"?tool_id=unbound&version=1", nil)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatal("unbound tool served", w.Code)
	}
	for len(s.Core.pending) < cap(s.Core.pending) {
		s.Core.pending <- struct{}{}
	}
	if w = filesRequest(s, http.MethodGet, "", nil); w.Code != 429 {
		t.Fatal("transfer bypassed admission", w.Code)
	}
}

func TestWorkspaceFilesNotServedByOtherExecutors(t *testing.T) {
	c := fixture(t, nil, nil)
	s := &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	if w := filesRequest(s, http.MethodGet, "", nil); w.Code != 404 {
		t.Fatal(w.Code)
	}
	if w := filesRequest(s, http.MethodDelete, "", nil); w.Code != 405 {
		t.Fatal(w.Code)
	}
}

func TestWorkspaceFileDispatchAndAudit(t *testing.T) {
	var events []Event
	files := &fakeFiles{files: map[string][]byte{}, limit: 8, enabled: true}
	queue, _ := NewAuditQueue(1, ObserverFunc(func(Event) {}))
	guardCalls := 0
	allow := false
	var lastArgs string
	s := filesServer(t, files, &events, func(o *Options) {
		o.AuditRequired, o.AuditWritesOnly, o.Observer = true, true, queue
		o.DispatchGuard = dispatchGuardFunc(func(_ context.Context, _ Subject, tool Definition, args json.RawMessage) (time.Time, error) {
			guardCalls++
			lastArgs = string(args)
			// The guard sees the tool's declared effect and the operation.
			if tool.Effect != definition.Effect || !strings.Contains(lastArgs, `"operation":"upload"`) || !strings.Contains(lastArgs, `"size_bytes":3`) {
				t.Fatal(tool.Effect, lastArgs)
			}
			if !allow {
				return time.Time{}, errors.New("approval denied")
			}
			return time.Now().Add(time.Second), nil
		})
	})
	request := func(path, body, digest string) int {
		r := httptest.NewRequest(http.MethodPut, workspaceFilesPath+"?tool_id=id-a&version=1&path="+path, strings.NewReader(body))
		if digest != "" {
			r.Header.Set("X-Workspace-Content-SHA256", digest)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w.Code
	}
	const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	// Audit capacity is reserved before anything else: a full queue refuses.
	queue.Observe(Event{})
	if status := request("example.txt", "abc", digest); status != 503 || guardCalls != 0 || len(files.files) != 0 {
		t.Fatal(status, guardCalls, files.files)
	}
	<-queue.events
	// A malformed digest is rejected before the guard.
	if status := request("example.txt", "", digest); status != 400 || guardCalls != 0 {
		t.Fatal(status, guardCalls)
	}
	<-queue.events
	duplicate := httptest.NewRequest(http.MethodPut, workspaceFilesPath+"?tool_id=id-a&version=1&path=example.txt", strings.NewReader("abc"))
	duplicate.Header.Add("X-Workspace-Content-SHA256", digest)
	duplicate.Header.Add("X-Workspace-Content-SHA256", digest)
	recorder := httptest.NewRecorder()
	if s.ServeHTTP(recorder, duplicate); recorder.Code != 400 || guardCalls != 0 {
		t.Fatal("duplicate digest header", recorder.Code, guardCalls)
	}
	<-queue.events
	// The guard runs for every upload and can deny it.
	if status := request("example.txt", "abc", digest); status != 403 || guardCalls != 1 || len(files.files) != 0 || !strings.Contains(lastArgs, `"content_sha256":"`+digest+`"`) {
		t.Fatal(status, guardCalls, files.files, lastArgs)
	}
	<-queue.events
	allow = true
	// Content that does not match the approved digest is never committed.
	if status := request("example.txt", "xyz", digest); status != 400 || len(files.files) != 0 {
		t.Fatal(status, files.files)
	}
	<-queue.events
	if status := request("example.txt", "abc", digest); status != 201 || string(files.files["example.txt"]) != "abc" {
		t.Fatal(status, files.files)
	}
	if event := <-queue.events; event.Outcome != "ok" || event.Operation != "upload" {
		t.Fatal(event)
	}
	// Without a digest (existing clients) the upload still goes through the
	// guard and audit, which see no content_sha256.
	if status := request("other.txt", "def", ""); status != 201 || string(files.files["other.txt"]) != "def" || strings.Contains(lastArgs, "content_sha256") {
		t.Fatal(status, files.files, lastArgs)
	}
	if event := <-queue.events; event.Outcome != "ok" {
		t.Fatal(event)
	}
	if emit, err := (&Core{}).transferAudit("read"); emit != nil || err != nil {
		t.Fatal(err)
	}
	observeTransfer(nil, t.Context(), subject, "id", "list", time.Now(), 0, nil)
}

func TestWorkspaceTransferRechecksBindingAfterAdmission(t *testing.T) {
	var events []Event
	files := &fakeFiles{files: map[string][]byte{}, limit: 8, enabled: true}
	calls := 0
	s := filesServer(t, files, &events, func(o *Options) {
		o.Registry = &fakeRegistry{bindings: func() (AgentBindings, error) {
			calls++
			if calls == 1 {
				return AgentBindings{"1", []Binding{{"id-a", "echo"}}}, nil
			}
			return AgentBindings{"2", nil}, nil
		}}
	})
	if w := filesRequest(s, http.MethodGet, "&path=a.bin", nil); w.Code != 409 || len(s.Core.pending) != 0 {
		t.Fatal(w.Code, w.Body.String())
	}
}
