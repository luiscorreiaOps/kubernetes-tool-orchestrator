package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/workspace"
	"golang.org/x/net/websocket"
)

func workspaceConfig() CLIConfig {
	c := cliConfig()
	c.Namespace = "tool-orchestrator-workspaces"
	c.ServiceAccount = "tool-orchestrator-workspace-sa"
	c.ExecutionBackend = "workspace"
	c.RuntimeClass = "reviewed-sandbox"
	c.MaxPodsPerUser = 2
	c.Workspace = &WorkspaceConfig{IdleSeconds: 60, LifetimeSeconds: 3600, AllowFiles: true}
	skill := c.Skills["approved"]
	skill.Commands = []string{"/bin/sh"}
	c.Skills["approved"] = skill
	return c
}

type workspaceFixture struct {
	mu           sync.Mutex
	objects      map[string]map[string]any
	directories  map[string]string
	server       *httptest.Server
	cli          *KubernetesCLI
	requests     []string
	frames       [][]byte
	pause        chan struct{}
	pauseStarted chan struct{}
}

func newWorkspaceFixture(t *testing.T, secure ...bool) *workspaceFixture {
	f := &workspaceFixture{objects: map[string]map[string]any{}, directories: map[string]string{}}
	f.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/exec") {
			command := r.URL.Query()["command"]
			if r.Header.Get("Authorization") != "Bearer controller-token" || len(command) < 2 || command[0] != "/workspace-runtime" {
				t.Error("incorrect exec control request")
			}
			args := command[1:]
			websocket.Server{Handshake: func(config *websocket.Config, _ *http.Request) error {
				config.Protocol = []string{"v5.channel.k8s.io"}
				return nil
			}, Handler: func(connection *websocket.Conn) {
				var payload []byte
				for {
					var frame []byte
					if err := websocket.Message.Receive(connection, &frame); err != nil {
						return
					}
					if slices.Equal(frame, []byte{255, 0}) {
						break
					}
					if len(frame) == 0 || frame[0] != 0 {
						t.Error("missing stdin channel")
						return
					}
					payload = append(payload, frame[1:]...)
				}
				if f.pause != nil {
					if f.pauseStarted != nil {
						close(f.pauseStarted)
					}
					<-f.pause
					return
				}
				if f.frames != nil {
					for _, reply := range f.frames {
						_ = websocket.Message.Send(connection, reply)
					}
					return
				}
				pod := strings.Split(r.URL.Path, "/")[6]
				f.mu.Lock()
				directory := f.directories[pod]
				f.mu.Unlock()
				if args[0] == "--request" {
					if _, err := workspace.Decode(payload); err != nil {
						t.Error(err)
						return
					}
				}
				var result bytes.Buffer
				code := workspace.Program(r.Context(), args, directory, bytes.NewReader(payload), &result)
				if args[0] == "--request" && code != 0 {
					t.Error("runner protocol failed")
					return
				}
				for raw := result.Bytes(); len(raw) > 0; {
					chunk := raw[:min(len(raw), 32<<10)]
					raw = raw[len(chunk):]
					_ = websocket.Message.Send(connection, append([]byte{1}, chunk...))
				}
				_ = websocket.Message.Send(connection, []byte{255, 1})
				status := `{"status":"Success"}`
				if code != 0 {
					status = `{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"` + strconv.Itoa(code) + `"}]}}`
				}
				_ = websocket.Message.Send(connection, append([]byte{3}, []byte(status)...))
			}}.ServeHTTP(w, r)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.requests = append(f.requests, r.Method+" "+r.URL.Path)
		path := r.URL.Path
		switch r.Method {
		case "POST":
			var object map[string]any
			if err := json.NewDecoder(r.Body).Decode(&object); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			metadata := object["metadata"].(map[string]any)
			name := metadata["name"].(string)
			path += "/" + name
			if _, exists := f.objects[path]; exists {
				w.WriteHeader(409)
				return
			}
			metadata["uid"] = "uid-" + name
			metadata["resourceVersion"] = "1"
			if object["kind"] == "Pod" {
				object["status"] = map[string]any{"phase": "Running", "containerStatuses": []any{map[string]bool{"ready": true}}}
				f.directories[name] = t.TempDir()
			}
			f.objects[path] = object
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(object)
		case "GET":
			if r.URL.Query().Has("labelSelector") {
				var items []any
				for key, object := range f.objects {
					if strings.HasPrefix(key, path+"/") {
						items = append(items, object)
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
				return
			}
			object, exists := f.objects[path]
			if !exists {
				w.WriteHeader(404)
				return
			}
			_ = json.NewEncoder(w).Encode(object)
		case "PATCH":
			var patch []map[string]any
			_ = json.NewDecoder(r.Body).Decode(&patch)
			object := f.objects[path]
			metadata := object["metadata"].(map[string]any)
			version, _ := strconv.Atoi(metadata["resourceVersion"].(string))
			metadata["resourceVersion"] = strconv.Itoa(version + 1)
			for _, operation := range patch {
				if operation["op"] == "test" {
					continue
				}
				key := strings.TrimPrefix(operation["path"].(string), "/metadata/annotations/")
				key = strings.ReplaceAll(key, "~1", "/")
				metadata["annotations"].(map[string]any)[key] = operation["value"]
			}
			_ = json.NewEncoder(w).Encode(object)
		case "DELETE":
			var options struct {
				Preconditions map[string]string `json:"preconditions"`
			}
			_ = json.NewDecoder(r.Body).Decode(&options)
			if object, exists := f.objects[path]; exists {
				metadata := object["metadata"].(map[string]any)
				for key, expected := range options.Preconditions {
					if metadata[key] != expected {
						w.WriteHeader(409)
						return
					}
				}
			}
			delete(f.objects, path)
			w.WriteHeader(200)
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	if len(secure) > 0 {
		f.server.StartTLS()
	} else {
		f.server.Start()
	}
	t.Cleanup(f.server.Close)
	f.cli = &KubernetesCLI{Config: workspaceConfig(), API: f.server.URL, Client: f.server.Client(), Token: func() (string, error) { return "controller-token", nil }}
	return f
}

func workspaceDefinition() orchestrator.Definition {
	return orchestrator.Definition{Target: "cli", RemoteName: "approved"}
}

func executeWorkspaceRequest(t *testing.T, k *KubernetesCLI, r workspace.Request) (workspace.Result, error) {
	t.Helper()
	raw, _ := json.Marshal(r)
	out, err := k.Execute(t.Context(), testSubject, workspaceDefinition(), raw, "")
	var result workspace.Result
	if err == nil {
		err = json.Unmarshal(out, &result)
	}
	return result, err
}

func TestWorkspaceCommandsFilesAndContextIsolation(t *testing.T) {
	f := newWorkspaceFixture(t)
	if err := normalizeCLIConfig(&f.cli.Config); err != nil {
		t.Fatal(err)
	}
	for _, r := range []workspace.Request{
		{Argv: []string{"/bin/sh", "-c", "printf first > earlier"}},
		{Argv: []string{"/bin/sh", "-c", "cat earlier"}},
		{Operation: "import", Files: map[string][]byte{"input": []byte("hello")}},
		{Operation: "export", Paths: []string{"input", "earlier"}},
	} {
		out, err := executeWorkspaceRequest(t, f.cli, r)
		if err != nil || out.ExitCode != 0 {
			t.Fatal(out, err)
		}
		if r.Operation == "export" && string(out.Files["earlier"]) != "first" {
			t.Fatal(out)
		}
	}
	count := 0
	for path := range f.objects {
		if strings.Contains(path, "/pods/") {
			count++
		}
	}
	if count != 1 {
		t.Fatal("session was not reused", count)
	}
	other := testSubject
	other.SessionID = "other-chat"
	raw := json.RawMessage(`{"argv":["/bin/sh","-c","test ! -e earlier"]}`)
	if _, err := f.cli.Execute(t.Context(), other, workspaceDefinition(), raw, ""); err != nil {
		t.Fatal(err)
	}
	other.SessionID = "third-chat"
	if _, err := f.cli.Execute(t.Context(), other, workspaceDefinition(), raw, ""); err == nil {
		t.Fatal("user limit bypassed")
	}
	if _, err := f.cli.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	for path, object := range f.objects {
		if strings.Contains(path, "/pods/") {
			object["metadata"].(map[string]any)["annotations"].(map[string]any)[workspaceIdle] = "0"
		}
	}
	if count, err := f.cli.ReconcileOnce(t.Context()); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}

func TestWorkspaceValidation(t *testing.T) {
	for _, change := range []func(*CLIConfig){
		func(c *CLIConfig) { c.ExecutionBackend = "pod" }, func(c *CLIConfig) { c.RuntimeClass = "" }, func(c *CLIConfig) { c.Namespace = "tool-orchestrator-sessions" },
		func(c *CLIConfig) { c.Workspace.IdleSeconds = 59 }, func(c *CLIConfig) { c.Workspace.LifetimeSeconds = 30 }, func(c *CLIConfig) { c.Workspace.LifetimeSeconds = 3601 },
		func(c *CLIConfig) { c.Workspace.ProxyURL = "https://user:password@proxy.invalid" }, func(c *CLIConfig) { c.Workspace.ProxyURL = "://bad" }, func(c *CLIConfig) { c.Workspace.ProxyURL = "file:///tmp/proxy" },
		func(c *CLIConfig) { s := c.Skills["approved"]; s.Warm = &WarmPool{}; c.Skills["approved"] = s },
	} {
		c := workspaceConfig()
		change(&c)
		if normalizeCLIConfig(&c) == nil {
			t.Fatal("invalid workspace accepted")
		}
	}
	c := workspaceConfig()
	c.Workspace.ProxyURL = "http://proxy.internal.example:8080"
	c.Workspace.CAFile = "/etc/ssl/certs/ca-certificates.crt"
	if err := normalizeCLIConfig(&c); err != nil {
		t.Fatal(err)
	}
	k := &KubernetesCLI{Config: c}
	pod := k.workspacePod(testSubject, "approved", c.Skills["approved"], "key", sessionReservation{Name: "slot", UID: "uid"})
	b, _ := json.Marshal(pod)
	if strings.Contains(string(b), "Bearer") || !strings.Contains(string(b), "HTTPS_PROXY") {
		t.Fatal(string(b))
	}
	s := testSubject
	s.AgentID = "other"
	if workspaceID(testSubject, workspaceDefinition(), "image") == workspaceID(s, workspaceDefinition(), "image") {
		t.Fatal("agent scopes collide")
	}
}

func TestWorkspaceRejectsInvalidCallsBeforeAllocating(t *testing.T) {
	k := fakeCLI(func(*http.Request) (int, string, error) {
		t.Fatal("invalid call allocated resources")
		return 0, "", nil
	})
	k.Config = workspaceConfig()
	for _, raw := range []string{`{`, `{"argv":["not-approved"]}`, `{"operation":"import","files":{"../bad":"eA=="}}`} {
		if _, err := k.Execute(t.Context(), testSubject, workspaceDefinition(), json.RawMessage(raw), ""); err == nil {
			t.Fatal(raw)
		}
	}
	raw := json.RawMessage(`{"argv":["/bin/sh","-c","true"]}`)
	if _, err := k.Execute(t.Context(), testSubject, workspaceDefinition(), raw, "credential"); err == nil {
		t.Fatal("credential injected")
	}
	k.Config.Workspace.AllowFiles = false
	if _, err := k.Execute(t.Context(), testSubject, workspaceDefinition(), json.RawMessage(`{"operation":"export","paths":["a"]}`), ""); err == nil {
		t.Fatal("file policy bypassed")
	}
}

func TestWorkspaceStreamFailureDiscardsPod(t *testing.T) {
	f := newWorkspaceFixture(t)
	f.cli.WorkspaceCommand = func(context.Context, string, []byte) ([]byte, error) { return nil, errors.New("disconnected") }
	if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh", "-c", "true"}}); err == nil {
		t.Fatal("lost response accepted")
	}
	for path := range f.objects {
		if strings.Contains(path, "/pods/") {
			t.Fatal("uncertain session retained")
		}
	}
}

func TestWorkspaceStreamRejection(t *testing.T) {
	for _, frames := range [][][]byte{
		{{}}, {{2, 'e'}}, {{3, '{'}}, {{3, '{', '}'}}, {{4}}, {{1, '{'}, {3, '{', '"', 's', 't', 'a', 't', 'u', 's', '"', ':', '"', 'S', 'u', 'c', 'c', 'e', 's', 's', '"', '}'}},
		{append([]byte{1}, []byte(strings.Repeat("x", orchestrator.MaxResultBytes))...), {1, 'x'}},
	} {
		f := newWorkspaceFixture(t)
		f.frames = frames
		if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh", "-c", "true"}}); err == nil {
			t.Fatal("invalid stream accepted")
		}
	}
}

func TestWorkspaceLeaseFailures(t *testing.T) {
	for _, status := range []int{403, 409, 503} {
		k := fakeCLI(func(*http.Request) (int, string, error) { return status, `{}`, nil })
		k.Config = workspaceConfig()
		if _, err := k.workspaceLease(t.Context(), "name", "holder", "", 1); err == nil {
			t.Fatal(status)
		}
		if err := k.deleteWorkspaceLease(t.Context(), sessionReservation{Name: "name", UID: "uid"}); err == nil {
			t.Fatal(status)
		}
	}
	k := fakeCLI(func(*http.Request) (int, string, error) { return 0, "", errors.New("offline") })
	k.Config = workspaceConfig()
	if _, err := k.workspaceLease(t.Context(), "name", "holder", "", 1); err == nil {
		t.Fatal("offline lease")
	}
	if _, err := k.ensureWorkspace(t.Context(), testSubject, workspaceDefinition(), k.Config.Skills["approved"], "key"); orchestrator.Code(err) != "unavailable" {
		t.Fatal(err)
	}
}

func TestWorkspaceConfirmedTimeoutPreservesSession(t *testing.T) {
	f := newWorkspaceFixture(t)
	out, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh", "-c", "sleep 30"}})
	if err != nil || out.ExitCode != 124 {
		t.Fatal(out, err)
	}
	if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh", "-c", "printf reused"}}); err != nil {
		t.Fatal("confirmed timeout destroyed workspace", err)
	}
}

func TestWorkspaceFileRejectionPreservesEarlierFiles(t *testing.T) {
	f := newWorkspaceFixture(t)
	r := workspace.Request{Operation: "import", Files: map[string][]byte{"earlier": []byte("original")}}
	if _, err := executeWorkspaceRequest(t, f.cli, r); err != nil {
		t.Fatal(err)
	}
	out, err := executeWorkspaceRequest(t, f.cli, r)
	if err != nil || out.ErrorCode != "workspace_rejected" || out.ExitCode != 1 {
		t.Fatal(out, err)
	}
	out, err = executeWorkspaceRequest(t, f.cli, workspace.Request{Operation: "export", Paths: []string{"earlier"}})
	if err != nil || string(out.Files["earlier"]) != "original" {
		t.Fatal(out, err)
	}
}

func TestWorkspaceExecConfigurationFailures(t *testing.T) {
	f := newWorkspaceFixture(t)
	for _, api := range []string{"://invalid", "file:///tmp/kubernetes", "ftp://api.invalid"} {
		f.cli.API = api
		if _, err := f.cli.execWorkspace(t.Context(), "pod", nil); err == nil {
			t.Fatal(api)
		}
	}
	f.cli.API = f.server.URL
	for _, token := range []string{"", "unsafe\r\nheader"} {
		f.cli.Token = func() (string, error) { return token, nil }
		if _, err := f.cli.execWorkspace(t.Context(), "pod", nil); err == nil {
			t.Fatal("invalid controller identity")
		}
	}
	f.cli.Token = func() (string, error) { return "", errors.New("unreadable") }
	if _, err := f.cli.execWorkspace(t.Context(), "pod", nil); err == nil {
		t.Fatal("missing token")
	}
	f.cli.Token = func() (string, error) { return "controller-token", nil }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.cli.execWorkspace(ctx, "pod", nil); err == nil {
		t.Fatal("cancelled stream")
	}
}

func TestWorkspaceReconcileRejectsMalformedInventory(t *testing.T) {
	for _, body := range []string{`{`, `{"items":[{"metadata":{"name":"foreign","uid":"uid"}}]}`} {
		k := fakeCLI(func(*http.Request) (int, string, error) { return 200, body, nil })
		k.Config = workspaceConfig()
		if _, err := k.ReconcileOnce(t.Context()); err == nil {
			t.Fatal(body)
		}
	}
}

func TestWorkspaceReadinessFailures(t *testing.T) {
	for _, mode := range []string{"create", "get", "malformed", "completed", "expired", "renew", "pending"} {
		t.Run(mode, func(t *testing.T) {
			k := fakeCLI(func(r *http.Request) (int, string, error) {
				if r.Method == "POST" {
					if strings.Contains(r.URL.Path, "/pods") && mode == "create" {
						return 403, `{}`, nil
					}
					return 201, `{}`, nil
				}
				if r.Method == "PATCH" {
					return 403, `{}`, nil
				}
				if mode == "get" {
					return 403, `{}`, nil
				}
				if mode == "malformed" {
					return 200, `{`, nil
				}
				phase := "Running"
				if mode == "completed" {
					phase = "Succeeded"
				}
				if mode == "pending" {
					phase = "Pending"
				}
				expires := time.Now().Add(time.Hour).UnixMilli()
				if mode == "expired" {
					expires = 0
				}
				body := map[string]any{"metadata": map[string]any{"name": "workspace-key", "uid": "pod-uid", "labels": map[string]string{workspaceKey: "key"}, "annotations": map[string]string{workspaceExpires: strconv.FormatInt(expires, 10)}}, "status": map[string]any{"phase": phase, "containerStatuses": []any{map[string]bool{"ready": true}}}}
				raw, _ := json.Marshal(body)
				return 200, string(raw), nil
			})
			k.Config = workspaceConfig()
			ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel()
			if _, err := k.ensureWorkspace(ctx, testSubject, workspaceDefinition(), k.Config.Skills["approved"], "key"); err == nil {
				t.Fatal(mode)
			}
		})
	}
	k := fakeCLI(func(*http.Request) (int, string, error) { return 403, `{}`, nil })
	k.Config = workspaceConfig()
	if _, err := executeWorkspaceRequest(t, k, workspace.Request{Argv: []string{"/bin/sh"}}); err == nil {
		t.Fatal("failed command lock accepted")
	}
}

func TestWorkspaceReconcileFailureAndPagination(t *testing.T) {
	for _, mode := range []string{"idle", "slot", "delete", "release", "expired-lease", "page-limit", "cursor-limit", "pagination"} {
		t.Run(mode, func(t *testing.T) {
			k := fakeCLI(func(r *http.Request) (int, string, error) {
				leases := strings.Contains(r.URL.Path, "/leases")
				if r.Method == "POST" {
					return 201, `{"metadata":{"uid":"lock-uid"}}`, nil
				}
				if r.Method == "DELETE" {
					if mode == "delete" || (mode == "release" && leases) {
						return 403, `{}`, nil
					}
					return 200, `{}`, nil
				}
				list := map[string]any{"items": []any{}}
				if strings.Contains(mode, "limit") || (mode == "pagination" && r.URL.Query().Has("labelSelector") && !r.URL.Query().Has("continue")) {
					cursor := "next"
					if mode == "cursor-limit" {
						cursor = strings.Repeat("x", 2049)
					}
					list["metadata"] = map[string]string{"continue": cursor}
				} else if !leases || mode == "expired-lease" {
					annotations := map[string]string{workspaceExpires: "0", workspaceIdle: "0", workspaceSlot: "workspace-slot-" + strings.Repeat("a", 32) + "-0", workspaceSlotUID: "slot-uid"}
					if mode == "idle" {
						delete(annotations, workspaceIdle)
					}
					if mode == "slot" {
						delete(annotations, workspaceSlot)
					}
					name := "workspace-" + strings.Repeat("a", 40)
					if leases {
						name = "workspace-command-" + strings.Repeat("a", 40)
					}
					list["items"] = []any{map[string]any{"metadata": map[string]any{"name": name, "uid": "object-uid", "resourceVersion": "1", "labels": map[string]string{"app": workspaceApp, workspaceKey: strings.Repeat("a", 40)}, "annotations": annotations}}}
				}
				var output any = list
				if r.Method == "GET" && !r.URL.Query().Has("labelSelector") {
					output = list["items"].([]any)[0]
				}
				raw, _ := json.Marshal(output)
				return 200, string(raw), nil
			})
			k.Config = workspaceConfig()
			_, err := k.ReconcileOnce(t.Context())
			if (mode == "expired-lease" || mode == "pagination") != (err == nil) {
				t.Fatal(mode, err)
			}
		})
	}
}

func TestWorkspaceTLSAndCancelledStream(t *testing.T) {
	f := newWorkspaceFixture(t, true)
	if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh", "-c", "true"}}); err != nil {
		t.Fatal(err)
	}
	f.pause = make(chan struct{})
	f.pauseStarted = make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	raw, _ := json.Marshal(workspace.Request{Argv: []string{"/bin/sh"}})
	done := make(chan error, 1)
	go func() { _, err := f.cli.execWorkspace(ctx, "any-pod", raw); done <- err }()
	select {
	case <-f.pauseStarted:
		cancel()
	case err := <-done:
		t.Fatal("stream did not start", err)
	case <-time.After(5 * time.Second):
		t.Fatal("stream did not start")
	}
	err := <-done
	close(f.pause)
	if err == nil {
		t.Fatal("cancelled stream succeeded")
	}
}

func TestWorkspaceInputAndCleanupFailure(t *testing.T) {
	f := newWorkspaceFixture(t)
	previous := sendWorkspaceFrame
	t.Cleanup(func() { sendWorkspaceFrame = previous })
	sendWorkspaceFrame = func(*websocket.Conn, any) error { return errors.New("input closed") }
	if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh"}}); err == nil {
		t.Fatal("broken input accepted")
	}
	sendWorkspaceFrame = previous
	f.cli.Client = &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		if r.Method == "DELETE" && strings.Contains(r.URL.Path, "/leases/") {
			return nil, errors.New("cleanup unavailable")
		}
		return http.DefaultTransport.RoundTrip(r)
	})}
	if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Argv: []string{"/bin/sh", "-c", "true"}}); err == nil {
		t.Fatal("failed cleanup hidden")
	}
}

func TestWorkspaceReuseDoesNotTakeASecondSlot(t *testing.T) {
	f := newWorkspaceFixture(t)
	if err := normalizeCLIConfig(&f.cli.Config); err != nil {
		t.Fatal(err)
	}
	first, second, third := testSubject, testSubject, testSubject
	first.SessionID, second.SessionID, third.SessionID = "chat-a", "chat-b", "chat-c"
	run := func(s orchestrator.Subject) error {
		_, err := f.cli.Execute(t.Context(), s, workspaceDefinition(), json.RawMessage(`{"argv":["/bin/sh","-c","true"]}`), "")
		return err
	}
	if run(first) != nil || run(second) != nil {
		t.Fatal("sessions not created")
	}
	// The first chat ends: its pod and slot 0 go away, slot 1 stays with chat B.
	f.mu.Lock()
	for path, object := range f.objects {
		annotations, _ := object["metadata"].(map[string]any)["annotations"].(map[string]any)
		if strings.Contains(path, "/pods/") && annotations[workspaceSlot] == "workspace-slot-"+sessionOwner(testSubject)+"-0" {
			delete(f.objects, path)
		}
		if strings.HasSuffix(path, "workspace-slot-"+sessionOwner(testSubject)+"-0") {
			delete(f.objects, path)
		}
	}
	f.mu.Unlock()
	if run(second) != nil {
		t.Fatal("reuse failed")
	}
	if err := run(third); err != nil {
		t.Fatal("reuse leased a second slot and blocked a new chat", err)
	}
}

func TestWorkspaceCreationFailures(t *testing.T) {
	for _, test := range []struct {
		name      string
		leaseCode int
		podCode   int
		message   string
	}{{"lease service down", 503, 201, "workspace lease unavailable"}, {"pod rejected", 201, 500, "workspace pod unavailable"}} {
		k := fakeCLI(func(r *http.Request) (int, string, error) {
			switch {
			case r.Method == "GET":
				return 404, `{}`, nil
			case strings.Contains(r.URL.Path, "/leases"):
				return test.leaseCode, `{"metadata":{"uid":"lease-uid"}}`, nil
			default:
				return test.podCode, `{}`, nil
			}
		})
		k.Config = workspaceConfig()
		_, err := k.ensureWorkspace(t.Context(), testSubject, workspaceDefinition(), k.Config.Skills["approved"], "key")
		if err == nil || !strings.Contains(err.Error(), test.message) {
			t.Fatal(test.name, err)
		}
	}
}
