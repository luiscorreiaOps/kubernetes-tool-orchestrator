package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/sandbox"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// This fixture is an HTTP Kubernetes API boundary, not a replacement Job
// scheduler. It rejects ordering, identity, and ownership violations itself.
type jobAPIIntegration struct {
	mu                         sync.Mutex
	mode                       string
	jobs, pods                 map[string]map[string]any
	createdJobs, activatedJobs int
	createdPods, deletedPods   int
	deletedJobs, statusWrites  int
	violations                 []string
}

func jobObject(value any) map[string]any {
	object, _ := value.(map[string]any)
	return object
}

func (f *jobAPIIntegration) reject(w http.ResponseWriter, message string) {
	f.violations = append(f.violations, message)
	http.Error(w, "fixture boundary rejected request", http.StatusBadRequest)
}

func (f *jobAPIIntegration) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if !f.withinBoundary(w, r) {
		return
	}
	resource, name := jobResourcePath(strings.Split(strings.Trim(r.URL.Path, "/"), "/"))
	objects := f.jobs
	if resource == "pods" {
		objects = f.pods
	}
	if r.Method == "POST" {
		f.create(w, r, resource, objects)
		return
	}
	object := objects[name]
	if object == nil {
		w.WriteHeader(404)
		return
	}
	switch r.Method {
	case "PATCH":
		f.patch(w, r, object)
	case "GET":
		f.get(w, resource, object)
	case "DELETE":
		f.remove(w, r, resource, name, objects)
	default:
		f.reject(w, "unexpected Kubernetes operation")
	}
}

// withinBoundary rejects requests that mix credentials or leave the session
// namespace.
func (f *jobAPIIntegration) withinBoundary(w http.ResponseWriter, r *http.Request) bool {
	if r.Header.Get("Authorization") != "Bearer kubernetes-control-fixture" || r.Header.Get("X-Runtime-Authorization") != "" {
		f.reject(w, "runtime and control-plane credentials mixed")
		return false
	}
	if len(strings.Split(strings.Trim(r.URL.Path, "/"), "/")) < 5 || !strings.Contains(r.URL.Path, "/namespaces/sessions/") {
		f.reject(w, "request escaped the session namespace")
		return false
	}
	return true
}

func jobResourcePath(path []string) (resource, name string) {
	for i, part := range path {
		if part == "jobs" || part == "pods" {
			if i+1 < len(path) {
				name = path[i+1]
			}
			return part, name
		}
	}
	return "", ""
}

func (f *jobAPIIntegration) get(w http.ResponseWriter, resource string, object map[string]any) {
	if resource == "pods" {
		container := jobObject(jobObject(object["spec"])["containers"].([]any)[0])
		args := container["args"].([]any)
		message, _ := json.Marshal(sandbox.Result{Stdout: args[len(args)-1].(string)})
		object["status"] = map[string]any{"phase": "Succeeded", "containerStatuses": []any{map[string]any{"state": map[string]any{"terminated": map[string]any{"exitCode": 0, "message": string(message)}}}}}
	}
	_ = json.NewEncoder(w).Encode(object)
}

func (f *jobAPIIntegration) remove(w http.ResponseWriter, r *http.Request, resource, name string, objects map[string]map[string]any) {
	var body map[string]any
	if json.NewDecoder(r.Body).Decode(&body) != nil || jobObject(body["preconditions"])["uid"] != jobObject(objects[name]["metadata"])["uid"] {
		f.reject(w, "cleanup did not fence the object UID")
		return
	}
	delete(objects, name)
	if resource == "pods" {
		f.deletedPods++
	} else {
		f.deletedJobs++
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "Success"})
}

func (f *jobAPIIntegration) create(w http.ResponseWriter, r *http.Request, resource string, objects map[string]map[string]any) {
	var object map[string]any
	if json.NewDecoder(io.LimitReader(r.Body, 128<<10)).Decode(&object) != nil {
		f.reject(w, "invalid Kubernetes object")
		return
	}
	metadata := jobObject(object["metadata"])
	name, _ := metadata["name"].(string)
	owner := fmt.Sprintf("%x", sha256.Sum256([]byte("tenant-a\x00user-a")))[:32]
	if !strings.HasPrefix(name, "tool-orchestrator-session-"+owner+"-") || jobObject(metadata["labels"])["tool-orchestrator-owner"] != owner {
		f.reject(w, "object owner differs from the authenticated runtime")
		return
	}
	if objects[name] != nil {
		w.WriteHeader(409)
		return
	}
	spec := jobObject(object["spec"])
	if !f.admit(w, resource, name, metadata, spec) {
		return
	}
	metadata["creationTimestamp"] = time.Now().UTC().Format(time.RFC3339)
	objects[name] = object
	w.WriteHeader(201)
	_ = json.NewEncoder(w).Encode(object)
}

func (f *jobAPIIntegration) admit(w http.ResponseWriter, resource, name string, metadata, spec map[string]any) bool {
	if resource == "jobs" {
		return f.admitJob(w, metadata, spec)
	}
	return f.admitPod(w, name, metadata, spec)
}

func (f *jobAPIIntegration) admitJob(w http.ResponseWriter, metadata, spec map[string]any) bool {
	if spec["managedBy"] != "tool-orchestrator.dev/session-controller" || spec["suspend"] != true || spec["parallelism"] != float64(1) || spec["completions"] != float64(1) || spec["backoffLimit"] != float64(0) {
		f.reject(w, "Job is not suspended, externally managed, and bounded")
		return false
	}
	f.createdJobs++
	metadata["uid"] = fmt.Sprintf("job-%d", f.createdJobs)
	metadata["resourceVersion"] = "1"
	if f.mode == "mutated-manager" {
		spec["managedBy"] = "kubernetes.io/job-controller"
	}
	return true
}

func (f *jobAPIIntegration) admitPod(w http.ResponseWriter, name string, metadata, spec map[string]any) bool {
	parent := f.jobs[name]
	if parent == nil || jobObject(parent["spec"])["suspend"] != false {
		f.reject(w, "Pod dispatched before the Job activation claim")
		return false
	}
	owners, _ := metadata["ownerReferences"].([]any)
	if len(owners) != 1 || jobObject(owners[0])["uid"] != jobObject(parent["metadata"])["uid"] || jobObject(owners[0])["kind"] != "Job" || jobObject(owners[0])["name"] != name {
		f.reject(w, "Pod is not fenced to its exact parent Job")
		return false
	}
	if message := podIsolationViolation(spec); message != "" {
		f.reject(w, message)
		return false
	}
	f.createdPods++
	metadata["uid"] = fmt.Sprintf("pod-%d", f.createdPods)
	return true
}

// podIsolationViolation returns the boundary a Pod spec weakens, or "".
func podIsolationViolation(spec map[string]any) string {
	containers, _ := spec["containers"].([]any)
	security := jobObject(spec["securityContext"])
	if spec["automountServiceAccountToken"] != false || spec["enableServiceLinks"] != false || len(containers) != 1 || security["runAsUser"] != float64(65532) {
		return "Job weakened the existing session identity boundary"
	}
	container := jobObject(containers[0])
	containerSecurity := jobObject(container["securityContext"])
	if containerSecurity["allowPrivilegeEscalation"] != false || containerSecurity["readOnlyRootFilesystem"] != true || len(container["env"].([]any)) != 0 {
		return "Job supplied privileges or credentials to its session"
	}
	return ""
}

type jobPatchOperation struct {
	Op, Path string
	Value    any
}

func (f *jobAPIIntegration) patch(w http.ResponseWriter, r *http.Request, object map[string]any) {
	if r.Header.Get("Content-Type") != "application/json-patch+json" {
		f.reject(w, "Job activation or status update did not use JSONPatch")
		return
	}
	var patch []jobPatchOperation
	if json.NewDecoder(r.Body).Decode(&patch) != nil {
		f.reject(w, "invalid Job compare-and-swap patch")
		return
	}
	tested, ok := evaluatePatchTests(object, patch)
	if !ok {
		w.WriteHeader(409)
		return
	}
	if !tested["/metadata/uid"] {
		f.reject(w, "Job patch did not fence UID")
		return
	}
	if strings.HasSuffix(r.URL.Path, "/status") {
		f.statusWrites++
	} else if !f.claimActivation(w, tested, jobObject(object["spec"])) {
		return
	}
	applyPatch(object, patch)
	jobObject(object["metadata"])["resourceVersion"] = "2"
	_ = json.NewEncoder(w).Encode(object)
}

// evaluatePatchTests runs every JSONPatch test operation and reports the
// tested paths; ok is false when a test does not match.
func evaluatePatchTests(object map[string]any, patch []jobPatchOperation) (map[string]bool, bool) {
	tested := map[string]bool{}
	for _, operation := range patch {
		if operation.Op != "test" {
			continue
		}
		parts := strings.Split(strings.Trim(operation.Path, "/"), "/")
		parent, field := object, parts[len(parts)-1]
		if len(parts) > 1 {
			parent = jobObject(object[parts[0]])
		}
		if !reflect.DeepEqual(parent[field], operation.Value) {
			return nil, false
		}
		tested[operation.Path] = true
	}
	return tested, true
}

func (f *jobAPIIntegration) claimActivation(w http.ResponseWriter, tested map[string]bool, spec map[string]any) bool {
	if !tested["/metadata/resourceVersion"] || !tested["/spec/managedBy"] || !tested["/spec/suspend"] || spec["suspend"] != true {
		f.reject(w, "Job activation did not establish an exclusive claim")
		return false
	}
	if f.mode == "activation-conflict" {
		w.WriteHeader(409)
		return false
	}
	f.activatedJobs++
	return true
}

func applyPatch(object map[string]any, patch []jobPatchOperation) {
	spec := jobObject(object["spec"])
	for _, operation := range patch {
		if operation.Op == "replace" && operation.Path == "/spec/suspend" {
			spec["suspend"] = operation.Value
		}
		if operation.Op == "add" && operation.Path == "/status" {
			object["status"] = operation.Value
		}
	}
}

func jobHTTPRuntime(t *testing.T, mode string) (*httptest.Server, *jobAPIIntegration) {
	t.Helper()
	fixture := &jobAPIIntegration{mode: mode, jobs: map[string]map[string]any{}, pods: map[string]map[string]any{}}
	kubernetes := httptest.NewServer(fixture)
	t.Cleanup(kubernetes.Close)
	previous := newCLI
	t.Cleanup(func() { newCLI = previous })
	newCLI = func(config adapters.CLIConfig) (*adapters.KubernetesCLI, error) {
		return &adapters.KubernetesCLI{Config: config, API: kubernetes.URL, Client: kubernetes.Client(), Token: func() (string, error) { return "kubernetes-control-fixture", nil }}, nil
	}
	config := configFixture(t)
	config.Mode, config.Concurrency, config.QueueSize, config.BatchParallelism = "cli-controller", 2, 4, 2
	config.CLI = json.RawMessage(`{"namespace":"sessions","service_account":"session","seccomp_profile":"tool-orchestrator-session.json","image_pull_policy":"Never","max_pods_per_user":2,"execution_backend":"job","skills":{"echo":{"image":"registry.invalid/reference@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","commands":["echo"],"timeout_seconds":3,"memory_mi":64,"cpu_milli":100,"disk_mi":8}}}`)
	var registry providerConfig
	if err := json.Unmarshal(config.Registry, &registry); err != nil {
		t.Fatal(err)
	}
	registry.Snapshot.Tools[0].Definition.Target = "cli"
	config.Registry = raw(registry)
	handler, err := build(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(handler.(*orchestrator.Server).Core.Close)
	runtime := httptest.NewServer(handler)
	t.Cleanup(runtime.Close)
	return runtime, fixture
}

func jobRuntimeRequest(t *testing.T, runtime *httptest.Server, path, body, actor string) (int, []byte, string) {
	t.Helper()
	req, err := http.NewRequest("POST", runtime.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer runtime-context-bound-token")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Actor-ID", actor)
	req.Header.Set("X-Product-Agent-ID", "product-a")
	req.Header.Set("X-Chat-Session-ID", "chat-a")
	response, err := runtime.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(response.Body, 256<<10))
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, data, response.Header.Get("X-Tool-Invocation-ID")
}

func TestCLIJobHTTPIntegrationPreservesIdentityCorrelationAndSingleDispatch(t *testing.T) {
	runtime, fixture := jobHTTPRuntime(t, "")
	for i := range 3 {
		marker := fmt.Sprintf("job-result-%d", i)
		body := fmt.Sprintf(`{"tool_id":"echo","version":"1","arguments":{"argv":["echo",%q]}}`, marker)
		status, data, invocationID := jobRuntimeRequest(t, runtime, "/v1/execute", body, "user-a")
		var output struct{ Result sandbox.Result }
		if json.Unmarshal(data, &output) != nil || status != 200 || output.Result.Stdout != marker || invocationID == "" {
			t.Fatal("Job result lost call correlation", status, string(data), invocationID)
		}
	}
	batch := `{"calls":[{"call_id":"first","tool_id":"echo","version":"1","arguments":{"argv":["echo","parallel-first"]}},{"call_id":"second","tool_id":"echo","version":"1","arguments":{"argv":["echo","parallel-second"]}}]}`
	status, data, _ := jobRuntimeRequest(t, runtime, "/v1/execute-batch", batch, "user-a")
	var output struct {
		Results []orchestrator.BatchResult
	}
	if status != 200 || json.Unmarshal(data, &output) != nil || len(output.Results) != 2 {
		t.Fatal(status, string(data))
	}
	for i, callID := range []string{"first", "second"} {
		var result sandbox.Result
		item := output.Results[i]
		if item.Error != nil || item.CallID != callID || item.InvocationID == "" || json.Unmarshal(item.Result, &result) != nil || result.Stdout != "parallel-"+callID {
			t.Fatal("parallel Job result crossed calls", item, string(item.Result))
		}
	}
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	if fixture.createdJobs != 5 || fixture.activatedJobs != 5 || fixture.createdPods != 5 || fixture.deletedPods != 5 || fixture.deletedJobs != 5 || fixture.statusWrites != 10 || len(fixture.jobs) != 0 || len(fixture.pods) != 0 || len(fixture.violations) != 0 {
		t.Fatalf("unexpected Job lifecycle: jobs=%d activated=%d pods=%d deletedPods=%d deletedJobs=%d status=%d violations=%v", fixture.createdJobs, fixture.activatedJobs, fixture.createdPods, fixture.deletedPods, fixture.deletedJobs, fixture.statusWrites, fixture.violations)
	}
}

func TestCLIJobHTTPIntegrationRejectsSpoofedIdentityBeforeKubernetes(t *testing.T) {
	runtime, fixture := jobHTTPRuntime(t, "")
	status, _, _ := jobRuntimeRequest(t, runtime, "/v1/execute", `{"tool_id":"echo","version":"1","arguments":{"argv":["echo"]}}`, "different-user")
	if status != 401 {
		t.Fatal("spoofed caller reached execution", status)
	}
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	if fixture.createdJobs != 0 || fixture.createdPods != 0 {
		t.Fatal("unauthenticated scope created Kubernetes resources")
	}
}

func TestCLIJobHTTPIntegrationRefusesMutationOrLostActivationClaim(t *testing.T) {
	for _, mode := range []string{"mutated-manager", "activation-conflict"} {
		t.Run(mode, func(t *testing.T) {
			runtime, fixture := jobHTTPRuntime(t, mode)
			status, _, _ := jobRuntimeRequest(t, runtime, "/v1/execute", `{"tool_id":"echo","version":"1","arguments":{"argv":["echo"]}}`, "user-a")
			if status == 200 {
				t.Fatal("unsafe Job activation succeeded")
			}
			fixture.mu.Lock()
			defer fixture.mu.Unlock()
			if fixture.createdPods != 0 || fixture.activatedJobs != 0 || len(fixture.violations) != 0 {
				t.Fatal("lost claim or manager mutation still dispatched a Pod", fixture.createdPods, fixture.activatedJobs, fixture.violations)
			}
		})
	}
}
