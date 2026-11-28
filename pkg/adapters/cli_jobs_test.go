package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func jobFixtureBody(name string, suspended bool, created string) string {
	body, _ := json.Marshal(map[string]any{"metadata": sessionMetadata{Name: name, UID: "job-uid", ResourceVersion: "1", Created: created, Labels: map[string]string{sessionOwnerLabel: sessionOwner(testSubject)}}, "spec": map[string]any{"managedBy": sessionJobManager, "suspend": suspended}})
	return string(body)
}

func jobFixturePod(name string, exit int) string {
	var pod map[string]any
	_ = json.Unmarshal([]byte(withSessionMetadata(completedPod)), &pod)
	pod["metadata"].(map[string]any)["ownerReferences"] = []any{map[string]any{"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": "job-uid", "controller": true}}
	pod["status"].(map[string]any)["containerStatuses"].([]any)[0].(map[string]any)["state"].(map[string]any)["terminated"].(map[string]any)["exitCode"] = exit
	body, _ := json.Marshal(pod)
	return string(body)
}

func TestCLIJobLifecycleAndFailClosedDispatch(t *testing.T) {
	for _, fault := range []string{"", "exit-failure", "job-create-network", "job-create-denied", "job-conflict", "job-create-json", "job-create-uid", "job-create-manager", "job-activate-network", "job-activate-denied", "job-activate-json", "job-activate-uid", "pod-create-network", "pod-create-denied", "pod-conflict", "start-status-denied", "finish-status-denied", "pod-owner", "pod-cleanup-denied", "job-cleanup-denied", "job-cleanup-network", "abandon-failure"} {
		t.Run(fault, func(t *testing.T) { exerciseJobLifecycle(t, fault) })
	}
}

// stubReply is one canned Kubernetes API answer returned by a fakeCLI handler.
type stubReply struct {
	status int
	body   string
	err    error
}

func (r stubReply) values() (int, string, error) { return r.status, r.body, r.err }

// replyFor returns the canned reply for mode, or fallback when none exists.
func replyFor(replies map[string]stubReply, mode string, fallback stubReply) stubReply {
	if reply, ok := replies[mode]; ok {
		return reply
	}
	return fallback
}

var (
	jobCreateFaults = map[string]stubReply{
		"job-create-network": {err: errors.New("synthetic creation interruption")},
		"job-create-denied":  {status: 403, body: `{}`},
		"job-conflict":       {status: 409, body: `{}`},
		"job-create-json":    {status: 201, body: `{`},
	}
	jobActivateFaults = map[string]stubReply{
		"job-activate-network": {err: errors.New("synthetic activation interruption")},
		"job-activate-denied":  {status: 409, body: `{}`},
		"job-activate-json":    {status: 200, body: `{`},
	}
	podCreateFaults = map[string]stubReply{
		"pod-create-network": {err: errors.New("synthetic Pod interruption")},
		"pod-create-denied":  {status: 403, body: `{}`},
		"pod-conflict":       {status: 409, body: `{}`},
	}
)

// jobLifecycleFake is a Kubernetes API server for one Job-backed execution
// that injects a single named fault.
type jobLifecycleFake struct {
	t            *testing.T
	fault        string
	name         string
	podCreates   int
	statusWrites int
}

func (f *jobLifecycleFake) serve(r *http.Request) (int, string, error) {
	isJob := strings.Contains(r.URL.Path, "/jobs")
	switch {
	case r.Method == "DELETE":
		return f.deleteObject(r, isJob)
	case isJob && r.Method == "POST":
		return f.createJob(r)
	case isJob && r.Method == "PATCH":
		return f.patchJob(r)
	case isJob:
		return 200, jobFixtureBody(f.name, false, time.Now().UTC().Format(time.RFC3339)), nil
	case r.Method == "POST":
		return f.createPod()
	default:
		return f.readPod()
	}
}

func (f *jobLifecycleFake) deleteObject(r *http.Request, isJob bool) (int, string, error) {
	expected := "fixture-pod-uid"
	if isJob {
		expected = "job-uid"
	}
	assertDeleteUID(f.t, r, expected)
	if f.cleanupDenied(isJob) {
		return 403, `{}`, nil
	}
	if isJob && f.fault == "job-cleanup-network" {
		return 0, "", errors.New("synthetic cleanup interruption")
	}
	return 200, `{}`, nil
}

func (f *jobLifecycleFake) cleanupDenied(isJob bool) bool {
	if isJob {
		return f.fault == "job-cleanup-denied" || f.fault == "abandon-failure"
	}
	return f.fault == "pod-cleanup-denied"
}

func (f *jobLifecycleFake) createJob(r *http.Request) (int, string, error) {
	var job map[string]any
	if json.NewDecoder(r.Body).Decode(&job) != nil {
		f.t.Fatal("invalid Job")
	}
	spec := job["spec"].(map[string]any)
	if spec["managedBy"] != sessionJobManager || spec["suspend"] != true || spec["backoffLimit"] != float64(0) {
		f.t.Fatal("unsafe Job reservation")
	}
	body := jobFixtureBody(f.name, true, time.Now().UTC().Format(time.RFC3339))
	if reply, ok := jobCreateFaults[f.fault]; ok {
		return reply.values()
	}
	switch f.fault {
	case "job-create-uid":
		body = strings.ReplaceAll(body, `"job-uid"`, `""`)
	case "job-create-manager", "abandon-failure":
		body = strings.ReplaceAll(body, sessionJobManager, "kubernetes.io/job-controller")
	}
	return 201, body, nil
}

func (f *jobLifecycleFake) patchJob(r *http.Request) (int, string, error) {
	if strings.HasSuffix(r.URL.Path, "/status") {
		return f.writeJobStatus(r)
	}
	if reply, ok := jobActivateFaults[f.fault]; ok {
		return reply.values()
	}
	body := jobFixtureBody(f.name, false, "")
	if f.fault == "job-activate-uid" {
		body = strings.ReplaceAll(body, "job-uid", "replacement-uid")
	}
	return 200, body, nil
}

func (f *jobLifecycleFake) writeJobStatus(r *http.Request) (int, string, error) {
	f.statusWrites++
	if (f.statusWrites == 1 && f.fault == "start-status-denied") || (f.statusWrites == 2 && f.fault == "finish-status-denied") {
		return 403, `{}`, nil
	}
	var patch []map[string]any
	_ = json.NewDecoder(r.Body).Decode(&patch)
	state := patch[1]["value"].(map[string]any)
	if state["startTime"] == "" {
		f.t.Fatal("Job status omitted start time")
	}
	if f.statusWrites == 2 && len(state["conditions"].([]any)) != 2 {
		f.t.Fatal("terminal Job lacks required target condition")
	}
	return 200, `{}`, nil
}

func (f *jobLifecycleFake) createPod() (int, string, error) {
	f.podCreates++
	return replyFor(podCreateFaults, f.fault, stubReply{status: 201, body: `{}`}).values()
}

func (f *jobLifecycleFake) readPod() (int, string, error) {
	if f.fault == "pod-owner" {
		return 200, strings.ReplaceAll(jobFixturePod(f.name, 0), "job-uid", "replacement-uid"), nil
	}
	exit := 0
	if f.fault == "exit-failure" {
		exit = 2
	}
	return 200, jobFixturePod(f.name, exit), nil
}

// jobGrantFailure reports whether fault prevents the exclusive Job grant, so
// no Pod may be dispatched.
func jobGrantFailure(fault string) bool {
	return strings.HasPrefix(fault, "job-create") || strings.HasPrefix(fault, "job-activate") || fault == "job-conflict" || fault == "abandon-failure"
}

func exerciseJobLifecycle(t *testing.T, fault string) {
	t.Helper()
	fake := &jobLifecycleFake{t: t, fault: fault, name: "tool-orchestrator-session-" + sessionOwner(testSubject) + "-0"}
	maintenance := 0
	k := fakeCLI(fake.serve)
	k.Config.ExecutionBackend, k.Config.MaxPodsPerUser = "job", 1
	k.Maintenance = func(MaintenanceEvent) { maintenance++ }
	_, err := k.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "cli", RemoteName: "approved"}, json.RawMessage(`{"argv":["echo"]}`), "")
	if (err == nil) != (fault == "" || fault == "exit-failure") {
		t.Fatal("unexpected Job outcome", fault, err)
	}
	if jobGrantFailure(fault) && fake.podCreates != 0 {
		t.Fatal("failed Job grant dispatched a Pod", fake.podCreates)
	}
	if fault == "abandon-failure" && maintenance != 1 {
		t.Fatal("failed cleanup has no controlled maintenance event", maintenance)
	}
}

func TestCLIJobValidationAndOwnerBoundary(t *testing.T) {
	config := cliConfig()
	config.ExecutionBackend = "untrusted-backend"
	if _, err := NewKubernetesCLI(config); err == nil {
		t.Fatal("untrusted execution backend accepted")
	}
	reservation := sessionReservation{Name: "session", JobUID: "job-uid"}
	for _, body := range []string{`{`, `{}`, `{"metadata":{"ownerReferences":[{},{}]}}`, `{"metadata":{"ownerReferences":[{"apiVersion":"v1","kind":"Pod","name":"session","uid":"job-uid","controller":true}]}}`} {
		if err := verifySessionJobOwner([]byte(body), reservation); err == nil {
			t.Fatal("unowned Pod accepted")
		}
	}
}

var staleJobDeleteReplies = map[string]stubReply{
	"delete-network": {err: errors.New("synthetic deletion interruption")},
	"delete-race":    {status: 409, body: `{}`},
	"delete-denied":  {status: 403, body: `{}`},
	"deleting":       {status: 202, body: `{}`},
	"deleted-other":  {status: 404, body: `{}`},
}

func staleJobReadReply(mode, name, old string) stubReply {
	replies := map[string]stubReply{
		"network": {err: errors.New("synthetic read interruption")},
		"gone":    {status: 404, body: `{}`},
		"denied":  {status: 403, body: `{}`},
		"json":    {status: 200, body: `{`},
		"owner":   {status: 200, body: strings.ReplaceAll(old, sessionOwner(testSubject), "different")},
		"age":     {status: 200, body: jobFixtureBody(name, false, "invalid")},
		"fresh":   {status: 200, body: jobFixtureBody(name, false, time.Now().UTC().Format(time.RFC3339))},
	}
	return replyFor(replies, mode, stubReply{status: 200, body: old})
}

func TestCLIJobStaleSlotsAndUidFencedDeletion(t *testing.T) {
	name := "tool-orchestrator-session-" + sessionOwner(testSubject) + "-0"
	old := jobFixtureBody(name, false, time.Now().Add(-time.Hour).UTC().Format(time.RFC3339))
	for _, mode := range []string{"network", "gone", "denied", "json", "owner", "age", "fresh", "delete-network", "delete-race", "delete-denied", "deleted", "deleting", "deleted-other"} {
		t.Run(mode, func(t *testing.T) {
			k := fakeCLI(func(r *http.Request) (int, string, error) {
				if r.Method == "DELETE" {
					assertDeleteUID(t, r, "job-uid")
					return replyFor(staleJobDeleteReplies, mode, stubReply{status: 200, body: `{}`}).values()
				}
				return staleJobReadReply(mode, name, old).values()
			})
			got, err := k.reclaimJobSlot(t.Context(), name, sessionOwner(testSubject))
			want := mode == "gone" || mode == "deleted" || mode == "deleting" || mode == "deleted-other"
			wantError := !want && mode != "fresh" && mode != "delete-race"
			if got != want || (err != nil) != wantError {
				t.Fatal(got, err, mode)
			}
		})
	}
}

var jobInventoryFaults = map[string]stubReply{
	"network":      {err: errors.New("synthetic inventory interruption")},
	"denied":       {status: 403, body: `{}`},
	"json":         {status: 200, body: `{`},
	"empty":        {status: 200, body: `{"items":[]}`},
	"pages":        {status: 200, body: `{"metadata":{"continue":"next"},"items":[]}`},
	"oversized":    {status: 200, body: `{"items":[` + strings.Repeat(`{},`, 16) + `{}]}`},
	"continuation": {status: 200, body: `{"metadata":{"continue":"` + strings.Repeat("x", 1025) + `"},"items":[]}`},
}

func jobInventoryReply(r *http.Request, mode, name, old string) stubReply {
	if !strings.Contains(r.URL.Path, "/jobs") {
		return stubReply{status: 200, body: `{"items":[]}`}
	}
	if r.URL.RawQuery == "" {
		if mode == "reclaim-error" {
			return stubReply{status: 403, body: `{}`}
		}
		return stubReply{status: 404, body: `{}`}
	}
	if reply, ok := jobInventoryFaults[mode]; ok {
		return reply
	}
	return stubReply{status: 200, body: jobInventoryItem(mode, name, old)}
}

func jobInventoryItem(mode, name, old string) string {
	metadata := sessionMetadata{Name: name, UID: "job-uid", Created: old, Labels: map[string]string{sessionOwnerLabel: sessionOwner(testSubject)}}
	switch mode {
	case "name":
		metadata.Name = "foreign-object"
	case "age":
		metadata.Created = "invalid"
	case "fresh":
		metadata.Created = time.Now().UTC().Format(time.RFC3339)
	}
	body, _ := json.Marshal(map[string]any{"items": []any{map[string]any{"metadata": metadata}}})
	return string(body)
}

func TestCLIJobInventoryIsBoundedAndIndependentFromPods(t *testing.T) {
	name := "tool-orchestrator-session-" + sessionOwner(testSubject) + "-0"
	old := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	for _, mode := range []string{"empty", "network", "denied", "json", "oversized", "continuation", "name", "age", "fresh", "stale", "reclaim-error", "pages"} {
		t.Run(mode, func(t *testing.T) {
			k := fakeCLI(func(r *http.Request) (int, string, error) {
				return jobInventoryReply(r, mode, name, old).values()
			})
			k.Config.ExecutionBackend = "job"
			count, err := k.ReconcileOnce(t.Context())
			wantError := mode != "empty" && mode != "fresh" && mode != "stale"
			if (err != nil) != wantError || (mode == "stale" && count != 1) {
				t.Fatal(mode, count, err)
			}
		})
	}
}

func TestCLIJobConflictRecoveryDoesNotDispatchBeforeExclusiveReservation(t *testing.T) {
	name := "tool-orchestrator-session-" + sessionOwner(testSubject) + "-0"
	posts := 0
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		if r.Method == "POST" {
			posts++
			return 409, `{}`, nil
		}
		return 404, `{}`, nil
	})
	k.Config.ExecutionBackend = "job"
	_, _, err := k.reserveSlot(t.Context(), testSubject, k.Config.Skills["approved"], []string{"echo"}, name, sessionOwner(testSubject))
	if err != nil || posts != 2 {
		t.Fatal("Job conflict recovery exceeded one retry", posts, err)
	}
	if reclaimed, err := k.reclaimSlot(context.Background(), name, sessionOwner(testSubject)); err != nil || !reclaimed {
		t.Fatal("Pod-free Job slot did not use Job reclamation", reclaimed, err)
	}
}
