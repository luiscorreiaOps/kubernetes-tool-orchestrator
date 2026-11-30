package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// fakeCluster is a small stateful Kubernetes API for pods and Leases. It
// implements the semantics the warm pool depends on: create conflicts, label
// selectors, JSON patch test operations, and UID/resourceVersion preconditions.
type fakeObject struct {
	Metadata    sessionMetadata
	Annotations map[string]string
	Args        []string
	Result      string
}

type fakeCluster struct {
	mu        sync.Mutex
	pods      map[string]*fakeObject
	leases    map[string]*fakeObject
	version   int
	fail      map[string]int // "METHOD kind" -> status to return once
	transport map[string]bool
	complete  func(*fakeObject)
	patches   int
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{pods: map[string]*fakeObject{}, leases: map[string]*fakeObject{}, fail: map[string]int{}, transport: map[string]bool{}}
}

func (c *fakeCluster) cli(config CLIConfig) *KubernetesCLI {
	return &KubernetesCLI{Config: config, warmWake: make(chan struct{}, 1), API: "http://kubernetes.test", Token: func() (string, error) { return "control-plane-token", nil },
		Client: &http.Client{Transport: roundTripper(c.serve)}}
}

func (c *fakeCluster) next() string {
	c.version++
	return strconv.Itoa(c.version)
}

func (c *fakeCluster) serve(r *http.Request) (*http.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	kind, store := "pods", c.pods
	if strings.Contains(r.URL.Path, "/leases") {
		kind, store = "leases", c.leases
	}
	key := r.Method + " " + kind
	if c.transport[key] {
		return nil, errors.New("transport")
	}
	if response, ok := c.injectedFailure(key); ok {
		return response, nil
	}
	name := ""
	if parts := strings.Split(r.URL.Path, "/"+kind+"/"); len(parts) == 2 {
		name = parts[1]
	}
	var payload []byte
	if r.Body != nil {
		payload, _ = io.ReadAll(r.Body)
	}
	switch {
	case r.Method == "GET" && name == "":
		return reply(200, c.list(store, r.URL.Query())), nil
	case r.Method == "GET":
		return c.get(store, name), nil
	case r.Method == "POST":
		return c.create(store, payload), nil
	case r.Method == "PATCH":
		return reply(c.patch(store, name, payload), "{}"), nil
	case r.Method == "DELETE":
		return c.remove(store, name, payload), nil
	}
	return reply(405, "{}"), nil
}

// injectedFailure returns, once, the status configured for key.
func (c *fakeCluster) injectedFailure(key string) (*http.Response, bool) {
	status, ok := c.fail[key]
	if !ok {
		return nil, false
	}
	delete(c.fail, key)
	body := "{}"
	if status == 403 {
		body = `{"message":"exceeded quota"}`
	}
	return reply(status, body), true
}

func (c *fakeCluster) get(store map[string]*fakeObject, name string) *http.Response {
	object, ok := store[name]
	if !ok {
		return reply(404, "{}")
	}
	return reply(200, c.encode(object))
}

func (c *fakeCluster) create(store map[string]*fakeObject, payload []byte) *http.Response {
	var in struct {
		Metadata struct {
			Name        string            `json:"name"`
			Labels      map[string]string `json:"labels"`
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
		Spec struct {
			Containers []struct {
				Args []string `json:"args"`
			} `json:"containers"`
		} `json:"spec"`
	}
	_ = json.Unmarshal(payload, &in)
	if _, exists := store[in.Metadata.Name]; exists {
		return reply(409, "{}")
	}
	object := &fakeObject{Metadata: sessionMetadata{Name: in.Metadata.Name, UID: "uid-" + c.next(), ResourceVersion: c.next(), Created: time.Now().UTC().Format(time.RFC3339), Labels: in.Metadata.Labels}, Annotations: in.Metadata.Annotations}
	if len(in.Spec.Containers) == 1 {
		object.Args = in.Spec.Containers[0].Args
	}
	store[in.Metadata.Name] = object
	return reply(201, c.encode(object))
}

func (c *fakeCluster) remove(store map[string]*fakeObject, name string, payload []byte) *http.Response {
	object, ok := store[name]
	if !ok {
		return reply(404, "{}")
	}
	var options struct {
		Preconditions map[string]string `json:"preconditions"`
	}
	_ = json.Unmarshal(payload, &options)
	if preconditionMismatch(options.Preconditions["uid"], object.Metadata.UID) || preconditionMismatch(options.Preconditions["resourceVersion"], object.Metadata.ResourceVersion) {
		return reply(409, "{}")
	}
	delete(store, name)
	return reply(200, "{}")
}

func preconditionMismatch(expected, actual string) bool {
	return expected != "" && expected != actual
}

func (c *fakeCluster) patch(store map[string]*fakeObject, name string, payload []byte) int {
	object, ok := store[name]
	if !ok {
		return 404
	}
	var operations []struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value string `json:"value"`
	}
	if json.Unmarshal(payload, &operations) != nil {
		return 400
	}
	for _, op := range operations {
		if op.Op != "test" {
			continue
		}
		if (op.Path == "/metadata/resourceVersion" && op.Value != object.Metadata.ResourceVersion) || (op.Path == "/metadata/labels/"+warmStateLabel && op.Value != object.Metadata.Labels[warmStateLabel]) {
			return 422
		}
	}
	for _, op := range operations {
		switch {
		case strings.HasPrefix(op.Path, "/metadata/labels/") && op.Op != "test":
			object.Metadata.Labels[strings.TrimPrefix(op.Path, "/metadata/labels/")] = op.Value
		case strings.HasPrefix(op.Path, "/metadata/annotations/"):
			object.Annotations[strings.ReplaceAll(strings.TrimPrefix(op.Path, "/metadata/annotations/"), "~1", "/")] = op.Value
		}
	}
	object.Metadata.ResourceVersion = c.next()
	c.patches++
	if c.complete != nil {
		c.complete(object)
	}
	return 200
}

func (c *fakeCluster) list(store map[string]*fakeObject, query url.Values) string {
	selector := map[string]string{}
	for _, term := range strings.Split(query.Get("labelSelector"), ",") {
		if key, value, ok := strings.Cut(term, "="); ok {
			selector[key] = value
		}
	}
	names := make([]string, 0, len(store))
	for name := range store {
		names = append(names, name)
	}
	sort.Strings(names)
	items := []map[string]any{}
	for _, name := range names {
		match := true
		for key, value := range selector {
			match = match && store[name].Metadata.Labels[key] == value
		}
		if match {
			items = append(items, map[string]any{"metadata": store[name].Metadata})
		}
	}
	if len(items) == 0 {
		return `{"metadata":{},"items":null}`
	}
	encoded, _ := json.Marshal(map[string]any{"metadata": map[string]any{}, "items": items})
	return string(encoded)
}

func (c *fakeCluster) encode(object *fakeObject) string {
	status := map[string]any{"phase": "Running"}
	if object.Result != "" {
		status["containerStatuses"] = []any{map[string]any{"state": map[string]any{"terminated": map[string]any{"exitCode": 0, "message": object.Result}}}}
	}
	encoded, _ := json.Marshal(map[string]any{"metadata": object.Metadata, "status": status})
	return string(encoded)
}

func reply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}

func warmConfig(fallback string) CLIConfig {
	config := cliConfig()
	skill := config.Skills["approved"]
	skill.Warm = &WarmPool{MinIdle: 1, Max: 2, IdleSeconds: 60, Fallback: fallback}
	config.Skills["approved"] = skill
	return config
}

func completeWithEcho(object *fakeObject) {
	var assignment struct {
		Argv []string `json:"argv"`
	}
	_ = json.Unmarshal([]byte(object.Annotations[warmAssignmentAnnotation]), &assignment)
	object.Result = `{"stdout":"` + strings.Join(assignment.Argv[1:], " ") + `","stderr":"","exit_code":0}`
}

var approvedTool = orchestrator.Definition{Entry: orchestrator.Entry{ID: "approved", Version: "1"}, Target: "cli", RemoteName: "approved"}

func TestWarmPoolConfigurationIsBounded(t *testing.T) {
	valid := warmConfig("")
	if e := validateWarmPools(valid); e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*CLIConfig){
		func(c *CLIConfig) { c.ExecutionBackend = "job" },
		func(c *CLIConfig) { c.Skills["approved"].Warm.MinIdle = 0 },
		func(c *CLIConfig) { c.Skills["approved"].Warm.Max = 9 },
		func(c *CLIConfig) { c.Skills["approved"].Warm.IdleSeconds = 10 },
		func(c *CLIConfig) { c.Skills["approved"].Warm.Fallback = "wait" },
		func(c *CLIConfig) {
			second := c.Skills["approved"]
			second.Warm = &WarmPool{MinIdle: 1, Max: 7, IdleSeconds: 60}
			c.Skills["second"] = second
		},
	} {
		c := warmConfig("")
		change(&c)
		if e := validateWarmPools(c); e == nil {
			t.Fatal("unsafe warm pool accepted")
		}
	}
	c := warmConfig("")
	c.Skills["approved"].Warm.Max = 0
	if _, e := NewKubernetesCLI(c); e == nil {
		t.Fatal("constructor accepted invalid warm pool")
	}
	if jsonPointerEscape("a~b/c") != "a~0b~1c" {
		t.Fatal("JSON pointer escaping")
	}
}

func TestWarmExecutionAssignsIdlePodOnceAndReleasesSlot(t *testing.T) {
	cluster := newFakeCluster()
	cluster.complete = completeWithEcho
	k := cluster.cli(warmConfig(""))
	created, e := k.MaintainWarmPools(t.Context())
	if e != nil || created != 1 || len(cluster.pods) != 1 {
		t.Fatal(created, e)
	}
	for _, pod := range cluster.pods {
		if pod.Metadata.Labels[sessionOwnerLabel] != "" || pod.Args[0] != "--await-assignment" {
			t.Fatal("idle warm pod carries an owner or command", pod.Metadata.Labels, pod.Args)
		}
	}
	out, e := k.Execute(t.Context(), testSubject, approvedTool, json.RawMessage(`{"argv":["echo","warm","hello"]}`), "")
	if e != nil || !strings.Contains(string(out), "warm hello") {
		t.Fatal(string(out), e)
	}
	if len(cluster.pods) != 0 || len(cluster.leases) != 0 || cluster.patches != 1 {
		t.Fatal("warm pod or slot not released", len(cluster.pods), len(cluster.leases), cluster.patches)
	}
	select {
	case <-k.warmWake:
	default:
		t.Fatal("assignment did not wake pool maintenance")
	}
	k.wakeWarmPools()
	k.wakeWarmPools()
	(&KubernetesCLI{}).wakeWarmPools()
}

func TestWarmPoolFallsBackColdOrRejects(t *testing.T) {
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	cluster.complete = nil
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	reservation, e := k.reserveLeased(ctx, testSubject, "approved", k.Config.Skills["approved"], []string{"echo"})
	if e != nil || !strings.HasPrefix(reservation.Name, "tool-orchestrator-session-") || reservation.LeaseName == "" {
		t.Fatal(reservation, e)
	}
	reject := cluster.cli(warmConfig("reject"))
	if _, e = reject.reserveLeased(ctx, orchestrator.Subject{TenantID: "t", ActorID: "other", AgentID: "a", SessionID: "s"}, "approved", reject.Config.Skills["approved"], []string{"echo"}); orchestrator.Code(e) != "overloaded" {
		t.Fatal(e)
	}
	if len(cluster.leases) != 1 {
		t.Fatal("rejected warm call leaked its slot", len(cluster.leases))
	}
}

func TestLeaseSlotsBoundUsersAcrossWarmAndColdPaths(t *testing.T) {
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for range 2 {
		if _, e := k.reserveLeased(ctx, testSubject, "approved", k.Config.Skills["approved"], []string{"echo"}); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := k.reserveLeased(ctx, testSubject, "approved", k.Config.Skills["approved"], []string{"echo"}); orchestrator.Code(e) != "overloaded" {
		t.Fatal("per-user slot limit bypassed", e)
	}
	// A stale slot from a crashed controller is reclaimed with a UID fence.
	owner := sessionOwner(testSubject)
	stale := cluster.leases["tool-orchestrator-slot-"+owner+"-0"]
	stale.Metadata.Created = time.Now().Add(-3 * time.Minute).UTC().Format(time.RFC3339)
	delete(cluster.pods, "tool-orchestrator-session-"+owner+"-0")
	if _, e := k.reserveLeased(ctx, testSubject, "approved", k.Config.Skills["approved"], []string{"echo"}); e != nil {
		t.Fatal("stale slot not reclaimed", e)
	}
}

func TestLeaseFailuresFailClosedAndReleaseSlots(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for _, test := range []struct {
		name   string
		mutate func(*fakeCluster)
	}{
		{"create transport", func(c *fakeCluster) { c.transport["POST leases"] = true }},
		{"create denied", func(c *fakeCluster) { c.fail["POST leases"] = 400 }},
		{"pod quota", func(c *fakeCluster) { c.fail["POST pods"] = 403 }},
		{"pod denied", func(c *fakeCluster) { c.fail["POST pods"] = 400 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			cluster := newFakeCluster()
			k := cluster.cli(warmConfig(""))
			test.mutate(cluster)
			if _, e := k.reserveLeased(ctx, testSubject, "approved", k.Config.Skills["approved"], []string{"echo"}); e == nil {
				t.Fatal("failure accepted")
			}
			if len(cluster.leases) != 0 {
				t.Fatal("slot leaked after failure")
			}
		})
	}
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	cluster.fail["POST leases"] = 403
	if _, e := k.reserveLeased(ctx, testSubject, "approved", k.Config.Skills["approved"], []string{"echo"}); orchestrator.Code(e) != "overloaded" {
		t.Fatal("slot quota is not reported as overload", e)
	}
	cluster.fail["POST pods"] = 403
	if _, e := k.reserveLeased(ctx, testSubject, "approved", k.Config.Skills["approved"], []string{"echo"}); orchestrator.Code(e) != "overloaded" {
		t.Fatal("namespace quota is not reported as overload", e)
	}
}

func TestLeaseReclaimVerifiesOwnershipAndAge(t *testing.T) {
	ctx := t.Context()
	owner := sessionOwner(testSubject)
	name := "tool-orchestrator-slot-" + owner + "-0"
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	if reclaimed, e := k.reclaimLease(ctx, name, owner); e != nil || !reclaimed {
		t.Fatal("missing slot is free", reclaimed, e)
	}
	cluster.transport["GET leases"] = true
	if _, e := k.reclaimLease(ctx, name, owner); e == nil {
		t.Fatal("transport failure accepted")
	}
	cluster.transport["GET leases"] = false
	cluster.fail["GET leases"] = 500
	if _, e := k.reclaimLease(ctx, name, owner); e == nil {
		t.Fatal("unavailable slot accepted")
	}
	old := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	for _, metadata := range []sessionMetadata{
		{Name: name, UID: "", Labels: map[string]string{sessionOwnerLabel: owner}, Created: old},
		{Name: name, UID: "u", Labels: map[string]string{sessionOwnerLabel: "other"}, Created: old},
		{Name: name, UID: "u", Labels: map[string]string{sessionOwnerLabel: owner}, Created: "bad"},
	} {
		if _, e := k.reclaimLeaseMetadata(ctx, owner, metadata); e == nil {
			t.Fatal("unverifiable slot reclaimed", metadata)
		}
	}
	young := sessionMetadata{Name: name, UID: "u", Labels: map[string]string{sessionOwnerLabel: owner}, Created: time.Now().UTC().Format(time.RFC3339)}
	if reclaimed, e := k.reclaimLeaseMetadata(ctx, owner, young); e != nil || reclaimed {
		t.Fatal("active slot reclaimed")
	}
	cluster.fail["DELETE leases"] = 500
	young.Created = old
	if _, e := k.reclaimLeaseMetadata(ctx, owner, young); e == nil {
		t.Fatal("release denial ignored")
	}
	cluster.transport["DELETE leases"] = true
	if e := k.releaseLease(ctx, leaseReservation{Name: name, UID: "u"}); e == nil {
		t.Fatal("release transport failure ignored")
	}
	cluster.transport["DELETE leases"] = false
	// A slot whose stale holder vanished is created on retry.
	cluster.leases[name] = &fakeObject{Metadata: sessionMetadata{Name: name, UID: "stale", Labels: map[string]string{"app": slotLabelValue, sessionOwnerLabel: owner}, Created: old}}
	if slot, _, e := k.reserveLease(ctx, owner); e != nil || slot != 0 {
		t.Fatal(slot, e)
	}
	cluster.leases[name].Metadata.Labels[sessionOwnerLabel] = "other"
	if _, _, e := k.reserveLease(ctx, owner); e == nil {
		t.Fatal("foreign slot was not an error")
	}
}

func TestCreatedLeaseIdentityRequired(t *testing.T) {
	k := fakeCLI(func(r *http.Request) (int, string, error) { return 201, `{"metadata":{"uid":""}}`, nil })
	if _, _, e := k.createLease(t.Context(), "name", "owner"); e == nil {
		t.Fatal("slot without identity accepted")
	}
}

func TestAssignWarmSkipsIneligibleAndContendedPods(t *testing.T) {
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	pool := warmPoolID("approved")
	now := time.Now().UTC().Format(time.RFC3339)
	idle := map[string]string{"app": "tool-orchestrator-session", warmPoolLabel: pool, warmStateLabel: "idle"}
	labels := func() map[string]string {
		copied := map[string]string{}
		for key, value := range idle {
			copied[key] = value
		}
		return copied
	}
	cluster.pods["tool-orchestrator-warm-"+pool+"-0"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-0", UID: "u0", ResourceVersion: "1", Created: time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), Labels: labels()}, Annotations: map[string]string{}}
	cluster.pods["tool-orchestrator-warm-ffffffff-1"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-ffffffff-1", UID: "u1", ResourceVersion: "1", Created: now, Labels: labels()}, Annotations: map[string]string{}}
	cluster.pods["tool-orchestrator-warm-"+pool+"-2"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-2", UID: "u2", ResourceVersion: "1", Created: "bad", Labels: labels()}, Annotations: map[string]string{}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, assigned := k.assignWarm(ctx, "approved", "owner", []string{"echo"}); assigned {
		t.Fatal("ineligible warm pod assigned")
	}
	contended := &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-3", UID: "u3", ResourceVersion: "1", Created: now, Labels: labels()}, Annotations: map[string]string{}}
	cluster.pods[contended.Metadata.Name] = contended
	cluster.complete = func(object *fakeObject) {}
	// Another replica changes the resourceVersion first: the test operation fails.
	k.Client.Transport = roundTripper(func(r *http.Request) (*http.Response, error) {
		if r.Method == "PATCH" {
			cluster.mu.Lock()
			contended.Metadata.ResourceVersion = "99"
			cluster.mu.Unlock()
		}
		return cluster.serve(r)
	})
	if _, assigned := k.assignWarm(ctx, "approved", "owner", []string{"echo"}); assigned {
		t.Fatal("contended pod assigned twice")
	}
	cluster.transport["GET pods"] = true
	if _, assigned := k.assignWarm(ctx, "approved", "owner", []string{"echo"}); assigned {
		t.Fatal("inventory failure assigned a pod")
	}
}

func TestWarmPoolMaintenanceBoundsAndExpiry(t *testing.T) {
	cluster := newFakeCluster()
	config := warmConfig("")
	config.Skills["approved"].Warm.MinIdle = 2
	k := cluster.cli(config)
	if created, e := k.MaintainWarmPools(t.Context()); e != nil || created != 2 {
		t.Fatal(created, e)
	}
	if created, e := k.MaintainWarmPools(t.Context()); e != nil || created != 0 || len(cluster.pods) != 2 {
		t.Fatal("pool exceeded max", created, e, len(cluster.pods))
	}
	for _, pod := range cluster.pods {
		pod.Metadata.Created = time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
		break
	}
	// The expiring pod is deleted; its name is reused on a later round.
	if _, e := k.MaintainWarmPools(t.Context()); e != nil || len(cluster.pods) != 1 {
		t.Fatal(len(cluster.pods), e)
	}
	if created, e := k.MaintainWarmPools(t.Context()); e != nil || created != 1 {
		t.Fatal(created, e)
	}
	for name, mutate := range map[string]func(*fakeCluster){
		"inventory": func(c *fakeCluster) { c.fail["GET pods"] = 500 },
		"transport": func(c *fakeCluster) { c.transport["POST pods"] = true },
		"denied":    func(c *fakeCluster) { c.fail["POST pods"] = 403 },
	} {
		t.Run(name, func(t *testing.T) {
			c := newFakeCluster()
			mutate(c)
			if _, e := c.cli(warmConfig("")).MaintainWarmPools(t.Context()); e == nil {
				t.Fatal("maintenance failure hidden")
			}
		})
	}
	// Assigned and malformed pods are not counted as idle or deleted.
	c := newFakeCluster()
	pool := warmPoolID("approved")
	c.pods["tool-orchestrator-warm-"+pool+"-0"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-0", UID: "u", ResourceVersion: "1", Created: "bad", Labels: map[string]string{"app": "tool-orchestrator-session", warmPoolLabel: pool, warmStateLabel: "idle"}}}
	c.pods["tool-orchestrator-warm-"+pool+"-1"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-1", UID: "v", ResourceVersion: "1", Created: time.Now().UTC().Format(time.RFC3339), Labels: map[string]string{"app": "tool-orchestrator-session", warmPoolLabel: pool, warmStateLabel: "assigned"}}}
	if created, e := c.cli(warmConfig("")).MaintainWarmPools(t.Context()); e != nil || created != 0 || len(c.pods) != 2 {
		t.Fatal(created, e, len(c.pods))
	}
}

func TestWarmLoopReportsAndStops(t *testing.T) {
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	events := make(chan MaintenanceEvent, 8)
	k.Maintenance = func(event MaintenanceEvent) { events <- event }
	ctx, cancel := context.WithCancel(t.Context())
	ticks := make(chan time.Time)
	done := make(chan struct{})
	go func() { k.warmLoop(ctx, ticks); close(done) }()
	if event := <-events; event.Outcome != "warm_sessions_created" || event.Reclaimed != 1 {
		t.Fatal(event)
	}
	cluster.mu.Lock()
	cluster.fail["GET pods"] = 500
	cluster.mu.Unlock()
	k.wakeWarmPools()
	if event := <-events; event.Outcome != "warm_pool_maintenance_failed" {
		t.Fatal(event)
	}
	ticks <- time.Now()
	cancel()
	<-done
	cancelled, stop := context.WithCancel(t.Context())
	stop()
	k.warmLoop(cancelled, ticks)
	reconcile, end := context.WithCancel(t.Context())
	end()
	k.Reconcile(reconcile)
}

func TestReconcilerReclaimsStaleWarmPodsAndSlots(t *testing.T) {
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	pool := warmPoolID("approved")
	owner := sessionOwner(testSubject)
	old := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	cluster.pods["tool-orchestrator-warm-"+pool+"-0"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-0", UID: "u0", Created: old, Labels: map[string]string{"app": "tool-orchestrator-session", warmPoolLabel: pool}}}
	cluster.pods["tool-orchestrator-warm-"+pool+"-1"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-1", UID: "u1", Created: time.Now().UTC().Format(time.RFC3339), Labels: map[string]string{"app": "tool-orchestrator-session", warmPoolLabel: pool}}}
	cluster.leases["tool-orchestrator-slot-"+owner+"-0"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-slot-" + owner + "-0", UID: "l0", Created: old, Labels: map[string]string{"app": slotLabelValue, sessionOwnerLabel: owner}}}
	cluster.leases["tool-orchestrator-slot-"+owner+"-1"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-slot-" + owner + "-1", UID: "l1", Created: time.Now().UTC().Format(time.RFC3339), Labels: map[string]string{"app": slotLabelValue, sessionOwnerLabel: owner}}}
	count, e := k.ReconcileOnce(t.Context())
	if e != nil || count != 2 || len(cluster.pods) != 1 || len(cluster.leases) != 1 {
		t.Fatal(count, e, len(cluster.pods), len(cluster.leases))
	}
	cluster.leases["foreign"] = &fakeObject{Metadata: sessionMetadata{Name: "foreign", UID: "x", Created: old, Labels: map[string]string{"app": slotLabelValue}}}
	if _, e = k.ReconcileOnce(t.Context()); e == nil || cluster.leases["foreign"] == nil {
		t.Fatal("foreign slot deleted or hidden")
	}
	delete(cluster.leases, "foreign")
	for name, mutate := range map[string]func(*fakeCluster){
		"pods":           func(c *fakeCluster) { c.fail["GET pods"] = 500 },
		"transport":      func(c *fakeCluster) { c.transport["GET leases"] = true },
		"status":         func(c *fakeCluster) { c.fail["GET leases"] = 500 },
		"release":        func(c *fakeCluster) { c.fail["DELETE leases"] = 500 },
		"warm transport": func(c *fakeCluster) { c.transport["DELETE pods"] = true },
		"warm denied":    func(c *fakeCluster) { c.fail["DELETE pods"] = 500 },
	} {
		t.Run(name, func(t *testing.T) {
			c := newFakeCluster()
			c.pods["tool-orchestrator-warm-"+pool+"-0"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-0", UID: "u0", Created: old, Labels: map[string]string{"app": "tool-orchestrator-session", warmPoolLabel: pool}}}
			c.leases["tool-orchestrator-slot-"+owner+"-0"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-slot-" + owner + "-0", UID: "l0", Created: old, Labels: map[string]string{"app": slotLabelValue, sessionOwnerLabel: owner}}}
			mutate(c)
			if _, e := c.cli(warmConfig("")).ReconcileOnce(t.Context()); e == nil {
				t.Fatal("reconcile failure hidden")
			}
		})
	}
	if _, e := k.reclaimWarmMetadata(t.Context(), sessionMetadata{Created: "bad"}); e == nil {
		t.Fatal("warm pod without age reclaimed")
	}
	cluster.pods["tool-orchestrator-warm-"+pool+"-2"] = &fakeObject{Metadata: sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-2", UID: "current", Created: old}}
	if removed, e := k.reclaimWarmMetadata(t.Context(), sessionMetadata{Name: "tool-orchestrator-warm-" + pool + "-2", UID: "replaced", Created: old}); e != nil || removed {
		t.Fatal("replacement warm pod deleted", removed, e)
	}
}

func TestLeaseInventoryIsBounded(t *testing.T) {
	pages := 0
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		pages++
		if r.URL.Query().Get("continue") == "bad" {
			return 200, `{"metadata":{},"items":{}}`, nil
		}
		return 200, `{"metadata":{"continue":"more"},"items":null}`, nil
	})
	k.Config = warmConfig("")
	if _, e := k.reconcileLeasesOnce(t.Context()); e == nil || pages != inventoryMaxPages {
		t.Fatal("unbounded slot inventory", pages, e)
	}
	invalid := fakeCLI(func(r *http.Request) (int, string, error) { return 200, `{"metadata":{},"items":{}}`, nil })
	if _, e := invalid.reconcileLeasesOnce(t.Context()); e == nil {
		t.Fatal("invalid slot inventory accepted")
	}
}

func TestPodPollingToleratesBoundedTransientFailures(t *testing.T) {
	gets := 0
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		if r.Method == "GET" {
			gets++
			if gets <= 2 {
				return 503, "{}", nil
			}
			return 200, `{"metadata":{"uid":"fixture-pod-uid"},"status":{"containerStatuses":[{"state":{"terminated":{"exitCode":0,"message":"{\"stdout\":\"ok\",\"stderr\":\"\",\"exit_code\":0}"}}}]}}`, nil
		}
		return 201, `{}`, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	exit := -1
	if out, e := k.waitForPod(ctx, sessionReservation{Name: "pod", UID: "fixture-pod-uid"}, &exit); e != nil || !strings.Contains(string(out), "ok") {
		t.Fatal(string(out), e)
	}
	always := fakeCLI(func(r *http.Request) (int, string, error) { return 429, "{}", nil })
	if _, e := always.waitForPod(ctx, sessionReservation{Name: "pod", UID: "fixture-pod-uid"}, &exit); e == nil {
		t.Fatal("persistent API failure accepted")
	}
}

func TestReservationReleaseFailureIsReported(t *testing.T) {
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	cluster.fail["DELETE leases"] = 500
	if _, e := k.deleteReservation(t.Context(), sessionReservation{Name: "pod", UID: "u", LeaseName: "slot", LeaseUID: "l"}); e == nil {
		t.Fatal("slot release failure hidden")
	}
}

func TestColdFallbackReportsBusySlotAndLoopStopsAfterRound(t *testing.T) {
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	owner := sessionOwner(testSubject)
	name := "tool-orchestrator-session-" + owner + "-0"
	cluster.pods[name] = &fakeObject{Metadata: sessionMetadata{Name: name, UID: "young", Created: time.Now().UTC().Format(time.RFC3339), Labels: map[string]string{sessionOwnerLabel: owner}}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, e := k.reserveLeased(ctx, testSubject, "unwarmed", Skill{TimeoutSeconds: 3, MemoryMi: 64, CPUMilli: 100, DiskMi: 8}, []string{"echo"}); orchestrator.Code(e) != "overloaded" || len(cluster.leases) != 0 {
		t.Fatal(e, len(cluster.leases))
	}
	loop, stop := context.WithCancel(t.Context())
	k.Maintenance = func(MaintenanceEvent) { stop() }
	k.warmLoop(loop, make(chan time.Time))
}

// Arguments the cold path accepts must not be lost on a warm pod. HTML
// characters used to be escaped (6 bytes each), so 4000 '<' exceeded the
// runtime's assignment bound and the call ended at its deadline. They are now
// assigned as written; an argv that still encodes over the bound (escaped
// control characters) takes the cold path instead.
func TestWarmAssignmentFitsTheRuntimeOrFallsBackCold(t *testing.T) {
	cluster := newFakeCluster()
	k := cluster.cli(warmConfig(""))
	if created, e := k.MaintainWarmPools(t.Context()); e != nil || created != 1 {
		t.Fatal(created, e)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	html := []string{"echo", strings.Repeat("<", 4000), strings.Repeat("&>", 6000)}
	if _, e := parseCLIArguments(json.RawMessage(`{"argv":["echo","`+html[1]+`","`+html[2]+`"]}`), k.Config.Skills["approved"]); e != nil {
		t.Fatal("cold path rejects the argv", e)
	}
	reservation, e := k.reserveLeased(ctx, testSubject, "approved", k.Config.Skills["approved"], html)
	if e != nil || !strings.HasPrefix(reservation.Name, "tool-orchestrator-warm-") {
		t.Fatal("argv the cold path accepts was not assigned warm", reservation, e)
	}
	assignment := cluster.pods[reservation.Name].Annotations[warmAssignmentAnnotation]
	var decoded struct {
		Argv []string `json:"argv"`
	}
	if len(assignment) > maximumWarmAssignmentBytes || json.Unmarshal([]byte(assignment), &decoded) != nil || !slices.Equal(decoded.Argv, html) {
		t.Fatal("assignment exceeds the runtime bound or changed the argv", len(assignment))
	}
	escaped := []string{"echo", strings.Repeat("\x01", 16000)}
	other := orchestrator.Subject{TenantID: "t", ActorID: "other", AgentID: "a", SessionID: "s"}
	if _, e := k.MaintainWarmPools(t.Context()); e != nil {
		t.Fatal(e)
	}
	patches := cluster.patches
	reservation, e = k.reserveLeased(ctx, other, "approved", k.Config.Skills["approved"], escaped)
	if e != nil || !strings.HasPrefix(reservation.Name, "tool-orchestrator-session-") || cluster.patches != patches {
		t.Fatal("oversized assignment was not routed to the cold path", reservation, e)
	}
	if _, fits := warmAssignment(time.Now(), escaped); fits {
		t.Fatal("oversized assignment accepted")
	}
}
