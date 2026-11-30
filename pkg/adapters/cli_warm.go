package adapters

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// WarmPool keeps a bounded number of idle, unassigned session pods for one
// skill so a call does not wait for pod creation, scheduling, and image start.
// A warm pod has no owner, arguments, or credentials until it is assigned. It
// executes exactly one assignment and is then deleted; it is never reused.
type WarmPool struct {
	MinIdle     int    `json:"min_idle"`
	Max         int    `json:"max"`
	IdleSeconds int    `json:"idle_seconds"`
	Fallback    string `json:"fallback,omitempty"`
}

const (
	warmAssignmentAnnotation = "tool-orchestrator.dev/assignment"
	warmStateLabel           = "tool-orchestrator-state"
	warmPoolLabel            = "tool-orchestrator-pool"
	slotLabelValue           = "tool-orchestrator-slot"
	warmAssignmentMargin     = 5 * time.Second
	// maximumWarmAssignmentBytes is the assignment the session runtime reads
	// (maximumAssignmentBytes in cmd/session-runtime); keep them equal.
	maximumWarmAssignmentBytes = 20 << 10
	maximumWarmIdleSeconds     = 300
	maximumWarmPods            = 8
	maximumWarmAge             = maximumWarmIdleSeconds*time.Second + maximumReservationAge
	warmMaintenanceInterval    = 2 * time.Second
	metadataLabelsPath         = "/metadata/labels/"
	errorCodeOverloaded        = "overloaded"
	preconditionsField         = "preconditions"
)

var warmNamePattern = regexp.MustCompile(`^tool-orchestrator-warm-([a-f0-9]{8})-[0-7]$`)
var slotNamePattern = regexp.MustCompile(`^tool-orchestrator-slot-([a-f0-9]{32})-[0-7]$`)

func validateWarmPools(config CLIConfig) error {
	total := 0
	for _, skill := range config.Skills {
		w := skill.Warm
		if w == nil {
			continue
		}
		if config.ExecutionBackend == "job" {
			return fmt.Errorf("warm sessions require the pod execution backend")
		}
		if w.MinIdle < 1 || w.Max < w.MinIdle || w.Max > maximumWarmPods || w.IdleSeconds < 30 || w.IdleSeconds > maximumWarmIdleSeconds || (w.Fallback != "" && w.Fallback != "cold" && w.Fallback != "reject") {
			return fmt.Errorf("invalid warm session pool")
		}
		total += w.Max
	}
	if total > maximumWarmPods {
		return fmt.Errorf("warm session pools exceed the namespace envelope")
	}
	return nil
}

// leaseMode is enabled whenever any skill uses warm sessions. Per-user slots
// are then Lease objects shared by warm and cold executions, so one user cannot
// hold more than max_pods_per_user executions across both paths or replicas.
func (k *KubernetesCLI) leaseMode() bool {
	for _, skill := range k.Config.Skills {
		if skill.Warm != nil {
			return true
		}
	}
	return false
}

func warmPoolID(skillName string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(skillName)))[:8]
}

func (k *KubernetesCLI) leaseAPI(ctx context.Context, method, path string, payload any) (int, []byte, error) {
	return k.resourceAPI(ctx, method, "/apis/coordination.k8s.io/v1/namespaces/"+k.Config.Namespace+"/leases"+path, payload)
}

func (k *KubernetesCLI) reserveLeased(ctx context.Context, s orchestrator.Subject, skillName string, skill Skill, argv []string) (reservation sessionReservation, err error) {
	owner := sessionOwner(s)
	slot, lease, err := k.reserveLease(ctx, owner)
	if err != nil {
		return sessionReservation{}, err
	}
	defer func() {
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_ = k.releaseLease(cleanup, lease)
		}
	}()
	if skill.Warm != nil {
		warm, assigned := k.assignWarm(ctx, skillName, owner, argv)
		k.wakeWarmPools()
		if assigned {
			warm.LeaseName, warm.LeaseUID = lease.Name, lease.UID
			return warm, nil
		}
		if skill.Warm.Fallback == "reject" {
			return sessionReservation{}, &orchestrator.Error{Code: errorCodeOverloaded, Message: "no warm session available"}
		}
	}
	name := fmt.Sprintf("tool-orchestrator-session-%s-%d", owner, slot)
	cold, created, err := k.reserveSlot(ctx, s, skill, argv, name, owner)
	if err != nil {
		return sessionReservation{}, err
	}
	if !created {
		return sessionReservation{}, &orchestrator.Error{Code: errorCodeOverloaded, Message: "session slot is still being released"}
	}
	cold.LeaseName, cold.LeaseUID = lease.Name, lease.UID
	return cold, nil
}

type leaseReservation struct{ Name, UID string }

func (k *KubernetesCLI) reserveLease(ctx context.Context, owner string) (int, leaseReservation, error) {
	for slot := 0; slot < k.Config.MaxPodsPerUser; slot++ {
		name := fmt.Sprintf("tool-orchestrator-slot-%s-%d", owner, slot)
		lease, created, e := k.createLease(ctx, name, owner)
		if e == nil && !created {
			var reclaimed bool
			reclaimed, e = k.reclaimLease(ctx, name, owner)
			if e == nil && reclaimed {
				lease, created, e = k.createLease(ctx, name, owner)
			}
		}
		if e != nil {
			return 0, leaseReservation{}, e
		}
		if created {
			return slot, lease, nil
		}
	}
	return 0, leaseReservation{}, &orchestrator.Error{Code: errorCodeOverloaded, Message: "per-user pod limit reached"}
}

func (k *KubernetesCLI) createLease(ctx context.Context, name, owner string) (leaseReservation, bool, error) {
	status, body, e := k.leaseAPI(ctx, "POST", "", map[string]any{
		"apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
		"metadata": map[string]any{"name": name, "labels": map[string]string{"app": slotLabelValue, sessionOwnerLabel: owner}},
		"spec":     map[string]any{"holderIdentity": "tool-orchestrator-cli-controller", "leaseDurationSeconds": int(maximumReservationAge / time.Second)}})
	if e != nil {
		return leaseReservation{}, false, e
	}
	if status == 409 {
		return leaseReservation{}, false, nil
	}
	if status == 403 && bytes.Contains(body, []byte("exceeded quota")) {
		return leaseReservation{}, false, &orchestrator.Error{Code: errorCodeOverloaded, Message: "session slot quota reached"}
	}
	if status != 201 {
		return leaseReservation{}, false, fmt.Errorf("session slot creation denied")
	}
	var lease struct {
		Metadata sessionMetadata `json:"metadata"`
	}
	if json.Unmarshal(body, &lease) != nil || !orchestrator.ValidText(lease.Metadata.UID, 128) {
		return leaseReservation{}, false, fmt.Errorf("created session slot identity unavailable")
	}
	return leaseReservation{Name: name, UID: lease.Metadata.UID}, true, nil
}

func (k *KubernetesCLI) reclaimLease(ctx context.Context, name, owner string) (bool, error) {
	status, body, e := k.leaseAPI(ctx, "GET", "/"+name, nil)
	if e != nil {
		return false, e
	}
	if status == 404 {
		return true, nil
	}
	var lease struct {
		Metadata sessionMetadata `json:"metadata"`
	}
	if status != 200 || json.Unmarshal(body, &lease) != nil {
		return false, fmt.Errorf("session slot unavailable")
	}
	return k.reclaimLeaseMetadata(ctx, owner, lease.Metadata)
}

// reclaimLeaseMetadata deletes only a verified, UID-fenced slot older than any
// execution could legitimately hold it.
func (k *KubernetesCLI) reclaimLeaseMetadata(ctx context.Context, owner string, metadata sessionMetadata) (bool, error) {
	if !orchestrator.ValidText(metadata.UID, 128) || metadata.Labels[sessionOwnerLabel] != owner {
		return false, fmt.Errorf("session slot ownership unavailable")
	}
	created, e := time.Parse(time.RFC3339, metadata.Created)
	if e != nil {
		return false, fmt.Errorf("session slot age unavailable")
	}
	if time.Since(created) <= maximumReservationAge {
		return false, nil
	}
	if e = k.releaseLease(ctx, leaseReservation{Name: metadata.Name, UID: metadata.UID}); e != nil {
		return false, e
	}
	return true, nil
}

func (k *KubernetesCLI) releaseLease(ctx context.Context, lease leaseReservation) error {
	status, _, e := k.leaseAPI(ctx, http.MethodDelete, "/"+lease.Name, map[string]any{preconditionsField: map[string]string{"uid": lease.UID}})
	if e != nil {
		return e
	}
	if status != 200 && status != 202 && status != 404 && status != 409 {
		return fmt.Errorf("session slot release denied")
	}
	return nil
}

// assignWarm atomically converts one idle pod into this caller's execution. The
// JSON patch tests the resourceVersion and idle state, so concurrent replicas
// cannot assign the same pod. Any failure leaves the cold path available.
func (k *KubernetesCLI) assignWarm(ctx context.Context, skillName, owner string, argv []string) (sessionReservation, bool) {
	deadline, _ := ctx.Deadline()
	assignment, fits := warmAssignment(deadline, argv)
	if !fits {
		return sessionReservation{}, false
	}
	pool := warmPoolID(skillName)
	idle := k.Config.Skills[skillName].Warm.IdleSeconds
	items, ok := k.warmInventory(ctx, pool, true)
	if !ok {
		return sessionReservation{}, false
	}
	for _, item := range items {
		created, e := time.Parse(time.RFC3339, item.Created)
		match := warmNamePattern.FindStringSubmatch(item.Name)
		if e != nil || len(match) != 2 || match[1] != pool || !orchestrator.ValidText(item.UID, 128) || !orchestrator.ValidText(item.ResourceVersion, 128) ||
			time.Since(created) >= time.Duration(idle)*time.Second-warmAssignmentMargin {
			continue
		}
		status, _, e := k.api(ctx, "PATCH", "/"+item.Name, []map[string]any{
			{"op": "test", "path": "/metadata/resourceVersion", patchValue: item.ResourceVersion},
			{"op": "test", "path": metadataLabelsPath + warmStateLabel, patchValue: "idle"},
			{"op": "replace", "path": metadataLabelsPath + warmStateLabel, patchValue: "assigned"},
			{"op": "add", "path": metadataLabelsPath + sessionOwnerLabel, patchValue: owner},
			{"op": "add", "path": "/metadata/annotations/" + jsonPointerEscape(warmAssignmentAnnotation), patchValue: assignment},
		})
		if e == nil && status == 200 {
			return sessionReservation{Name: item.Name, UID: item.UID}, true
		}
	}
	return sessionReservation{}, false
}

// warmAssignment encodes the one assignment of a warm pod. HTML characters
// stay unescaped, so they take one byte as on the cold path; arguments that
// still encode larger than the session runtime reads (control characters,
// quotes and backslashes are escaped) are not assigned, and the call takes
// the skill's fallback instead of a pod that would reject it at the deadline.
func warmAssignment(deadline time.Time, argv []string) (string, bool) {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(map[string]any{"deadline_unix_ms": deadline.UnixMilli(), "argv": argv})
	assignment := bytes.TrimSuffix(encoded.Bytes(), []byte("\n"))
	return string(assignment), len(assignment) <= maximumWarmAssignmentBytes
}

func jsonPointerEscape(value string) string {
	escaped := ""
	for _, r := range value {
		switch r {
		case '~':
			escaped += "~0"
		case '/':
			escaped += "~1"
		default:
			escaped += string(r)
		}
	}
	return escaped
}

func (k *KubernetesCLI) warmInventory(ctx context.Context, pool string, idleOnly bool) ([]sessionMetadata, bool) {
	selector := "app=tool-orchestrator-session," + warmPoolLabel + "=" + pool
	if idleOnly {
		selector += "," + warmStateLabel + "=idle"
	}
	status, body, e := k.api(ctx, "GET", "?limit=16&labelSelector="+url.QueryEscape(selector), nil)
	if e != nil || status != 200 {
		return nil, false
	}
	items, next, valid := decodeInventory(body)
	return items, valid && next == ""
}

func (k *KubernetesCLI) wakeWarmPools() {
	if k.warmWake == nil {
		return
	}
	select {
	case k.warmWake <- struct{}{}:
	default:
	}
}

func (k *KubernetesCLI) warmLoop(ctx context.Context, ticks <-chan time.Time) {
	for {
		if ctx.Err() != nil {
			return
		}
		round, cancel := context.WithTimeout(ctx, 5*time.Second)
		created, e := k.MaintainWarmPools(round)
		cancel()
		if k.Maintenance != nil && ctx.Err() == nil && (e != nil || created > 0) {
			outcome := "warm_sessions_created"
			if e != nil {
				outcome = "warm_pool_maintenance_failed"
			}
			k.Maintenance(MaintenanceEvent{"cli-warm-pool", outcome, created, 0})
		}
		select {
		case <-ctx.Done():
			return
		case <-ticks:
		case <-k.warmWake:
		}
	}
}

// MaintainWarmPools keeps each pool at min_idle fresh pods without exceeding
// max. Warm pod names are deterministic, so replicas cannot overshoot max.
// Idle pods close to expiry are deleted with a resourceVersion precondition so
// a pod that was just assigned is never removed by maintenance.
func (k *KubernetesCLI) MaintainWarmPools(ctx context.Context) (int, error) {
	names := make([]string, 0, len(k.Config.Skills))
	for name, skill := range k.Config.Skills {
		if skill.Warm != nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	created := 0
	for _, name := range names {
		count, e := k.maintainPool(ctx, name, k.Config.Skills[name])
		created += count
		if e != nil {
			return created, e
		}
	}
	return created, nil
}

func (k *KubernetesCLI) maintainPool(ctx context.Context, skillName string, skill Skill) (int, error) {
	pool := warmPoolID(skillName)
	items, ok := k.warmInventory(ctx, pool, false)
	if !ok {
		return 0, fmt.Errorf("warm pool inventory unavailable")
	}
	existing, fresh := k.pruneWarmPool(ctx, skill, items)
	return k.fillWarmPool(ctx, skill, pool, existing, fresh)
}

// pruneWarmPool deletes idle pods close to expiry and returns every existing
// pod name plus the number of fresh idle pods.
func (k *KubernetesCLI) pruneWarmPool(ctx context.Context, skill Skill, items []sessionMetadata) (map[string]bool, int) {
	existing, fresh := map[string]bool{}, 0
	for _, item := range items {
		existing[item.Name] = true
		created, e := time.Parse(time.RFC3339, item.Created)
		if item.Labels[warmStateLabel] != "idle" || e != nil {
			continue
		}
		if time.Since(created) < time.Duration(skill.Warm.IdleSeconds)*time.Second-warmAssignmentMargin {
			fresh++
			continue
		}
		_, _, _ = k.api(ctx, http.MethodDelete, "/"+item.Name, map[string]any{"gracePeriodSeconds": 0, preconditionsField: map[string]string{"uid": item.UID, "resourceVersion": item.ResourceVersion}})
	}
	return existing, fresh
}

// fillWarmPool creates missing deterministic warm pods until min_idle fresh
// pods exist, without exceeding max.
func (k *KubernetesCLI) fillWarmPool(ctx context.Context, skill Skill, pool string, existing map[string]bool, fresh int) (int, error) {
	count := 0
	for index := 0; index < skill.Warm.Max && fresh < skill.Warm.MinIdle; index++ {
		name := fmt.Sprintf("tool-orchestrator-warm-%s-%d", pool, index)
		if existing[name] {
			continue
		}
		status, _, e := k.api(ctx, "POST", "", k.warmPod(skill, pool, name, time.Now()))
		if e != nil {
			return count, e
		}
		if status == 201 {
			fresh++
			count++
		} else if status != 409 {
			return count, fmt.Errorf("warm session creation denied")
		}
	}
	return count, nil
}

// warmPod reuses the reviewed session pod and changes only what an idle pod
// needs: no owner, no arguments, an idle deadline, and a read-only downward API
// file that receives exactly one assignment.
func (k *KubernetesCLI) warmPod(skill Skill, pool, name string, now time.Time) map[string]any {
	pod := k.pod(context.Background(), orchestrator.Subject{}, skill, nil, name)
	metadata := pod["metadata"].(map[string]any)
	metadata["labels"] = map[string]string{"app": "tool-orchestrator-session", warmPoolLabel: pool, warmStateLabel: "idle"}
	spec := pod["spec"].(map[string]any)
	spec["activeDeadlineSeconds"] = skill.Warm.IdleSeconds + skill.TimeoutSeconds + int(warmAssignmentMargin/time.Second)
	container := spec["containers"].([]any)[0].(map[string]any)
	idleDeadline := now.Add(time.Duration(skill.Warm.IdleSeconds) * time.Second).UnixMilli()
	container["args"] = []string{"--await-assignment", "--idle-deadline-unix-ms", strconv.FormatInt(idleDeadline, 10)}
	container["volumeMounts"] = append(container["volumeMounts"].([]any), map[string]any{"name": "assignment", "mountPath": "/assignment", "readOnly": true})
	spec["volumes"] = append(spec["volumes"].([]any), map[string]any{"name": "assignment", "downwardAPI": map[string]any{"items": []any{
		map[string]any{"path": "request", "fieldRef": map[string]string{"fieldPath": "metadata.annotations['" + warmAssignmentAnnotation + "']"}}}}})
	return pod
}

// reclaimWarmMetadata removes warm pods that outlived any idle or execution
// window, for example after every controller replica stopped.
func (k *KubernetesCLI) reclaimWarmMetadata(ctx context.Context, metadata sessionMetadata) (bool, error) {
	created, e := time.Parse(time.RFC3339, metadata.Created)
	if e != nil {
		return false, fmt.Errorf("warm session age unavailable")
	}
	if time.Since(created) <= maximumWarmAge {
		return false, nil
	}
	status, _, e := k.api(ctx, http.MethodDelete, "/"+metadata.Name, map[string]any{"gracePeriodSeconds": 0, preconditionsField: map[string]string{"uid": metadata.UID}})
	if e != nil {
		return false, e
	}
	if status != 200 && status != 202 && status != 404 && status != 409 {
		return false, fmt.Errorf("stale warm session cleanup denied")
	}
	return status != 409, nil
}

func (k *KubernetesCLI) reconcileLeasesOnce(ctx context.Context) (int, error) {
	return reconcileInventory(ctx, k.leaseInventory, k.reclaimLeaseInventory, "session slot ownership invalid", "session slot inventory exceeds supported ceiling")
}

func (k *KubernetesCLI) leaseInventory(ctx context.Context, continuation string) ([]sessionMetadata, string, error) {
	status, body, e := k.leaseAPI(ctx, "GET", "?limit=16&labelSelector="+url.QueryEscape("app="+slotLabelValue)+"&continue="+url.QueryEscape(continuation), nil)
	if e != nil {
		return nil, "", e
	}
	if status != 200 {
		return nil, "", fmt.Errorf("session slot inventory unavailable")
	}
	items, next, valid := decodeInventory(body)
	if !valid {
		return nil, "", fmt.Errorf("invalid session slot inventory")
	}
	return items, next, nil
}

func (k *KubernetesCLI) reclaimLeaseInventory(ctx context.Context, items []sessionMetadata) (int, bool, error) {
	reclaimed, foreign := 0, false
	for _, item := range items {
		match := slotNamePattern.FindStringSubmatch(item.Name)
		if len(match) != 2 || match[1] != item.Labels[sessionOwnerLabel] {
			foreign = true
			continue
		}
		removed, e := k.reclaimLeaseMetadata(ctx, match[1], item)
		if e != nil {
			return reclaimed, foreign, e
		}
		if removed {
			reclaimed++
		}
	}
	return reclaimed, foreign, nil
}
