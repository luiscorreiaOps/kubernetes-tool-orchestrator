package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const (
	sessionJobManager = "tool-orchestrator.dev/session-controller"
	batchAPIVersion   = "batch/v1"
)

type sessionJob struct {
	Metadata sessionMetadata `json:"metadata"`
	Spec     struct {
		ManagedBy string `json:"managedBy"`
		Suspend   *bool  `json:"suspend"`
	} `json:"spec"`
}

func (k *KubernetesCLI) jobAPI(ctx context.Context, method, path string, payload any) (int, []byte, error) {
	return k.resourceAPI(ctx, method, "/apis/batch/v1/namespaces/"+k.Config.Namespace+"/jobs"+path, payload)
}

func (k *KubernetesCLI) job(pod map[string]any, name string, timeout int) map[string]any {
	metadata := pod[k8sMetadata].(map[string]any)
	labels := metadata[k8sLabels].(map[string]string)
	labels["tool-orchestrator-job-slot"] = name
	return map[string]any{"apiVersion": batchAPIVersion, "kind": "Job", k8sMetadata: map[string]any{"name": name, k8sLabels: labels}, "spec": map[string]any{
		"managedBy": sessionJobManager, "suspend": true, "manualSelector": true,
		"selector":    map[string]any{"matchLabels": map[string]string{"tool-orchestrator-job-slot": name}},
		"parallelism": 1, "completions": 1, "backoffLimit": 0, "activeDeadlineSeconds": timeout, "ttlSecondsAfterFinished": 60,
		"template": map[string]any{k8sMetadata: map[string]any{k8sLabels: labels, "annotations": metadata["annotations"]}, "spec": pod["spec"]},
	}}
}

func decodeSessionJob(body []byte, name string, suspended bool) (sessionJob, error) {
	var job sessionJob
	if json.Unmarshal(body, &job) != nil || job.Metadata.Name != name || !orchestrator.ValidText(job.Metadata.UID, 128) || !orchestrator.ValidText(job.Metadata.ResourceVersion, 128) || job.Spec.ManagedBy != sessionJobManager || job.Spec.Suspend == nil || *job.Spec.Suspend != suspended {
		return job, fmt.Errorf("session Job manager or identity unavailable")
	}
	return job, nil
}

func (k *KubernetesCLI) createJobSession(ctx context.Context, s orchestrator.Subject, skill Skill, argv []string, name string) (sessionReservation, bool, error) {
	pod := k.pod(ctx, s, skill, argv, name)
	status, body, err := k.jobAPI(ctx, "POST", "", k.job(pod, name, skill.TimeoutSeconds))
	if err != nil {
		return sessionReservation{}, false, err
	}
	if status == 409 {
		return sessionReservation{}, false, nil
	}
	if status != 201 {
		return sessionReservation{}, false, fmt.Errorf("session Job creation denied")
	}
	job, err := decodeSessionJob(body, name, true)
	// Cleanup uses only the API-assigned UID, never a model value or name alone.
	if err != nil {
		if orchestrator.ValidText(job.Metadata.UID, 128) {
			k.abandonJob(ctx, name, job.Metadata.UID)
		}
		return sessionReservation{}, false, err
	}
	accepted := false
	defer func() {
		if !accepted {
			k.abandonJob(ctx, name, job.Metadata.UID)
		}
	}()
	patch := []map[string]any{
		{"op": "test", "path": "/metadata/uid", patchValue: job.Metadata.UID},
		{"op": "test", "path": "/metadata/resourceVersion", patchValue: job.Metadata.ResourceVersion},
		{"op": "test", "path": "/spec/managedBy", patchValue: sessionJobManager},
		{"op": "test", "path": "/spec/suspend", patchValue: true},
		{"op": "replace", "path": "/spec/suspend", patchValue: false},
	}
	status, body, err = k.jobAPI(ctx, "PATCH", "/"+name, patch)
	if err != nil || status != 200 {
		return sessionReservation{}, false, fmt.Errorf("session Job activation denied")
	}
	activated, err := decodeSessionJob(body, name, false)
	if err != nil || activated.Metadata.UID != job.Metadata.UID {
		return sessionReservation{}, false, fmt.Errorf("session Job activation identity changed")
	}
	pod[k8sMetadata].(map[string]any)["ownerReferences"] = []any{map[string]any{"apiVersion": batchAPIVersion, "kind": "Job", "name": name, "uid": job.Metadata.UID, "controller": true, "blockOwnerDeletion": false}}
	reservation, created, err := k.postSessionPod(ctx, pod, name)
	if err != nil {
		return sessionReservation{}, false, err
	}
	if !created {
		// The deferred cleanup abandons this Job; the caller may try another slot.
		return sessionReservation{}, false, nil
	}
	reservation.JobUID = job.Metadata.UID
	reservation.JobStart = time.Now().UTC().Format(time.RFC3339)
	accepted = true
	return reservation, true, nil
}

func (k *KubernetesCLI) abandonJob(ctx context.Context, name, uid string) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	status, err := k.deleteJob(cleanup, name, uid)
	if (err != nil || (status != 200 && status != 202 && status != 404)) && k.Maintenance != nil {
		k.Maintenance(MaintenanceEvent{Component: "cli-job-controller", Outcome: "job_cleanup_failed"})
	}
}

func (k *KubernetesCLI) deleteJob(ctx context.Context, name, uid string) (int, error) {
	status, _, err := k.jobAPI(ctx, "DELETE", "/"+name, map[string]any{"propagationPolicy": "Background", "preconditions": map[string]string{"uid": uid}})
	return status, err
}

func (k *KubernetesCLI) startJob(ctx context.Context, reservation sessionReservation) error {
	return k.updateJobStatus(ctx, reservation, map[string]any{"active": 1, "startTime": reservation.JobStart})
}

func (k *KubernetesCLI) finishJob(ctx context.Context, reservation sessionReservation, success bool) error {
	now := time.Now().UTC().Format(time.RFC3339)
	condition, target, reason, count := "Failed", "FailureTarget", "SessionFailed", "failed"
	if success {
		condition, target, reason, count = "Complete", "SuccessCriteriaMet", "SessionCompleted", "succeeded"
	}
	state := map[string]any{"active": 0, "startTime": reservation.JobStart, count: 1, "conditions": []any{
		map[string]any{"type": target, "status": "True", "reason": reason, "lastTransitionTime": now, "lastProbeTime": now},
		map[string]any{"type": condition, "status": "True", "reason": reason, "lastTransitionTime": now, "lastProbeTime": now},
	}}
	if success {
		state["completionTime"] = now
	}
	return k.updateJobStatus(ctx, reservation, state)
}

func (k *KubernetesCLI) updateJobStatus(ctx context.Context, reservation sessionReservation, state map[string]any) error {
	patch := []map[string]any{{"op": "test", "path": "/metadata/uid", patchValue: reservation.JobUID}, {"op": "add", "path": "/status", patchValue: state}}
	status, _, err := k.jobAPI(ctx, "PATCH", "/"+reservation.Name+"/status", patch)
	if err != nil || status != 200 {
		return fmt.Errorf("session Job status update failed")
	}
	return nil
}

func verifySessionJobOwner(body []byte, reservation sessionReservation) error {
	var pod struct {
		Metadata struct {
			Owners []struct {
				APIVersion string `json:"apiVersion"`
				Kind       string `json:"kind"`
				Name       string `json:"name"`
				UID        string `json:"uid"`
				Controller bool   `json:"controller"`
			} `json:"ownerReferences"`
		} `json:"metadata"`
	}
	if json.Unmarshal(body, &pod) != nil || len(pod.Metadata.Owners) != 1 {
		return fmt.Errorf("session Pod Job ownership unavailable")
	}
	owner := pod.Metadata.Owners[0]
	if owner.APIVersion != batchAPIVersion || owner.Kind != "Job" || owner.Name != reservation.Name || owner.UID != reservation.JobUID || !owner.Controller {
		return fmt.Errorf("session Pod Job ownership changed")
	}
	return nil
}

func (k *KubernetesCLI) reclaimJobSlot(ctx context.Context, name, owner string) (bool, error) {
	status, body, err := k.jobAPI(ctx, "GET", "/"+name, nil)
	if err != nil {
		return false, err
	}
	if status == 404 {
		return true, nil
	}
	if status != 200 {
		return false, fmt.Errorf("session Job unavailable")
	}
	var job sessionJob
	if json.Unmarshal(body, &job) != nil || job.Metadata.Name != name || job.Spec.ManagedBy != sessionJobManager || !orchestrator.ValidText(job.Metadata.UID, 128) || job.Metadata.Labels[sessionOwnerLabel] != owner {
		return false, fmt.Errorf("session Job ownership unavailable")
	}
	created, err := time.Parse(time.RFC3339, job.Metadata.Created)
	if err != nil {
		return false, fmt.Errorf("session Job age unavailable")
	}
	if time.Since(created) <= maximumReservationAge {
		return false, nil
	}
	status, err = k.deleteJob(ctx, name, job.Metadata.UID)
	if err != nil {
		return false, err
	}
	if status == 409 {
		return false, nil
	}
	if status != 200 && status != 202 && status != 404 {
		return false, fmt.Errorf("stale session Job cleanup denied")
	}
	return true, nil
}

func (k *KubernetesCLI) reconcileJobsOnce(ctx context.Context) (int, error) {
	return reconcileInventory(ctx, k.jobInventory, k.reclaimJobInventory, "session Job inventory ownership invalid", "session Job inventory exceeds supported ceiling")
}

func (k *KubernetesCLI) jobInventory(ctx context.Context, continuation string) ([]sessionMetadata, string, error) {
	query := "?limit=16&labelSelector=app%3Dtool-orchestrator-session&continue=" + url.QueryEscape(continuation)
	status, body, err := k.jobAPI(ctx, "GET", query, nil)
	if err != nil || status != 200 {
		return nil, "", fmt.Errorf("session Job inventory unavailable")
	}
	items, next, valid := decodeInventory(body)
	if !valid {
		return nil, "", fmt.Errorf("invalid session Job inventory")
	}
	return items, next, nil
}

func (k *KubernetesCLI) reclaimJobInventory(ctx context.Context, items []sessionMetadata) (int, bool, error) {
	count, foreign := 0, false
	for _, item := range items {
		match := sessionNamePattern.FindStringSubmatch(item.Name)
		if len(match) != 2 || match[1] != item.Labels[sessionOwnerLabel] {
			// Never delete it, but keep recovering every verified Job.
			foreign = true
			continue
		}
		reclaimed, err := k.reclaimExpiredJob(ctx, item, match[1])
		if err != nil {
			return count, foreign, err
		}
		if reclaimed {
			count++
		}
	}
	return count, foreign, nil
}

func (k *KubernetesCLI) reclaimExpiredJob(ctx context.Context, item sessionMetadata, owner string) (bool, error) {
	created, err := time.Parse(time.RFC3339, item.Created)
	if err != nil {
		return false, fmt.Errorf("session Job inventory age invalid")
	}
	if time.Since(created) <= maximumReservationAge {
		return false, nil
	}
	return k.reclaimJobSlot(ctx, item.Name, owner)
}

// Kubernetes object and JSON patch field names.
const (
	k8sLabels   = "labels"
	k8sMetadata = "metadata"
	patchValue  = "value"
)
