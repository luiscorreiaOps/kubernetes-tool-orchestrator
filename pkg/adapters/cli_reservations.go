package adapters

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"time"
)

const sessionOwnerLabel = "tool-orchestrator-owner"
const maximumReservationAge = 130 * time.Second

type sessionReservation struct{ Name, UID, JobUID, JobStart, LeaseName, LeaseUID string }
type sessionMetadata struct {
	Name            string            `json:"name"`
	UID             string            `json:"uid"`
	Created         string            `json:"creationTimestamp"`
	ResourceVersion string            `json:"resourceVersion"`
	Labels          map[string]string `json:"labels"`
}

func sessionOwner(s orchestrator.Subject) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(s.TenantID+"\x00"+s.ActorID)))[:32]
}

func (k *KubernetesCLI) reservePod(ctx context.Context, s orchestrator.Subject, skill Skill, argv []string) (sessionReservation, error) {
	owner := sessionOwner(s)
	for slot := 0; slot < k.Config.MaxPodsPerUser; slot++ {
		name := fmt.Sprintf("tool-orchestrator-session-%s-%d", owner, slot)
		reservation, created, e := k.reserveSlot(ctx, s, skill, argv, name, owner)
		if e != nil {
			return sessionReservation{}, e
		}
		if created {
			return reservation, nil
		}
	}
	return sessionReservation{}, &orchestrator.Error{Code: "overloaded", Message: "per-user pod limit reached"}
}

func (k *KubernetesCLI) reserveSlot(ctx context.Context, s orchestrator.Subject, skill Skill, argv []string, name, owner string) (sessionReservation, bool, error) {
	reservation, created, e := k.createSessionPod(ctx, s, skill, argv, name)
	if e != nil || created {
		return reservation, created, e
	}
	var reclaimed bool
	if k.Config.ExecutionBackend == "job" {
		reclaimed, e = k.reclaimJobSlot(ctx, name, owner)
		// Deleting a stale Job leaves its Pod to asynchronous garbage collection.
		// Remove that UID-fenced stale Pod too, or the retry collides with it.
		if e == nil && reclaimed {
			reclaimed, e = k.reclaimSlot(ctx, name, owner)
		}
	} else {
		reclaimed, e = k.reclaimSlot(ctx, name, owner)
	}
	if e != nil || !reclaimed {
		return sessionReservation{}, false, e
	}
	// One bounded retry; another replica can legitimately win this slot.
	return k.createSessionPod(ctx, s, skill, argv, name)
}

func (k *KubernetesCLI) createSessionPod(ctx context.Context, s orchestrator.Subject, skill Skill, argv []string, name string) (sessionReservation, bool, error) {
	if k.Config.ExecutionBackend == "job" {
		return k.createJobSession(ctx, s, skill, argv, name)
	}
	return k.postSessionPod(ctx, k.pod(ctx, s, skill, argv, name), name)
}

func (k *KubernetesCLI) postSessionPod(ctx context.Context, podObject map[string]any, name string) (sessionReservation, bool, error) {
	status, body, e := k.api(ctx, "POST", "", podObject)
	if e != nil {
		return sessionReservation{}, false, e
	}
	if status == 409 {
		return sessionReservation{}, false, nil
	}
	if status == 403 && bytes.Contains(body, []byte("exceeded quota")) {
		return sessionReservation{}, false, &orchestrator.Error{Code: "overloaded", Message: "session namespace quota reached"}
	}
	if status != 201 {
		return sessionReservation{}, false, fmt.Errorf("session pod creation denied")
	}
	var pod struct {
		Metadata sessionMetadata `json:"metadata"`
	}
	if json.Unmarshal(body, &pod) != nil || !orchestrator.ValidText(pod.Metadata.UID, 128) {
		return sessionReservation{}, false, fmt.Errorf("created session identity unavailable")
	}
	return sessionReservation{Name: name, UID: pod.Metadata.UID}, true, nil
}

func (k *KubernetesCLI) deleteReservation(ctx context.Context, reservation sessionReservation) (int, error) {
	status, _, e := k.api(ctx, "DELETE", "/"+reservation.Name, map[string]any{
		"gracePeriodSeconds": 0, "propagationPolicy": "Foreground", "preconditions": map[string]string{"uid": reservation.UID}})
	if reservation.JobUID != "" {
		jobStatus, jobError := k.deleteJob(ctx, reservation.Name, reservation.JobUID)
		if jobError != nil || (jobStatus != 200 && jobStatus != 202 && jobStatus != 404) {
			return 0, fmt.Errorf("session Job cleanup failed")
		}
	}
	if reservation.LeaseName != "" {
		// Release the per-user slot only after the pod deletion was requested.
		if leaseError := k.releaseLease(ctx, leaseReservation{Name: reservation.LeaseName, UID: reservation.LeaseUID}); leaseError != nil {
			return 0, leaseError
		}
	}
	return status, e
}

func (k *KubernetesCLI) reclaimSlot(ctx context.Context, name, owner string) (bool, error) {
	status, body, e := k.api(ctx, "GET", "/"+name, nil)
	if e != nil {
		return false, e
	}
	if status == 404 {
		if k.Config.ExecutionBackend == "job" {
			return k.reclaimJobSlot(ctx, name, owner)
		}
		return true, nil
	}
	if status != 200 {
		return false, fmt.Errorf("reserved session unavailable")
	}
	var pod struct {
		Metadata sessionMetadata `json:"metadata"`
	}
	if json.Unmarshal(body, &pod) != nil {
		return false, fmt.Errorf("reserved session ownership unavailable")
	}
	// reclaimMetadata verifies the UID and owner label before any deletion.
	return k.reclaimMetadata(ctx, name, owner, pod.Metadata)
}

func (k *KubernetesCLI) reclaimMetadata(ctx context.Context, name, owner string, metadata sessionMetadata) (bool, error) {
	if !orchestrator.ValidText(metadata.UID, 128) || metadata.Labels[sessionOwnerLabel] != owner {
		return false, fmt.Errorf("reserved session ownership unavailable")
	}
	created, e := time.Parse(time.RFC3339, metadata.Created)
	if e != nil {
		return false, fmt.Errorf("reserved session age unavailable")
	}
	if time.Since(created) <= maximumReservationAge {
		return false, nil
	}
	status, e := k.deleteReservation(ctx, sessionReservation{Name: name, UID: metadata.UID})
	if e != nil {
		return false, e
	}
	if status == 409 {
		return false, nil
	}
	if status != 200 && status != 202 && status != 404 {
		return false, fmt.Errorf("stale session cleanup denied")
	}
	return true, nil
}
