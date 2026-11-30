package adapters

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/workspace"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

type WorkspaceConfig struct {
	IdleSeconds     int    `json:"idle_seconds"`
	LifetimeSeconds int    `json:"lifetime_seconds"`
	AllowFiles      bool   `json:"allow_files,omitempty"`
	ProxyURL        string `json:"proxy_url,omitempty"`
	CAFile          string `json:"ca_file,omitempty"`
	UserNamespaces  bool   `json:"user_namespaces,omitempty"`
	// MaxFileBytes bounds one transferred file (allow_files); default 16 MiB.
	MaxFileBytes int64 `json:"max_file_bytes,omitempty"`
	// Durable keeps workspaces across idle eviction in encrypted storage.
	Durable *DurableConfig `json:"durable,omitempty"`
	// Storage places /workspace in node memory ("memory", the default) or on
	// node disk ("disk"). On disk, files do not count against the pod memory
	// limit and a skill may declare up to MaxWorkspaceDiskMi.
	Storage string `json:"storage,omitempty"`
}

// MaxWorkspaceDiskMi bounds disk_mi of a skill on a disk-backed workspace.
const MaxWorkspaceDiskMi = 2048

func validateWorkspaceConfig(c CLIConfig) error {
	w := c.Workspace
	if c.ExecutionBackend != "workspace" || c.RuntimeClass == "" || c.Namespace == "tool-orchestrator-sessions" || w.IdleSeconds < 60 || w.LifetimeSeconds < w.IdleSeconds || w.LifetimeSeconds > 3600 {
		return fmt.Errorf("workspace requires a separate namespace, sandbox RuntimeClass and bounded lease")
	}
	if w.Storage != "" && w.Storage != "memory" && w.Storage != "disk" {
		return fmt.Errorf("workspace storage must be memory or disk")
	}
	if err := validateDurable(w.Durable); err != nil {
		return err
	}
	if w.MaxFileBytes < 0 || w.MaxFileBytes > workspace.MaxTransferBytes {
		return fmt.Errorf("workspace max_file_bytes must be 0 (default) to 64 MiB")
	}
	if w.ProxyURL != "" {
		u, err := url.Parse(w.ProxyURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" || len(w.ProxyURL) > 2048 {
			return fmt.Errorf("invalid workspace proxy")
		}
	}
	for _, skill := range c.Skills {
		if skill.Warm != nil {
			return fmt.Errorf("workspace cannot use single-use warm pools")
		}
		if skill.BackgroundSeconds < 0 || skill.BackgroundSeconds > min(workspace.MaxBackgroundSeconds, w.LifetimeSeconds) {
			return fmt.Errorf("skill background_seconds must be 0..900 and within the workspace lifetime")
		}
	}
	return nil
}

const workspaceApp = "tool-orchestrator-workspace"
const workspaceKey = "tool-orchestrator.dev/workspace"
const workspaceExpires = "tool-orchestrator.dev/expires"
const workspaceIdle = "tool-orchestrator.dev/idle-until"
const workspaceSlot = "tool-orchestrator.dev/slot"
const workspaceSlotUID = "tool-orchestrator.dev/slot-uid"

type workspaceObject struct {
	Metadata struct {
		Name            string            `json:"name"`
		ResourceVersion string            `json:"resourceVersion"`
		UID             string            `json:"uid"`
		Labels          map[string]string `json:"labels"`
		Annotations     map[string]string `json:"annotations"`
	} `json:"metadata"`
	Spec struct {
		Holder string `json:"holderIdentity"`
	} `json:"spec"`
	Status struct {
		Phase      string `json:"phase"`
		Containers []struct {
			Ready bool `json:"ready"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func workspaceID(s orchestrator.Subject, definition orchestrator.Definition, image string) string {
	raw, _ := json.Marshal([]string{s.TenantID, s.ActorID, s.AgentID, s.SessionID, definition.RemoteName, definition.Version, image})
	return fmt.Sprintf("%x", sha256.Sum256(raw))[:40]
}

func (k *KubernetesCLI) workspaceLease(ctx context.Context, name, holder, pod string, seconds int) (sessionReservation, error) {
	expires := time.Now().Add(time.Duration(seconds) * time.Second)
	body := map[string]any{"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": map[string]any{"name": name, "labels": map[string]string{"app": workspaceApp}, "annotations": map[string]string{workspaceExpires: strconv.FormatInt(expires.UnixMilli(), 10), workspaceKey: pod}}, "spec": map[string]any{"holderIdentity": holder, "leaseDurationSeconds": seconds, "acquireTime": time.Now().UTC().Format("2006-01-02T15:04:05.000000Z07:00")}}
	path := "/apis/coordination.k8s.io/v1/namespaces/" + k.Config.Namespace + "/leases"
	status, raw, err := k.resourceAPI(ctx, "POST", path, body)
	if err != nil {
		return sessionReservation{}, &orchestrator.Error{Code: "unavailable", Message: "workspace lease service unavailable"}
	}
	if status == 409 {
		status, raw, err = k.resourceAPI(ctx, "GET", path+"/"+name, nil)
		var existing workspaceObject
		if err != nil || status != 200 || json.Unmarshal(raw, &existing) != nil {
			return sessionReservation{}, &orchestrator.Error{Code: "unavailable", Message: "workspace lease unavailable"}
		}
		if existing.Spec.Holder != holder {
			return sessionReservation{}, &orchestrator.Error{Code: "overloaded", Message: "workspace slot unavailable"}
		}
		// The holder's earlier lease outlived its pod (a discarded session, or
		// a reclaim whose lease cleanup failed). Its expiry belongs to that pod,
		// so reusing it would let the reconciler free the slot while the new
		// pod runs. Replace it: a fresh expiry and a new UID, so a pending
		// cleanup of the old lease (UID precondition) cannot remove the new one.
		status, _, err = k.resourceAPI(ctx, "DELETE", path+"/"+name, map[string]any{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": map[string]string{"uid": existing.Metadata.UID, "resourceVersion": existing.Metadata.ResourceVersion}})
		if err != nil || (status != 200 && status != 202 && status != 404) {
			return sessionReservation{}, &orchestrator.Error{Code: "unavailable", Message: "workspace lease unavailable"}
		}
		status, raw, err = k.resourceAPI(ctx, "POST", path, body)
		if err == nil && status == 409 {
			// Another holder took the slot between the delete and the create.
			return sessionReservation{}, &orchestrator.Error{Code: "overloaded", Message: "workspace slot unavailable"}
		}
		if err != nil {
			return sessionReservation{}, &orchestrator.Error{Code: "unavailable", Message: "workspace lease service unavailable"}
		}
	}
	var object workspaceObject
	if (status != 201 && status != 200) || json.Unmarshal(raw, &object) != nil || object.Metadata.UID == "" {
		return sessionReservation{}, &orchestrator.Error{Code: "unavailable", Message: "workspace lease unavailable"}
	}
	return sessionReservation{Name: name, UID: object.Metadata.UID}, nil
}

func (k *KubernetesCLI) deleteWorkspaceLease(ctx context.Context, reservation sessionReservation) error {
	path := "/apis/coordination.k8s.io/v1/namespaces/" + k.Config.Namespace + "/leases/" + reservation.Name
	status, _, err := k.resourceAPI(ctx, "DELETE", path, map[string]any{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": map[string]string{"uid": reservation.UID}})
	if err != nil || (status != 200 && status != 202 && status != 404) {
		return fmt.Errorf("workspace lease cleanup failed")
	}
	return nil
}

// deleteWorkspaceSlot frees the slot of a deleted pod. A conflict means the
// lease was already replaced for a newer pod of the same chat, which keeps it.
func (k *KubernetesCLI) deleteWorkspaceSlot(ctx context.Context, slot sessionReservation) error {
	path := "/apis/coordination.k8s.io/v1/namespaces/" + k.Config.Namespace + "/leases/" + slot.Name
	status, _, err := k.resourceAPI(ctx, "DELETE", path, map[string]any{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": map[string]string{"uid": slot.UID}})
	if err != nil || (status != 200 && status != 202 && status != 404 && status != 409) {
		return fmt.Errorf("workspace lease cleanup failed")
	}
	return nil
}

func (k *KubernetesCLI) workspacePod(s orchestrator.Subject, skillName string, skill Skill, key string, slot sessionReservation) map[string]any {
	pod := k.workspacePodSpec(s, skill, key, slot)
	if k.durable != nil {
		base, index, agent := workspaceDurableNames(s, skillName)
		annotations := pod["metadata"].(map[string]any)["annotations"].(map[string]string)
		annotations[workspaceSnapshotKey], annotations[workspaceIndexKey], annotations[workspaceAgentKey] = base, index, agent
		annotations[workspaceRestoreState] = "pending"
	}
	return pod
}

func (k *KubernetesCLI) workspacePodSpec(s orchestrator.Subject, skill Skill, key string, slot sessionReservation) map[string]any {
	w := k.Config.Workspace
	now := time.Now()
	env := []map[string]string{{"name": "HOME", "value": "/workspace"}, {"name": "TMPDIR", "value": "/tmp"}}
	if w.ProxyURL != "" {
		env = append(env, map[string]string{"name": "HTTP_PROXY", "value": w.ProxyURL}, map[string]string{"name": "HTTPS_PROXY", "value": w.ProxyURL}, map[string]string{"name": "NO_PROXY", "value": ""})
	}
	if w.CAFile != "" {
		for _, name := range []string{"SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "GIT_SSL_CAINFO"} {
			env = append(env, map[string]string{"name": name, "value": w.CAFile})
		}
	}
	// In memory, workspace files count against the memory limit; on disk,
	// against an ephemeral-storage request and limit sized for them.
	files := map[string]any{"medium": "Memory", "sizeLimit": fmt.Sprintf("%dMi", skill.DiskMi)}
	requests := map[string]string{"cpu": fmt.Sprintf("%dm", skill.CPUMilli), "memory": fmt.Sprintf("%dMi", skill.MemoryMi)}
	limits := map[string]string{"cpu": fmt.Sprintf("%dm", skill.CPUMilli), "memory": fmt.Sprintf("%dMi", skill.MemoryMi), "ephemeral-storage": "32Mi"}
	if w.Storage == "disk" {
		files = map[string]any{"sizeLimit": fmt.Sprintf("%dMi", skill.DiskMi)}
		requests["ephemeral-storage"] = fmt.Sprintf("%dMi", skill.DiskMi)
		limits["ephemeral-storage"] = fmt.Sprintf("%dMi", skill.DiskMi+32)
	}
	resources := map[string]any{"requests": requests, "limits": limits}
	return map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": "workspace-" + key, "labels": map[string]string{"app": workspaceApp, "tool-orchestrator-owner": sessionOwner(s), workspaceKey: key}, "annotations": map[string]string{workspaceExpires: strconv.FormatInt(now.Add(time.Duration(w.LifetimeSeconds)*time.Second).UnixMilli(), 10), workspaceIdle: strconv.FormatInt(now.Add(time.Duration(w.IdleSeconds+skill.TimeoutSeconds)*time.Second).UnixMilli(), 10), workspaceSlot: slot.Name, workspaceSlotUID: slot.UID, "ad.datadoghq.com/logs_exclude": "true"}}, "spec": map[string]any{
		"serviceAccountName": k.Config.ServiceAccount, "automountServiceAccountToken": false, "enableServiceLinks": false, "restartPolicy": "Never", "hostUsers": !w.UserNamespaces, "hostNetwork": false, "hostPID": false, "hostIPC": false, "runtimeClassName": k.Config.RuntimeClass, "activeDeadlineSeconds": w.LifetimeSeconds, "terminationGracePeriodSeconds": 1,
		"securityContext": map[string]any{"runAsNonRoot": true, "runAsUser": 65532, "runAsGroup": 65532, "fsGroup": 65532, "seccompProfile": map[string]string{"type": "RuntimeDefault"}},
		"containers":      []any{map[string]any{"name": "workspace", "image": skill.Image, "imagePullPolicy": k.Config.ImagePullPolicy, "command": []string{"/workspace-runtime"}, "args": []string{"--serve", strconv.Itoa(w.LifetimeSeconds)}, "workingDir": "/workspace", "env": env, "securityContext": map[string]any{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": map[string]any{"drop": []string{"ALL"}}}, "resources": resources, "volumeMounts": []any{map[string]string{"name": "workspace", "mountPath": "/workspace"}, map[string]string{"name": "tmp", "mountPath": "/tmp"}}}},
		"volumes":         []any{map[string]any{"name": "workspace", "emptyDir": files}, map[string]any{"name": "tmp", "emptyDir": map[string]any{"medium": "Memory", "sizeLimit": "16Mi"}}},
	}}
}

// workspaceKey names the chat's workspace: tenant, actor, agent, chat, tool,
// version and the whole execution profile.
func (k *KubernetesCLI) workspaceKey(s orchestrator.Subject, d orchestrator.Definition, skill Skill) string {
	profile, _ := json.Marshal(struct {
		Skill        Skill
		Workspace    *WorkspaceConfig
		RuntimeClass string
	}{skill, k.Config.Workspace, k.Config.RuntimeClass})
	return workspaceID(s, d, string(profile))
}

// workspaceLock serializes commands and transfers of one workspace across
// replicas. A lock is never reused on conflict, even for the same owner.
func (k *KubernetesCLI) workspaceLock(ctx context.Context, key string, skill Skill) (sessionReservation, error) {
	return k.workspaceLease(ctx, "workspace-command-"+key, orchestrator.InvocationID(ctx)+"-"+strconv.FormatInt(time.Now().UnixNano(), 10), "", skill.TimeoutSeconds+5)
}

func (k *KubernetesCLI) releaseWorkspaceLock(ctx context.Context, lock sessionReservation) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	err := k.deleteWorkspaceLease(cleanup, lock)
	if err != nil {
		k.metrics.cleanupFailures.Add(1)
	}
	return err
}

func (k *KubernetesCLI) executeWorkspace(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, credential string, exit *int, stage *string) (output json.RawMessage, err error) {
	skill, ok := k.Config.Skills[d.RemoteName]
	if !s.Valid() || credential != "" || d.Target != "cli" || !ok {
		return nil, fmt.Errorf("workspace requires verified tool context without credential injection")
	}
	request, err := workspace.Decode(args)
	if err != nil {
		return nil, orchestrator.WithDownstreamStatus(http.StatusBadRequest, err)
	}
	if (request.Operation == "" || request.Operation == "run" || request.Operation == "start") && !slices.Contains(skill.Commands, request.Argv[0]) {
		return nil, &orchestrator.Error{Code: "forbidden", Message: "workspace command outside skill allowlist"}
	}
	hold := time.Duration(skill.TimeoutSeconds) * time.Second
	if request.Operation == "start" {
		if skill.BackgroundSeconds == 0 {
			return nil, &orchestrator.Error{Code: "forbidden", Message: "background commands disabled for this skill"}
		}
		hold = time.Duration(skill.BackgroundSeconds) * time.Second
	}
	if (request.Operation == "import" || request.Operation == "export") && !k.Config.Workspace.AllowFiles {
		return nil, &orchestrator.Error{Code: "forbidden", Message: "workspace files disabled"}
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(skill.TimeoutSeconds)*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	key := k.workspaceKey(s, d, skill)
	*stage = orchestrator.StageAdmission
	lock, err := k.workspaceLock(ctx, key, skill)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cleanupError := k.releaseWorkspaceLock(ctx, lock); cleanupError != nil {
			output, err = nil, cleanupError
			*stage = orchestrator.StageDispatch
		}
	}()
	*stage = orchestrator.StageDispatch
	pod, err := k.ensureWorkspaceFor(ctx, s, d, skill, key, hold)
	if err != nil {
		return nil, err
	}
	remaining := time.Until(deadline)
	if remaining <= 10*time.Millisecond {
		return nil, &orchestrator.Error{Code: "timeout", Message: "workspace command deadline reached"}
	}
	// Reserve time for the runner to kill the command and acknowledge completion
	// before the control stream expires. Confirmed timeouts preserve the pod.
	request.Deadline = deadline.Add(-min(2*time.Second, remaining/4)).UnixMilli()
	if request.Operation == "start" {
		// A background command ends before the pod lease does; the idle
		// deadline already covers it, so reclaim never cuts it short.
		expires, _ := strconv.ParseInt(pod.Metadata.Annotations[workspaceExpires], 10, 64)
		request.Deadline = min(time.Now().Add(hold).UnixMilli(), expires-1000)
	}
	payload, _ := json.Marshal(request)
	*stage = orchestrator.StageDownstream
	invoke := k.WorkspaceCommand
	if invoke == nil {
		invoke = k.execWorkspace
	}
	raw, err := invoke(ctx, pod.Metadata.Name, payload)
	var result workspace.Result
	if err != nil || len(raw) > orchestrator.MaxResultBytes || json.Unmarshal(raw, &result) != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_, _, _ = k.api(cleanup, "DELETE", "/"+pod.Metadata.Name, map[string]any{"preconditions": map[string]string{"uid": pod.Metadata.UID}})
		k.metrics.discarded.Add(1)
		if deadlinePassed(ctx) {
			return nil, &orchestrator.Error{Code: "timeout", Message: "workspace execution deadline reached"}
		}
		return nil, orchestrator.DownstreamError(orchestrator.ReasonInvalidResult, "workspace execution indeterminate")
	}
	*exit = result.ExitCode
	return raw, nil
}

func (k *KubernetesCLI) createWorkspace(ctx context.Context, s orchestrator.Subject, skillName string, skill Skill, key string) (bool, error) {
	var slot sessionReservation
	var err error
	for i := range k.Config.MaxPodsPerUser {
		slot, err = k.workspaceLease(ctx, "workspace-slot-"+sessionOwner(s)+"-"+strconv.Itoa(i), key, "workspace-"+key, k.Config.Workspace.LifetimeSeconds+5)
		if err == nil {
			break
		}
		if orchestrator.Code(err) != "overloaded" {
			return false, err
		}
	}
	if err != nil {
		return false, &orchestrator.Error{Code: "overloaded", Message: "workspace user capacity reached"}
	}
	status, _, err := k.api(ctx, "POST", "", k.workspacePod(s, skillName, skill, key, slot))
	if err != nil || (status != 201 && status != 409) {
		// An explicit API rejection did not create a pod. An interrupted or
		// 5xx response is uncertain and must retain the reservation.
		if err == nil && status >= 400 && status < 500 {
			_ = k.releaseWorkspaceLock(ctx, slot)
		}
		return false, fmt.Errorf("workspace pod unavailable")
	}
	if status == 201 {
		k.metrics.created.Add(1)
	}
	return status == 201, nil
}

// discardEndedWorkspace deletes a pod that is no longer running (evicted,
// OOM-killed or past its deadline), as a stream failure does, so the chat's
// next call starts a fresh pod instead of failing until the idle deadline.
// Its files cannot be archived any more: the durable snapshot is left as it
// was. The slot is freed only after the delete is confirmed; otherwise the
// next creation replaces it (workspaceLease).
func (k *KubernetesCLI) discardEndedWorkspace(ctx context.Context, pod workspaceObject) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	status, _, err := k.api(cleanup, "DELETE", "/"+pod.Metadata.Name, map[string]any{"preconditions": map[string]string{"uid": pod.Metadata.UID}})
	if err != nil || (status != 200 && status != 202 && status != 404) {
		k.metrics.cleanupFailures.Add(1)
		return
	}
	k.metrics.discarded.Add(1)
	slot := sessionReservation{Name: pod.Metadata.Annotations[workspaceSlot], UID: pod.Metadata.Annotations[workspaceSlotUID]}
	if !workspaceLeaseName.MatchString(slot.Name) || slot.UID == "" || k.deleteWorkspaceSlot(cleanup, slot) != nil {
		k.metrics.cleanupFailures.Add(1)
	}
}

func (k *KubernetesCLI) ensureWorkspace(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, skill Skill, key string) (workspaceObject, error) {
	return k.ensureWorkspaceFor(ctx, s, d, skill, key, time.Duration(skill.TimeoutSeconds)*time.Second)
}

// ensureWorkspaceFor returns the chat's ready pod, creating it when missing,
// and keeps it from idle reclaim for at least hold plus the idle period. The
// idle deadline never moves earlier, so a short command does not shorten the
// time a running background command was given.
func (k *KubernetesCLI) ensureWorkspaceFor(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, skill Skill, key string, hold time.Duration) (workspaceObject, error) {
	name := "workspace-" + key
	// A live session pod already holds its user slot: reusing it must not take
	// a second slot that would stay leased until the first one expires.
	status, _, err := k.api(ctx, "GET", "/"+name, nil)
	if err != nil || (status != 200 && status != 404) {
		return workspaceObject{}, &orchestrator.Error{Code: "unavailable", Message: "workspace pod identity unavailable"}
	}
	created := false
	if status == 404 {
		if created, err = k.createWorkspace(ctx, s, d.RemoteName, skill, key); err != nil {
			return workspaceObject{}, err
		}
	} else {
		k.metrics.reused.Add(1)
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		status, raw, err := k.api(ctx, "GET", "/"+name, nil)
		var pod workspaceObject
		if err != nil || status != 200 || json.Unmarshal(raw, &pod) != nil || pod.Metadata.UID == "" || pod.Metadata.Labels[workspaceKey] != key {
			return pod, fmt.Errorf("workspace pod identity unavailable")
		}
		if pod.Status.Phase == "Failed" || pod.Status.Phase == "Succeeded" {
			k.discardEndedWorkspace(ctx, pod)
			return pod, fmt.Errorf("workspace session expired")
		}
		if pod.Status.Phase == "Running" && len(pod.Status.Containers) == 1 && pod.Status.Containers[0].Ready {
			expires, e := strconv.ParseInt(pod.Metadata.Annotations[workspaceExpires], 10, 64)
			if e != nil || expires <= time.Now().UnixMilli() {
				return pod, fmt.Errorf("workspace lease expired")
			}
			idle := min(expires, time.Now().Add(hold+time.Duration(k.Config.Workspace.IdleSeconds)*time.Second).UnixMilli())
			if current, e := strconv.ParseInt(pod.Metadata.Annotations[workspaceIdle], 10, 64); e == nil {
				idle = max(idle, min(current, expires))
			}
			patch := []any{map[string]any{"op": "test", "path": "/metadata/uid", "value": pod.Metadata.UID}, map[string]any{"op": "replace", "path": "/metadata/annotations/tool-orchestrator.dev~1idle-until", "value": strconv.FormatInt(idle, 10)}}
			status, _, err = k.api(ctx, "PATCH", "/"+name, patch)
			if err != nil || status != 200 {
				return pod, fmt.Errorf("workspace lease renewal failed")
			}
			if k.durable != nil && (created || pod.Metadata.Annotations[workspaceRestoreState] == "pending") {
				if err := k.restoreWorkspace(ctx, s, d, pod); err != nil {
					return pod, err
				}
			}
			return pod, nil
		}
		select {
		case <-ctx.Done():
			return pod, fmt.Errorf("workspace readiness deadline")
		case <-ticker.C:
		}
	}
}
