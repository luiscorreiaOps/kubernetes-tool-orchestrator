package adapters

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/sandbox"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
)

type Skill struct {
	Image          string   `json:"image"`
	Commands       []string `json:"commands"`
	TimeoutSeconds int      `json:"timeout_seconds"`
	MemoryMi       int      `json:"memory_mi"`
	CPUMilli       int      `json:"cpu_milli"`
	DiskMi         int      `json:"disk_mi"`
	// Arbitrary/generated code is blocked without an operator-supplied sandbox runtime.
	UserCode bool `json:"user_code"`
	// Warm optionally keeps idle single-use session pods ready for this skill.
	Warm *WarmPool `json:"warm,omitempty"`
	// BackgroundSeconds lets the workspace backend start commands that run
	// up to this long in the background (operation start, then status).
	// Zero disables it; it never raises the synchronous timeout_seconds.
	BackgroundSeconds int `json:"background_seconds,omitempty"`
}
type CLIConfig struct {
	Workspace        *WorkspaceConfig `json:"workspace,omitempty"`
	Namespace        string           `json:"namespace"`
	ServiceAccount   string           `json:"service_account"`
	RuntimeClass     string           `json:"runtime_class,omitempty"`
	SeccompProfile   string           `json:"seccomp_profile"`
	ImagePullPolicy  string           `json:"image_pull_policy,omitempty"`
	ExecutionBackend string           `json:"execution_backend,omitempty"`
	MaxPodsPerUser   int              `json:"max_pods_per_user"`
	Skills           map[string]Skill `json:"skills"`
}
type CLIEvent struct {
	InvocationID string `json:"invocation_id"`
	ToolID       string `json:"tool_id"`
	Version      string `json:"version"`
	TenantID     string `json:"tenant_id"`
	UserID       string `json:"user_id"`
	AgentID      string `json:"agent_id"`
	ChatID       string `json:"chat_id"`
	ExitCode     int    `json:"exit_code"`
	DurationMS   int64  `json:"duration_ms"`
	// Target is the audited target alias. ErrorStage and ErrorReason are
	// controlled codes set only when the execution failed.
	Target      string `json:"target,omitempty"`
	ErrorStage  string `json:"error_stage,omitempty"`
	ErrorReason string `json:"error_reason,omitempty"`
}
type KubernetesCLI struct {
	WorkspaceCommand func(context.Context, string, []byte) ([]byte, error)
	Config           CLIConfig
	API              string
	Client           *http.Client
	Token            func() (string, error)
	Audit            func(CLIEvent)
	Maintenance      func(MaintenanceEvent)
	warmWake         chan struct{}
	metrics          workspaceMetrics
	durable          *durableWorkspaces
}

var readClusterFile = os.ReadFile

func NewKubernetesCLI(config CLIConfig) (*KubernetesCLI, error) {
	if e := normalizeCLIConfig(&config); e != nil {
		return nil, e
	}
	ca, e := readClusterFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
	if e != nil {
		return nil, e
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("invalid Kubernetes CA")
	}
	var durable *durableWorkspaces
	if config.Workspace != nil {
		if durable, e = newDurable(config.Workspace.Durable, readPrivateKey); e != nil {
			return nil, e
		}
	}
	transport := boundedTransport()
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	return &KubernetesCLI{durable: durable, Config: config, warmWake: make(chan struct{}, 1), API: "https://" + os.Getenv("KUBERNETES_SERVICE_HOST") + ":" + os.Getenv("KUBERNETES_SERVICE_PORT"), Client: &http.Client{Timeout: 3 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, Token: func() (string, error) {
		b, e := readClusterFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
		return string(b), e
	}}, nil
}

// normalizeCLIConfig validates the controller configuration and applies the
// default image pull policy.
// Ceilings on the skill catalog of one CLI controller.
const (
	MaxCLISkills        = 64
	MaxCommandsPerSkill = 64
)

func normalizeCLIConfig(config *CLIConfig) error {
	if len(config.Skills) > MaxCLISkills {
		return fmt.Errorf("CLI skill catalog exceeds envelope")
	}
	if config.Workspace != nil {
		if err := validateWorkspaceConfig(*config); err != nil {
			return err
		}
	}
	if config.ExecutionBackend != "" && config.ExecutionBackend != "pod" && config.ExecutionBackend != "job" && (config.ExecutionBackend != "workspace" || config.Workspace == nil) {
		return fmt.Errorf("invalid CLI execution backend")
	}
	if !regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`).MatchString(config.Namespace) || config.ServiceAccount == "" || config.MaxPodsPerUser < 1 || config.MaxPodsPerUser > 8 || (config.Workspace == nil && !regexp.MustCompile(`^[a-zA-Z0-9_-]+\.json$`).MatchString(config.SeccompProfile)) {
		return fmt.Errorf("invalid CLI namespace, session service account or user limit")
	}
	if config.ImagePullPolicy == "" {
		config.ImagePullPolicy = "IfNotPresent"
	}
	if config.ImagePullPolicy != "IfNotPresent" && config.ImagePullPolicy != "Never" {
		return fmt.Errorf("invalid image pull policy")
	}
	maxDisk := 64
	if config.Workspace != nil && config.Workspace.Storage == "disk" {
		maxDisk = MaxWorkspaceDiskMi
	}
	for _, s := range config.Skills {
		if e := validateSkill(s, config.RuntimeClass, maxDisk); e != nil {
			return e
		}
	}
	return validateWarmPools(*config)
}

func validateSkill(s Skill, runtimeClass string, maxDiskMi int) error {
	if !regexp.MustCompile(`^[^\s]+@sha256:[a-f0-9]{64}$`).MatchString(s.Image) || len(s.Commands) == 0 || len(s.Commands) > MaxCommandsPerSkill || s.TimeoutSeconds < 1 || s.TimeoutSeconds > 120 || s.MemoryMi < 32 || s.MemoryMi > 512 || s.CPUMilli < 10 || s.CPUMilli > 2000 || s.DiskMi < 1 || s.DiskMi > maxDiskMi {
		return fmt.Errorf("invalid or unpinned skill configuration")
	}
	if s.UserCode && runtimeClass == "" {
		return fmt.Errorf("untrusted code requires an isolated RuntimeClass")
	}
	return nil
}

func (k *KubernetesCLI) api(ctx context.Context, method, path string, payload any) (int, []byte, error) {
	return k.resourceAPI(ctx, method, "/api/v1/namespaces/"+k.Config.Namespace+"/pods"+path, payload)
}

func (k *KubernetesCLI) resourceAPI(ctx context.Context, method, path string, payload any) (int, []byte, error) {
	token, e := k.Token()
	if e != nil {
		return 0, nil, e
	}
	var reader io.Reader
	if payload != nil {
		b, e := json.Marshal(payload)
		if e != nil {
			return 0, nil, e
		}
		reader = bytes.NewReader(b)
	}
	req, e := http.NewRequestWithContext(ctx, method, k.API+path, reader)
	if e != nil {
		return 0, nil, e
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
	req.Header.Set(contentTypeHeader, "application/json")
	if method == "PATCH" {
		req.Header.Set(contentTypeHeader, "application/json-patch+json")
	}
	if method == "GET" && strings.Contains(path, "?") {
		req.Header.Set("Accept", "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1")
	}
	resp, e := k.Client.Do(req)
	if e != nil {
		return 0, nil, e
	}
	defer func() { _ = resp.Body.Close() }()
	b, e := io.ReadAll(io.LimitReader(resp.Body, (256<<10)+1))
	if len(b) > 256<<10 {
		return 0, nil, fmt.Errorf("Kubernetes response exceeds session envelope")
	}
	return resp.StatusCode, b, e
}
func (k *KubernetesCLI) pod(ctx context.Context, s orchestrator.Subject, skill Skill, argv []string, name string) map[string]any {
	expires := time.Now().Add(time.Duration(skill.TimeoutSeconds) * time.Second)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(expires) {
		expires = deadline
	}
	spec := map[string]any{
		"hostUsers":          false,
		"serviceAccountName": k.Config.ServiceAccount, "automountServiceAccountToken": false, "enableServiceLinks": false, "restartPolicy": "Never", "activeDeadlineSeconds": skill.TimeoutSeconds, "terminationGracePeriodSeconds": 0,
		"hostNetwork": false, "hostPID": false, "hostIPC": false, "dnsPolicy": "None", "dnsConfig": map[string]any{"nameservers": []string{"127.0.0.1"}},
		securityContextField: map[string]any{"runAsNonRoot": true, "runAsUser": 65532, "runAsGroup": 65532, "fsGroup": 65532, "seccompProfile": map[string]string{"type": "RuntimeDefault"}},
		"containers": []any{map[string]any{
			"name": "tool-orchestrator-session-runtime", "image": skill.Image, "imagePullPolicy": k.Config.ImagePullPolicy, "command": []string{"/tool-orchestrator-session-runtime"}, "args": append([]string{sandbox.DeadlineFlag, strconv.FormatInt(expires.UnixMilli(), 10), "--"}, argv...), "workingDir": "/work", "env": []any{},
			securityContextField:     map[string]any{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": map[string]any{"drop": []string{"ALL"}}},
			"resources":              map[string]any{"requests": map[string]string{"cpu": fmt.Sprintf("%dm", skill.CPUMilli), "memory": fmt.Sprintf("%dMi", skill.MemoryMi), "ephemeral-storage": "16Mi"}, "limits": map[string]string{"cpu": fmt.Sprintf("%dm", skill.CPUMilli), "memory": fmt.Sprintf("%dMi", skill.MemoryMi), "ephemeral-storage": "32Mi"}},
			"volumeMounts":           []any{map[string]any{"name": "work", "mountPath": "/work"}, map[string]any{"name": "result", "mountPath": "/result"}},
			"terminationMessagePath": "/result/termination.json", "terminationMessagePolicy": "File",
		}},
		"volumes": []any{map[string]any{"name": "work", "emptyDir": map[string]any{"medium": "Memory", "sizeLimit": fmt.Sprintf("%dMi", skill.DiskMi)}}, map[string]any{"name": "result", "emptyDir": map[string]any{"medium": "Memory", "sizeLimit": "1Mi"}}},
	}
	if k.Config.RuntimeClass != "" {
		spec["runtimeClassName"] = k.Config.RuntimeClass
	}
	spec["nodeSelector"] = map[string]string{"tool-orchestrator.dev/session-profile-ready": "true"}
	spec[securityContextField].(map[string]any)["seccompProfile"] = map[string]string{"type": "Localhost", "localhostProfile": k.Config.SeccompProfile}
	return map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": name, "labels": map[string]string{"app": "tool-orchestrator-session", "tool-orchestrator-owner": sessionOwner(s)}, "annotations": map[string]string{"ad.datadoghq.com/logs_exclude": "true", "ad.datadoghq.com/tool-orchestrator-session-runtime.logs": "[]"}}, "spec": spec}
}
func (k *KubernetesCLI) Execute(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, credential string) (output json.RawMessage, err error) {
	start := time.Now()
	exit, stage := -1, orchestrator.StageValidation
	defer func() { k.auditExecution(ctx, s, d, start, exit, stage, err) }()
	if k.Config.Workspace != nil {
		return k.executeWorkspace(ctx, s, d, args, credential, &exit, &stage)
	}
	skill, argv, e := k.prepareExecution(s, d, args, credential)
	if e != nil {
		return nil, e
	}
	stage = orchestrator.StageDispatch
	// Bound controller waiting as well as pod execution, including library callers
	// that do not supply a deadline. The same deadline reaches the runtime lease.
	ctx, cancel := context.WithTimeout(ctx, time.Duration(skill.TimeoutSeconds)*time.Second)
	defer cancel()
	if ctx.Err() != nil {
		return nil, sessionDeadlineError()
	}
	reservation, e := k.reserve(ctx, s, d.RemoteName, skill, argv)
	if e != nil {
		return nil, e
	}
	// A slot is the Kubernetes pod name itself: atomic across runner replicas.
	// Cleanup is independent of caller cancellation. activeDeadline is a second bound.
	defer func() {
		if e := k.releaseReservation(ctx, reservation); e != nil {
			err = e
			output = nil
			stage = orchestrator.StageDispatch
		}
	}()
	stage = orchestrator.StageDownstream
	return k.runReservation(ctx, reservation, &exit)
}

// TargetKind reports that every CLI skill runs as a cli target.
func (k *KubernetesCLI) TargetKind(string) string { return "cli" }

func (k *KubernetesCLI) auditExecution(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, start time.Time, exit int, stage string, err error) {
	if k.Audit == nil {
		return
	}
	event := CLIEvent{InvocationID: orchestrator.InvocationID(ctx), ToolID: orchestrator.AuditID(d.ID), Version: orchestrator.AuditID(d.Version), TenantID: orchestrator.AuditID(s.TenantID), UserID: orchestrator.AuditID(s.ActorID), AgentID: orchestrator.AuditID(s.AgentID), ChatID: orchestrator.AuditID(s.SessionID), ExitCode: exit, DurationMS: time.Since(start).Milliseconds(), Target: orchestrator.AuditID(d.Target)}
	if err != nil {
		event.ErrorStage, event.ErrorReason = stage, orchestrator.AuditReason(err)
	}
	k.Audit(event)
}

// prepareExecution verifies the caller and resolves the configured skill and
// its bounded argv before any Kubernetes object is created.
func (k *KubernetesCLI) prepareExecution(s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage, credential string) (Skill, []string, error) {
	if !s.Valid() || credential != "" {
		return Skill{}, nil, fmt.Errorf("CLI requires verified identity and forbids credential injection")
	}
	if d.Target != "cli" {
		return Skill{}, nil, fmt.Errorf("tool is not registered as a CLI skill")
	}
	skill, ok := k.Config.Skills[d.RemoteName]
	if !ok {
		return Skill{}, nil, fmt.Errorf("skill not configured")
	}
	argv, e := parseCLIArguments(args, skill)
	if e != nil {
		return Skill{}, nil, e
	}
	return skill, argv, nil
}

func (k *KubernetesCLI) reserve(ctx context.Context, s orchestrator.Subject, skillName string, skill Skill, argv []string) (sessionReservation, error) {
	if k.leaseMode() {
		return k.reserveLeased(ctx, s, skillName, skill, argv)
	}
	return k.reservePod(ctx, s, skill, argv)
}

func (k *KubernetesCLI) releaseReservation(ctx context.Context, reservation sessionReservation) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	status, e := k.deleteReservation(cleanup, reservation)
	if e != nil || (status != 200 && status != 202 && status != 404) {
		return fmt.Errorf("session cleanup failed")
	}
	return nil
}

func (k *KubernetesCLI) runReservation(ctx context.Context, reservation sessionReservation, exit *int) (json.RawMessage, error) {
	if reservation.JobUID != "" {
		if e := k.startJob(ctx, reservation); e != nil {
			return nil, e
		}
	}
	output, err := k.waitForPod(ctx, reservation, exit)
	if reservation.JobUID != "" && *exit >= 0 {
		statusContext, cancelStatus := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancelStatus()
		if e := k.finishJob(statusContext, reservation, err == nil && *exit == 0); e != nil {
			return nil, e
		}
	}
	return output, err
}

func parseCLIArguments(args json.RawMessage, skill Skill) ([]string, error) {
	if _, e := jsonlimit.Decode(args, jsonlimit.Limits{Bytes: orchestrator.MaxArgumentBytes, Depth: 2, Nodes: 35, Collection: 32, NumberBytes: 16, Exponent: 0}); e != nil {
		return nil, fmt.Errorf("invalid bounded argv document")
	}
	var in struct {
		Argv []string `json:"argv"`
	}
	decoder := json.NewDecoder(bytes.NewReader(args))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&in) != nil || len(in.Argv) == 0 || len(in.Argv) > 32 {
		return nil, fmt.Errorf("argv array required")
	}
	size := 0
	for _, arg := range in.Argv {
		size += len(arg)
		if strings.ContainsRune(arg, 0) {
			return nil, fmt.Errorf("invalid argument")
		}
	}
	if size > 16384 {
		return nil, fmt.Errorf("arguments too large")
	}
	allowed := false
	for _, command := range skill.Commands {
		if in.Argv[0] == command {
			allowed = true
		}
	}
	if !allowed {
		return nil, fmt.Errorf("executable outside skill allowlist")
	}

	return in.Argv, nil
}

func (k *KubernetesCLI) waitForPod(ctx context.Context, reservation sessionReservation, exit *int) (json.RawMessage, error) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	transient := 0
	for {
		if ctx.Err() != nil {
			return nil, sessionDeadlineError()
		}
		status, b, e := k.api(ctx, "GET", "/"+reservation.Name, nil)
		if ctx.Err() != nil {
			return nil, sessionDeadlineError()
		}
		if transientAPIFailure(status, e) && transient < maximumTransientPolls {
			// A short API-server throttle or restart must not abort a running
			// execution; the deadline above still bounds the total wait.
			transient++
			waitTick(ctx, ticker.C)
			continue
		}
		transient = 0
		result, done, e := inspectSessionPod(status, b, e, reservation, exit)
		if e != nil || done {
			return result, e
		}
		waitTick(ctx, ticker.C)
	}
}

// inspectSessionPod checks one pod read and reports whether the execution ended.
func inspectSessionPod(status int, b []byte, e error, reservation sessionReservation, exit *int) (json.RawMessage, bool, error) {
	if e != nil {
		return nil, true, e
	}
	if status != 200 {
		return nil, true, fmt.Errorf("session pod unavailable")
	}
	if reservation.JobUID != "" {
		if e = verifySessionJobOwner(b, reservation); e != nil {
			return nil, true, e
		}
	}
	return decodePodResult(b, reservation.UID, exit)
}

func sessionDeadlineError() error {
	return &orchestrator.Error{Code: errorCodeTimeout, Message: "session execution deadline reached"}
}

const (
	maximumTransientPolls = 5
	errorCodeTimeout      = "timeout"
	securityContextField  = "securityContext"
)

func transientAPIFailure(status int, e error) bool {
	return e != nil || status == 429 || status == 500 || status == 502 || status == 503 || status == 504
}

func waitTick(ctx context.Context, tick <-chan time.Time) {
	select {
	case <-ctx.Done():
	case <-tick:
	}
}

func decodePodResult(b []byte, expectedUID string, exit *int) (json.RawMessage, bool, error) {
	var pod struct {
		Metadata sessionMetadata `json:"metadata"`
		Status   struct {
			Phase      string `json:"phase"`
			Containers []struct {
				State struct {
					Terminated *struct {
						ExitCode int    `json:"exitCode"`
						Message  string `json:"message"`
					} `json:"terminated"`
				} `json:"state"`
			} `json:"containerStatuses"`
		} `json:"status"`
	}
	if json.Unmarshal(b, &pod) != nil {
		return nil, true, fmt.Errorf("invalid session status")
	}
	if pod.Metadata.UID != expectedUID {
		return nil, true, fmt.Errorf("session reservation was replaced")
	}
	for _, container := range pod.Status.Containers {
		if t := container.State.Terminated; t != nil {
			*exit = t.ExitCode
			var result sandbox.Result
			if json.Unmarshal([]byte(t.Message), &result) != nil {
				return nil, true, fmt.Errorf("session ended without bounded result")
			}
			result.ExitCode = *exit
			if *exit == 124 {
				return nil, true, &orchestrator.Error{Code: errorCodeTimeout, Message: "session command deadline reached"}
			}
			return sandbox.Bound(result, 1024, nil), true, nil
		}
	}
	if pod.Status.Phase == "Failed" {
		return nil, true, fmt.Errorf("session exceeded deadline or resource limits")
	}

	return nil, false, nil
}
