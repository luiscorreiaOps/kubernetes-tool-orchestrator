package adapters

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func cliConfig() CLIConfig {
	return CLIConfig{Namespace: "sessions", ServiceAccount: "session", ImagePullPolicy: "Never", SeccompProfile: "tool-orchestrator-session.json", MaxPodsPerUser: 2, Skills: map[string]Skill{"approved": {Image: "example.test/skill@sha256:" + strings.Repeat("a", 64), Commands: []string{"echo", "sleep"}, TimeoutSeconds: 3, MemoryMi: 64, CPUMilli: 100, DiskMi: 8}}}
}
func fakeCLI(fn func(*http.Request) (int, string, error)) *KubernetesCLI {
	return &KubernetesCLI{Config: cliConfig(), API: "http://kubernetes.test", Token: func() (string, error) { return "control-plane-token", nil }, Client: &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		status, body, e := fn(r)
		if e != nil {
			return nil, e
		}
		if (r.Method == "POST" && status == 201) || (r.Method == "GET" && status == 200) {
			body = withSessionMetadata(body)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}}
}
func TestCLIConstructor(t *testing.T) {
	assertUnsafeCLIConfigsRejected(t)
	original := readClusterFile
	t.Cleanup(func() { readClusterFile = original })
	assertCLIConstructorRequiresClusterCA(t)
	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer tlsServer.Close()
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsServer.Certificate().Raw})
	readClusterFile = func(path string) ([]byte, error) {
		if strings.HasSuffix(path, "ca.crt") {
			return certificate, nil
		}
		return []byte("rotated-token"), nil
	}
	c := cliConfig()
	c.RuntimeClass = "isolated"
	k, e := NewKubernetesCLI(c)
	if e != nil {
		t.Fatal(e)
	}
	if value, e := k.Token(); e != nil || value != "rotated-token" {
		t.Fatal(value, e)
	}
	if e = k.Client.CheckRedirect(httptest.NewRequest("GET", "http://example.test", nil), nil); e != http.ErrUseLastResponse {
		t.Fatal(e)
	}
	manifest := k.pod(t.Context(), testSubject, c.Skills["approved"], []string{"echo", "; bash -c evil"}, "session-name")
	b, _ := json.Marshal(manifest)
	assertHardenedSessionPod(t, string(b))
}

func assertUnsafeCLIConfigsRejected(t *testing.T) {
	t.Helper()
	for _, change := range []func(*CLIConfig){func(c *CLIConfig) { c.Namespace = "../other" }, func(c *CLIConfig) { c.MaxPodsPerUser = 0 }, func(c *CLIConfig) { s := c.Skills["approved"]; s.Image = "mutable:latest"; c.Skills["approved"] = s }, func(c *CLIConfig) { s := c.Skills["approved"]; s.UserCode = true; c.Skills["approved"] = s }} {
		c := cliConfig()
		change(&c)
		if _, e := NewKubernetesCLI(c); e == nil {
			t.Fatal("unsafe CLI config")
		}
	}
}

// assertCLIConstructorRequiresClusterCA replaces readClusterFile; the caller
// restores it.
func assertCLIConstructorRequiresClusterCA(t *testing.T) {
	t.Helper()
	readClusterFile = func(string) ([]byte, error) { return nil, errors.New("CA unavailable") }
	invalidPull := cliConfig()
	invalidPull.ImagePullPolicy = "Always"
	if _, e := NewKubernetesCLI(invalidPull); e == nil {
		t.Fatal("unapproved image pull policy")
	}
	defaultPull := cliConfig()
	defaultPull.ImagePullPolicy = ""
	if _, e := NewKubernetesCLI(defaultPull); e == nil {
		t.Fatal("missing CA after applying default image pull policy")
	}
	if _, e := NewKubernetesCLI(cliConfig()); e == nil {
		t.Fatal("CA missing")
	}
	readClusterFile = func(string) ([]byte, error) { return []byte("not a CA"), nil }
	if _, e := NewKubernetesCLI(cliConfig()); e == nil {
		t.Fatal("invalid CA")
	}
}

func assertHardenedSessionPod(t *testing.T, manifest string) {
	t.Helper()
	for _, required := range []string{`"automountServiceAccountToken":false`, `"env":[]`, `"readOnlyRootFilesystem":true`, `"allowPrivilegeEscalation":false`, `"drop":["ALL"]`, `"runtimeClassName":"isolated"`, `"terminationMessagePolicy":"File"`, `"imagePullPolicy":"Never"`} {
		if !strings.Contains(manifest, required) {
			t.Fatal("unsafe pod", required)
		}
	}
	for _, forbidden := range []string{"hostPath", "secretRef", "AWS_ACCESS_KEY_ID", "role-arn", "privileged\":true"} {
		if strings.Contains(manifest, forbidden) {
			t.Fatal("unsafe pod", forbidden)
		}
	}
}

func TestKubernetesAPIErrorPaths(t *testing.T) {
	k := fakeCLI(func(*http.Request) (int, string, error) { return 200, `{}`, nil })
	k.Token = func() (string, error) { return "", errors.New("token missing") }
	if _, _, e := k.api(t.Context(), "GET", "", nil); e == nil {
		t.Fatal("token")
	}
	k.Token = func() (string, error) { return "token", nil }
	if _, _, e := k.api(t.Context(), "POST", "", func() {}); e == nil {
		t.Fatal("marshal")
	}
	k.API = "http://%"
	if _, _, e := k.api(t.Context(), "GET", "", nil); e == nil {
		t.Fatal("URL")
	}
	k.API = "http://kubernetes.test"
	k.Client.Transport = roundTripper(func(*http.Request) (*http.Response, error) { return nil, errors.New("connection") })
	if _, _, e := k.api(t.Context(), "GET", "", nil); e == nil {
		t.Fatal("transport")
	}
	k.Client.Transport = roundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(errorReader{})}, nil
	})
	if _, _, e := k.api(t.Context(), "GET", "", nil); e == nil {
		t.Fatal("body read")
	}
}
func TestCLIRefusesUntrustedInputs(t *testing.T) {
	k := fakeCLI(func(*http.Request) (int, string, error) {
		t.Fatal("invalid input reached Kubernetes")
		return 0, "", nil
	})
	d := orchestrator.Definition{Target: "cli", RemoteName: "approved"}
	if _, e := k.Execute(t.Context(), orchestrator.Subject{}, d, json.RawMessage(`{"argv":["echo"]}`), ""); e == nil {
		t.Fatal("identity")
	}
	if _, e := k.Execute(t.Context(), testSubject, d, json.RawMessage(`{"argv":["echo"]}`), "injected-secret"); e == nil {
		t.Fatal("credential injection")
	}
	if _, e := k.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "cli"}, json.RawMessage(`{"argv":["echo"]}`), ""); e == nil {
		t.Fatal("unbound skill")
	}
	for _, body := range []string{`{`, `{"argv":["echo"]} {"argv":["/bin/sh"]}`, `{"argv":"bash -c evil"}`, `{"argv":[]}`, `{"argv":["echo"],"image":"evil"}`, `{"argv":["echo","\u0000"]}`, `{"argv":["/bin/sh","-c","evil"]}`, `{"argv":["echo","` + strings.Repeat("x", 16385) + `"]}`, `{"argv":[` + strings.Repeat(`"echo",`, 32) + `"echo"]}`} {
		if _, e := k.Execute(t.Context(), testSubject, d, json.RawMessage(body), ""); e == nil {
			t.Fatal("accepted unsafe argv", body)
		}
	}
}

const completedPod = `{"status":{"phase":"Succeeded","containerStatuses":[{"state":{"terminated":{"exitCode":0,"message":"{\"stdout\":\"token=secret\",\"stderr\":\"\",\"exit_code\":0}"}}}]}}`

func TestCLILifecycleAndUserSlots(t *testing.T) {
	var names []string
	created := 0
	deleted := 0
	var events []CLIEvent
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		switch r.Method {
		case "POST":
			var pod struct {
				Metadata struct {
					Name string `json:"name"`
				} `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&pod)
			names = append(names, pod.Metadata.Name)
			created++
			if created == 1 {
				return 409, `{}`, nil
			}
			return 201, `{}`, nil
		case "GET":
			return 200, completedPod, nil
		case "DELETE":
			deleted++
			return 200, `{}`, nil
		}
		return 500, `{}`, nil
	})
	k.Audit = func(e CLIEvent) { events = append(events, e) }
	output, e := k.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "cli", RemoteName: "approved"}, json.RawMessage(`{"argv":["echo","hello"]}`), "")
	if e != nil || deleted != 1 || len(events) != 1 || events[0].ChatID != "chat-a" || events[0].UserID != "user-a" || strings.Contains(string(output), "token=secret") {
		t.Fatal(string(output), e, events, deleted)
	}
	if names[0] == names[1] || !strings.HasSuffix(names[0], "-0") || !strings.HasSuffix(names[1], "-1") {
		t.Fatal("non-atomic user slots", names)
	}
}
func TestCLIPodFailureAndCleanup(t *testing.T) {
	tests := []cliFailureCase{
		{name: "quota", postStatus: 409}, {name: "forbidden", postStatus: 403}, {name: "create-network", transport: "POST"},
		{name: "get-network", postStatus: 201, transport: "GET"}, {name: "get-forbidden", postStatus: 201, getStatus: 403},
		{name: "invalid-status", postStatus: 201, getStatus: 200, getBody: `{`},
		{name: "invalid-result", postStatus: 201, getStatus: 200, getBody: `{"status":{"containerStatuses":[{"state":{"terminated":{"exitCode":1,"message":"invalid"}}}]}}`},
		{name: "failed", postStatus: 201, getStatus: 200, getBody: `{"status":{"phase":"Failed"}}`},
		{name: "cancel", postStatus: 201, getStatus: 200, getBody: `{"status":{"phase":"Running"}}`, cancel: true},
		{name: "cleanup-network", postStatus: 201, getStatus: 200, getBody: completedPod, transport: "DELETE"},
		{name: "cleanup-forbidden", postStatus: 201, getStatus: 200, getBody: completedPod, deleteStatus: 403},
		{name: "wait-then-complete", postStatus: 201, getStatus: 200, getBody: completedPod, deleteStatus: 202, wait: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runCLIFailureCase(t, test)
		})
	}
}
func TestSessionNameDependsOnAuthenticatedOwner(t *testing.T) {
	skill := cliConfig().Skills["approved"]
	k := fakeCLI(func(*http.Request) (int, string, error) { return 0, "", nil })
	a, _ := json.Marshal(k.pod(t.Context(), testSubject, skill, []string{"echo"}, "name"))
	other := testSubject
	other.TenantID = "other"
	b, _ := json.Marshal(k.pod(t.Context(), other, skill, []string{"echo"}, "name"))
	if string(a) == string(b) {
		t.Fatal("owner collision")
	}
}

type cliFailureCase struct {
	name                                string
	postStatus, getStatus, deleteStatus int
	getBody                             string
	transport                           string
	cancel                              bool
	wait                                bool
}

func runCLIFailureCase(t *testing.T, test cliFailureCase) {
	gets := 0
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	k := fakeCLI(func(r *http.Request) (int, string, error) { return test.response(r, cancel, &gets) })
	_, e := k.Execute(ctx, testSubject, orchestrator.Definition{Target: "cli", RemoteName: "approved"}, json.RawMessage(`{"argv":["echo"]}`), "")
	if test.wait {
		if e != nil {
			t.Fatal(e)
		}
	} else if e == nil {
		t.Fatal("expected failure")
	}
}

func withSessionMetadata(body string) string {
	var object map[string]any
	if json.Unmarshal([]byte(body), &object) != nil {
		return body
	}
	if _, ok := object["metadata"]; !ok {
		object["metadata"] = sessionMetadata{UID: "fixture-pod-uid", Created: time.Now().UTC().Format(time.RFC3339), Labels: map[string]string{sessionOwnerLabel: sessionOwner(testSubject)}}
	}
	encoded, _ := json.Marshal(object)
	return string(encoded)
}

func (test cliFailureCase) response(r *http.Request, cancel context.CancelFunc, gets *int) (int, string, error) {
	if r.Method == test.transport {
		return 0, "", errors.New("transport")
	}
	switch r.Method {
	case "POST":
		return test.postStatus, `{}`, nil
	case "GET":
		*gets++
		if test.cancel {
			cancel()
		}
		if test.wait && *gets == 1 {
			return 200, `{"status":{"phase":"Running"}}`, nil
		}
		return test.getStatus, test.getBody, nil
	case "DELETE":
		status := test.deleteStatus
		if status == 0 {
			status = 200
		}
		return status, `{}`, nil
	}
	return 500, "", nil
}

func TestCLISkillCatalogCeilings(t *testing.T) {
	c := cliConfig()
	var skill Skill
	for _, s := range c.Skills {
		skill = s
	}
	c.Skills = map[string]Skill{}
	for i := range MaxCLISkills + 1 {
		c.Skills[fmt.Sprintf("skill-%d", i)] = skill
	}
	if e := normalizeCLIConfig(&c); e == nil {
		t.Fatal("accepted too many skills")
	}
	skill.Commands = make([]string, MaxCommandsPerSkill+1)
	for i := range skill.Commands {
		skill.Commands[i] = fmt.Sprintf("cmd-%d", i)
	}
	if e := validateSkill(skill, "", 64); e == nil {
		t.Fatal("accepted too many commands")
	}
}
