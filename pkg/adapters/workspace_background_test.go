package adapters

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/workspace"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// TestMain lets the test binary act as the workspace runtime when a
// background command starts it as a detached supervisor.
func TestMain(m *testing.M) {
	if os.Getenv("KTO_TEST_WORKSPACE_RUNTIME") == "1" {
		os.Exit(workspace.Program(context.Background(), os.Args[1:], "", os.Stdin, os.Stdout))
	}
	os.Exit(m.Run())
}

func TestWorkspaceBackgroundCommandKeepsThePodAndReturnsLater(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("KTO_TEST_WORKSPACE_RUNTIME", "1")
	f := filesFixture(t)
	skill := f.cli.Config.Skills["approved"]
	skill.BackgroundSeconds = 600
	f.cli.Config.Skills["approved"] = skill
	before := time.Now()
	started, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Operation: "start", Argv: []string{"/bin/sh", "-c", "sleep 0.2; echo done"}})
	if err != nil || !started.Running || started.Job == "" {
		t.Fatal(started, err)
	}
	f.mu.Lock()
	var idle int64
	for _, object := range f.objects {
		if object["kind"] == "Pod" {
			idle, _ = strconv.ParseInt(object["metadata"].(map[string]any)["annotations"].(map[string]any)[workspaceIdle].(string), 10, 64)
		}
	}
	f.mu.Unlock()
	if idle < before.Add(600*time.Second+60*time.Second).UnixMilli() {
		t.Fatal("idle reclaim could cut the background command short", idle)
	}
	var status workspace.Result
	for range 100 {
		if status, err = executeWorkspaceRequest(t, f.cli, workspace.Request{Operation: "status", Job: started.Job}); err != nil || !status.Running {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || status.Running || status.Stdout != "done\n" || status.ExitCode != 0 {
		t.Fatal(status, err)
	}
	f.mu.Lock()
	for _, object := range f.objects {
		if object["kind"] == "Pod" {
			after, _ := strconv.ParseInt(object["metadata"].(map[string]any)["annotations"].(map[string]any)[workspaceIdle].(string), 10, 64)
			if after < idle {
				t.Fatal("a status call moved the idle deadline earlier", after, idle)
			}
		}
	}
	f.mu.Unlock()
}

func TestWorkspaceBackgroundCommandNeedsTheSkillOption(t *testing.T) {
	f := filesFixture(t)
	if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Operation: "start", Argv: []string{"/bin/sh", "-c", "true"}}); orchestrator.Code(err) != "forbidden" {
		t.Fatal("background start without background_seconds", err)
	}
	if _, err := executeWorkspaceRequest(t, f.cli, workspace.Request{Operation: "start", Argv: []string{"python3"}}); orchestrator.Code(err) != "forbidden" {
		t.Fatal("background start outside the allowlist", err)
	}
	for _, seconds := range []int{-1, workspace.MaxBackgroundSeconds + 1} {
		c := workspaceConfig()
		skill := c.Skills["approved"]
		skill.BackgroundSeconds = seconds
		c.Skills["approved"] = skill
		if normalizeCLIConfig(&c) == nil {
			t.Fatal("background_seconds accepted", seconds)
		}
	}
	c := workspaceConfig()
	c.Workspace.LifetimeSeconds = 300
	skill := c.Skills["approved"]
	skill.BackgroundSeconds = 600
	c.Skills["approved"] = skill
	if normalizeCLIConfig(&c) == nil {
		t.Fatal("background_seconds beyond the pod lifetime accepted")
	}
}

func TestWorkspaceDiskStorage(t *testing.T) {
	c := workspaceConfig()
	c.Workspace.Storage = "disk"
	skill := c.Skills["approved"]
	skill.DiskMi = 1024
	c.Skills["approved"] = skill
	if err := normalizeCLIConfig(&c); err != nil {
		t.Fatal(err)
	}
	k := &KubernetesCLI{Config: c}
	pod := k.workspacePod(testSubject, "approved", c.Skills["approved"], "key", sessionReservation{Name: "slot", UID: "uid"})
	spec := pod["spec"].(map[string]any)
	volume := spec["volumes"].([]any)[0].(map[string]any)["emptyDir"].(map[string]any)
	resources := spec["containers"].([]any)[0].(map[string]any)["resources"].(map[string]any)
	if _, memory := volume["medium"]; memory || volume["sizeLimit"] != "1024Mi" || resources["limits"].(map[string]string)["ephemeral-storage"] != "1056Mi" || resources["requests"].(map[string]string)["ephemeral-storage"] != "1024Mi" {
		t.Fatal(volume, resources)
	}
	for _, change := range []func(*CLIConfig){
		func(c *CLIConfig) { c.Workspace.Storage = "ssd" },
		func(c *CLIConfig) {
			s := c.Skills["approved"]
			s.DiskMi = MaxWorkspaceDiskMi + 1
			c.Skills["approved"] = s
		},
		func(c *CLIConfig) { c.Workspace.Storage = "memory" },
	} {
		bad := workspaceConfig()
		bad.Workspace.Storage = "disk"
		s := bad.Skills["approved"]
		s.DiskMi = 1024
		bad.Skills["approved"] = s
		change(&bad)
		if normalizeCLIConfig(&bad) == nil {
			t.Fatal("invalid storage accepted", bad.Workspace.Storage, bad.Skills["approved"].DiskMi)
		}
	}
}
