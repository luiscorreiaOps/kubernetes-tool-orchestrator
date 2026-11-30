package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/catalog/toolflags"
)

type flagOutputFailure struct{}

func (flagOutputFailure) Write([]byte) (int, error) { return 0, errors.New("private output failure") }
func TestFlagsAdministrationPublishesAuditsAndRollsBack(t *testing.T) {
	directory, inputs := privateDir(t), privateDir(t)
	changePath, configPath := filepath.Join(inputs, "change.json"), filepath.Join(inputs, "config.json")
	write := func(path string, value any) {
		t.Helper()
		raw, _ := json.Marshal(value)
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	config := flagsAdministration{Directory: directory, ChangeFile: changePath}
	policy := toolflags.Policy{EmergencyDisabled: true}
	update := toolflags.Update{ExpectedRevision: "initial", Reason: "reviewed emergency stop", Policy: &policy}
	write(configPath, config)
	write(changePath, update)
	var output bytes.Buffer
	if err := executeFlags(t.Context(), []string{"apply", configPath}, &output); err != nil {
		t.Fatal(err)
	}
	var first toolflags.Change
	if err := json.Unmarshal(output.Bytes(), &first); err != nil || first.Revision == "" || !first.Policy.EmergencyDisabled {
		t.Fatal(first, err)
	}
	update.ExpectedRevision = first.Revision
	update.Policy = &toolflags.Policy{}
	write(changePath, update)
	output.Reset()
	if err := executeFlags(t.Context(), []string{"apply", configPath}, &output); err != nil {
		t.Fatal(err)
	}
	var second toolflags.Change
	_ = json.Unmarshal(output.Bytes(), &second)
	update.Policy = nil
	update.ExpectedRevision = second.Revision
	update.RollbackRevision = first.Revision
	write(changePath, update)
	output.Reset()
	if err := executeFlags(t.Context(), []string{"apply", configPath}, &output); err != nil {
		t.Fatal(err)
	}
	var restored toolflags.Change
	_ = json.Unmarshal(output.Bytes(), &restored)
	if restored.Action != "rollback" || !restored.Policy.EmergencyDisabled || restored.Revision == first.Revision {
		t.Fatal(restored)
	}
	config.ChangeFile = ""
	write(configPath, config)
	output.Reset()
	if err := executeFlags(t.Context(), []string{"history", configPath}, &output); err != nil {
		t.Fatal(err)
	}
	var history toolflags.Journal
	_ = json.Unmarshal(output.Bytes(), &history)
	if len(history.History) != 3 || history.History[2].Actor == "" {
		t.Fatal(history)
	}
	if err := executeFlags(t.Context(), []string{"history", configPath}, flagOutputFailure{}); err == nil {
		t.Fatal("history output failure ignored")
	}
	config.ChangeFile = changePath
	write(configPath, config)
	if err := executeFlags(t.Context(), []string{"history", configPath}, &output); err == nil {
		t.Fatal("history accepted change input")
	}
	update.ExpectedRevision = restored.Revision
	write(changePath, update)
	if err := executeFlags(t.Context(), []string{"apply", configPath}, flagOutputFailure{}); err == nil {
		t.Fatal("receipt failure ignored")
	}
	history, err := toolflags.History(t.Context(), directory)
	if err != nil || len(history.History) != 4 {
		t.Fatal("receipt failure lost committed audit", err)
	}
}
func TestFlagsAdministrationFailsClosedOnInvalidFilesAndContext(t *testing.T) {
	var output bytes.Buffer
	if err := execute(t.Context(), []string{"flags"}); err == nil {
		t.Fatal("missing usage")
	}
	if err := executeFlags(t.Context(), []string{"other", "path"}, &output); err == nil {
		t.Fatal("invalid command")
	}
	inputs := privateDir(t)
	configPath, changePath := filepath.Join(inputs, "config"), filepath.Join(inputs, "change")
	if err := executeFlags(t.Context(), []string{"apply", configPath}, &output); err == nil {
		t.Fatal("missing config")
	}
	write := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(configPath, `{"unknown":true}`)
	if err := executeFlags(t.Context(), []string{"apply", configPath}, &output); err == nil {
		t.Fatal("invalid config")
	}
	config := flagsAdministration{Directory: privateDir(t), ChangeFile: changePath}
	raw, _ := json.Marshal(config)
	write(configPath, string(raw))
	if err := executeFlags(t.Context(), []string{"apply", configPath}, &output); err == nil {
		t.Fatal("missing change")
	}
	write(changePath, `{`)
	if err := executeFlags(t.Context(), []string{"apply", configPath}, &output); err == nil {
		t.Fatal("invalid change")
	}
	write(changePath, `{}`)
	if err := executeFlags(t.Context(), []string{"apply", configPath}, &output); err == nil {
		t.Fatal("invalid update")
	}
	config.ChangeFile = ""
	raw, _ = json.Marshal(config)
	write(configPath, string(raw))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := executeFlags(ctx, []string{"history", configPath}, &output); err == nil {
		t.Fatal("canceled history")
	}
}
