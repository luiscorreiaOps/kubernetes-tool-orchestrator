package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/catalog/toolflags"
)

type flagsAdministration struct {
	Directory  string `json:"directory"`
	ChangeFile string `json:"change_file,omitempty"`
}

func executeFlags(ctx context.Context, args []string, output io.Writer) error {
	if len(args) != 2 || (args[0] != "apply" && args[0] != "history") {
		return fmt.Errorf("usage: catalog-admin flags apply|history CONFIG.json")
	}
	raw, err := boundedFile(args[1], 64<<10, true)
	if err != nil {
		return err
	}
	var config flagsAdministration
	if err = toolflags.Decode(raw, &config); err != nil {
		return err
	}
	if args[0] == "history" {
		if config.ChangeFile != "" {
			return fmt.Errorf("history does not accept a change file")
		}
		journal, err := toolflags.History(ctx, config.Directory)
		if err != nil {
			return err
		}
		if json.NewEncoder(output).Encode(journal) != nil {
			return fmt.Errorf("flag history output failed")
		}
		return nil
	}
	raw, err = boundedFile(config.ChangeFile, toolflags.MaxPolicyBytes+4096, true)
	if err != nil {
		return err
	}
	var update toolflags.Update
	if err = toolflags.Decode(raw, &update); err != nil {
		return err
	}
	change, err := toolflags.Apply(ctx, config.Directory, update)
	if err != nil {
		return err
	}
	if json.NewEncoder(output).Encode(change) != nil {
		return fmt.Errorf("flag change committed but receipt output failed; inspect history")
	}
	return nil
}
