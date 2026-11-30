// workspace-runtime executes only inside a separately reviewed workspace sandbox.
package main

import (
	"context"
	"os"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/workspace"
)

var exit = os.Exit

func main() {
	exit(workspace.Program(context.Background(), os.Args[1:], "/workspace", os.Stdin, os.Stdout))
}
