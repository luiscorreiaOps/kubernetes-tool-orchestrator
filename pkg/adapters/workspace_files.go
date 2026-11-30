package adapters

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/workspace"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const (
	defaultWorkspaceFileBytes = 16 << 20
	maxWorkspaceListingBytes  = 128 << 10
)

// WorkspaceFileLimit implements orchestrator.WorkspaceFiles.
func (k *KubernetesCLI) WorkspaceFileLimit(d orchestrator.Definition) (int64, bool) {
	w := k.Config.Workspace
	_, ok := k.Config.Skills[d.RemoteName]
	if w == nil || !w.AllowFiles || d.Target != "cli" || !ok {
		return 0, false
	}
	return cmp.Or(w.MaxFileBytes, defaultWorkspaceFileBytes), true
}

// UploadWorkspaceFile stores body, which must deliver exactly size bytes
// (the declared Content-Length), as a new file in the chat's workspace or,
// with replace, atomically in place of the chat's existing file.
func (k *KubernetesCLI) UploadWorkspaceFile(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, name string, size int64, body io.Reader, replace bool) error {
	mode := "--write"
	if replace {
		mode = "--replace"
	}
	err := k.transferWorkspace(ctx, s, d, []string{mode, name, strconv.FormatInt(size, 10)}, body, io.Discard, 0)
	if err == nil {
		k.metrics.uploaded.Add(uint64(size))
	}
	return err
}

// DownloadWorkspaceFile copies a regular workspace file to w.
func (k *KubernetesCLI) DownloadWorkspaceFile(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, name string, w io.Writer) error {
	limit, _ := k.WorkspaceFileLimit(d)
	counted := &countingWriter{Writer: w}
	err := k.transferWorkspace(ctx, s, d, []string{"--read", name, strconv.FormatInt(limit, 10)}, bytes.NewReader(nil), counted, limit)
	if err == nil {
		k.metrics.downloaded.Add(counted.n)
	}
	return err
}

// ListWorkspaceFiles returns the bounded listing of regular workspace files.
func (k *KubernetesCLI) ListWorkspaceFiles(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition) (json.RawMessage, error) {
	var listing bytes.Buffer
	if err := k.transferWorkspace(ctx, s, d, []string{"--list"}, bytes.NewReader(nil), &listing, maxWorkspaceListingBytes); err != nil {
		return nil, err
	}
	var check workspace.Listing
	if json.Unmarshal(listing.Bytes(), &check) != nil {
		return nil, orchestrator.DownstreamError(orchestrator.ReasonInvalidResult, "workspace listing invalid")
	}
	return bytes.TrimSpace(listing.Bytes()), nil
}

// transferWorkspace runs one transfer in the chat's workspace under the same
// lock as commands, creating the session pod when the chat has none yet.
func (k *KubernetesCLI) transferWorkspace(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args []string, stdin io.Reader, w io.Writer, maxOut int64) (err error) {
	skill, ok := k.Config.Skills[d.RemoteName]
	if _, enabled := k.WorkspaceFileLimit(d); !s.Valid() || !ok || !enabled {
		return &orchestrator.Error{Code: "forbidden", Message: "workspace files disabled for this tool"}
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(skill.TimeoutSeconds)*time.Second)
	defer cancel()
	key := k.workspaceKey(s, d, skill)
	lock, err := k.workspaceLock(ctx, key, skill)
	if err != nil {
		return err
	}
	defer func() {
		if cleanupError := k.releaseWorkspaceLock(ctx, lock); cleanupError != nil && err == nil {
			err = cleanupError
		}
	}()
	pod, err := k.ensureWorkspace(ctx, s, d, skill, key)
	if err != nil {
		return err
	}
	code, err := k.streamWorkspace(ctx, pod.Metadata.Name, args, stdin, w, maxOut)
	switch {
	case err != nil && orchestrator.Code(err) == "invalid_arguments":
		return err
	case err != nil && deadlinePassed(ctx):
		return &orchestrator.Error{Code: "timeout", Message: "workspace transfer deadline reached"}
	case err != nil:
		return &orchestrator.Error{Code: "unavailable", Message: "workspace transfer interrupted"}
	case code == workspace.ExitRejected:
		return &orchestrator.Error{Code: "invalid_arguments", Message: "workspace file rejected: invalid path, existing file, link, special file, or size mismatch"}
	case code != 0:
		return &orchestrator.Error{Code: "unavailable", Message: fmt.Sprintf("workspace storage failure (exit %d)", code)}
	}
	return nil
}

var _ orchestrator.WorkspaceFiles = (*KubernetesCLI)(nil)
