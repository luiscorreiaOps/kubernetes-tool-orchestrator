package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"
)

// WorkspaceFiles moves files between an authorized caller (normally the
// runtime, never the model) and the workspace of a bound workspace tool. The
// CLI controller implements it; other executors do not offer file transfer.
type WorkspaceFiles interface {
	// WorkspaceFileLimit returns the largest file accepted for the tool and
	// whether file transfer is enabled for it.
	WorkspaceFileLimit(Definition) (int64, bool)
	// UploadWorkspaceFile stores exactly size bytes of body as a new file or,
	// with replace, atomically in place of an existing regular file.
	UploadWorkspaceFile(ctx context.Context, s Subject, d Definition, name string, size int64, body io.Reader, replace bool) error
	DownloadWorkspaceFile(ctx context.Context, s Subject, d Definition, name string, w io.Writer) error
	ListWorkspaceFiles(ctx context.Context, s Subject, d Definition) (json.RawMessage, error)
}

const (
	workspaceFilesPath      = "/v1/workspace/files"
	workspaceFilesComponent = "workspace-file"
	maxWorkspacePathBytes   = 256
)

// workspaceTransfer authorizes one file operation exactly like an execution
// of the workspace tool: binding, discovered version, feature flags, the
// actor's fair share of the replica, and the effect policy, which receives the
// operation and path as arguments. It returns the definition and the release
// function of the admitted slot.
func (c *Core) workspaceTransfer(ctx context.Context, s Subject, toolID, version, operation, name string) (WorkspaceFiles, Definition, int64, func(), error) {
	files, ok := c.options.Executor.(WorkspaceFiles)
	if !ok {
		return nil, Definition{}, 0, nil, fail("not_found", "workspace files are not served here")
	}
	if !ValidText(toolID, MaxIdentifierBytes) || !ValidText(version, MaxVersionBytes) || (operation != "list" && !ValidText(name, maxWorkspacePathBytes)) {
		return nil, Definition{}, 0, nil, fail(codeInvalidArguments, "tool_id, version and path required")
	}
	d, binding, revision, e := c.authorizedDefinition(ctx, s, Call{ToolID: toolID, Version: version})
	if e != nil {
		return nil, Definition{}, 0, nil, e
	}
	limit, enabled := files.WorkspaceFileLimit(d)
	if !enabled {
		return nil, Definition{}, 0, nil, fail(codeForbidden, "workspace files disabled for this tool")
	}
	release, e := c.admit(ctx, s)
	if e != nil {
		return nil, Definition{}, 0, nil, e
	}
	arguments, _ := json.Marshal(map[string]string{"operation": operation, "path": name})
	if e = c.checkToolFlags(ctx, s, d.Entry); e == nil {
		if e = c.recheckBinding(ctx, s, d, binding, revision); e == nil {
			e = c.authorizeEffect(ctx, s, d, arguments)
		}
	}
	if e != nil {
		release()
		return nil, Definition{}, 0, nil, e
	}
	return files, d, limit, release, nil
}

func (c *Core) observeTransfer(ctx context.Context, s Subject, toolID, operation string, started time.Time, size int64, err error) {
	if c.options.Observer == nil {
		return
	}
	outcome := "ok"
	if err != nil {
		outcome = metricOutcomes[outcomeIndex(Code(err))]
	}
	c.options.Observer.Observe(Event{Component: workspaceFilesComponent, Timestamp: time.Now().UTC(), InvocationID: InvocationID(ctx), TenantID: AuditID(s.TenantID), ActorID: AuditID(s.ActorID), AgentID: AuditID(s.AgentID), SessionID: AuditID(s.SessionID), ToolID: AuditID(toolID), Operation: operation, Outcome: outcome, ResultBytes: int(size), DurationMS: time.Since(started).Milliseconds()})
}

// countingReader reports how many bytes an upload delivered.
type countingReader struct {
	io.Reader
	n int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.n += int64(n)
	return n, err
}

// workspaceFiles serves PUT (upload, or replace with replace=true), GET with
// path (download) and GET without path (listing). Bytes are raw: no JSON envelope, no redaction, no model
// context. A download is buffered up to the tool's limit so a failed transfer
// is reported with a status code instead of a truncated body.
func (s *Server) workspaceFiles(w http.ResponseWriter, r *http.Request, subject Subject) {
	ctx, _ := withInvocation(r.Context())
	ctx, cancel := context.WithTimeout(ctx, s.Core.options.Timeout)
	defer cancel()
	query := r.URL.Query()
	toolID, version, name := query.Get("tool_id"), query.Get("version"), query.Get("path")
	operation := "download"
	switch {
	case r.Method == http.MethodPut && query.Get("replace") == "true":
		operation = "replace"
	case r.Method == http.MethodPut:
		operation = "upload"
	case name == "":
		operation = "list"
	}
	started := time.Now()
	if value, present := query["replace"]; present && (operation != "replace" || len(value) != 1) {
		e := fail(codeInvalidArguments, "replace must be true, once, on a PUT")
		s.Core.observeTransfer(ctx, subject, toolID, operation, started, 0, e)
		respondError(w, e)
		return
	}
	files, d, limit, release, e := s.Core.workspaceTransfer(ctx, subject, toolID, version, operation, name)
	if e != nil {
		s.Core.observeTransfer(ctx, subject, toolID, operation, started, 0, e)
		respondError(w, e)
		return
	}
	defer release()
	var size int64
	switch operation {
	case "upload", "replace":
		// The server read timeout is sized for JSON requests; an upload may
		// take until the call deadline.
		switch {
		case r.ContentLength < 0:
			e = &Error{Code: "length_required", Message: "Content-Length required: the file size is checked before it is stored"}
		case r.ContentLength > limit:
			e = fail(codeLimitExceeded, "file exceeds the workspace file limit")
		default:
			deadline, _ := ctx.Deadline()
			_ = http.NewResponseController(w).SetReadDeadline(deadline)
			body := &countingReader{Reader: http.MaxBytesReader(w, r.Body, r.ContentLength)}
			e = files.UploadWorkspaceFile(ctx, subject, d, name, r.ContentLength, body, operation == "replace")
			size = body.n
		}
		if e == nil {
			send(w, 201, map[string]any{"path": name, "bytes": size})
		}
	case "download":
		var buffer bytes.Buffer
		if e = files.DownloadWorkspaceFile(ctx, subject, d, name, &buffer); e == nil {
			size = int64(buffer.Len())
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.Itoa(buffer.Len()))
			w.WriteHeader(200)
			_, _ = w.Write(buffer.Bytes())
		}
	default:
		var listing json.RawMessage
		if listing, e = files.ListWorkspaceFiles(ctx, subject, d); e == nil {
			size = int64(len(listing))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(200)
			_, _ = w.Write(listing)
		}
	}
	s.Core.observeTransfer(ctx, subject, toolID, operation, started, size, e)
	if e != nil {
		respondError(w, e)
	}
}
