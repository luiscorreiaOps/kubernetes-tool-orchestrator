// Package workspace implements bounded commands and file exchange inside an
// independently isolated workspace. It is not a host-code sandbox.
package workspace

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
)

const MaxRequestBytes = 64 << 10
const MaxFileBytes = 32 << 10
const MaxFiles = 16
const MaxOutputBytes = 8 << 10

type Request struct {
	Operation string            `json:"operation,omitempty"`
	Argv      []string          `json:"argv,omitempty"`
	CWD       string            `json:"cwd,omitempty"`
	Job       string            `json:"job,omitempty"`
	Files     map[string][]byte `json:"files,omitempty"`
	Paths     []string          `json:"paths,omitempty"`
	Deadline  int64             `json:"deadline_unix_ms"`
}

type Result struct {
	ErrorCode string            `json:"error_code,omitempty"`
	Stdout    string            `json:"stdout,omitempty"`
	Stderr    string            `json:"stderr,omitempty"`
	ExitCode  int               `json:"exit_code"`
	Truncated bool              `json:"truncated,omitempty"`
	Files     map[string][]byte `json:"files,omitempty"`
	// Job and Running describe a background command (start/status).
	Job     string `json:"job,omitempty"`
	Running bool   `json:"running,omitempty"`
}

func Decode(raw []byte) (Request, error) {
	var request Request
	if _, err := jsonlimit.Decode(raw, jsonlimit.Limits{Bytes: MaxRequestBytes, Depth: 3, Nodes: 128, Collection: 32, NumberBytes: 16, Exponent: 0}); err != nil {
		return request, fmt.Errorf("invalid workspace envelope")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return request, fmt.Errorf("invalid workspace request")
	}
	return request, request.Validate()
}

func safePath(name string) bool {
	return name != "" && len(name) <= 256 && !strings.ContainsAny(name, "\x00\\") && !filepath.IsAbs(name) && filepath.Clean(name) == name && name != ".." && !strings.HasPrefix(name, "../")
}

func (r Request) Validate() error {
	if r.CWD != "" && !safePath(r.CWD) {
		return fmt.Errorf("invalid workspace directory")
	}
	if r.Job != "" && r.Operation != "status" {
		return fmt.Errorf("job applies to status only")
	}
	switch r.Operation {
	case "status":
		if !jobID.MatchString(r.Job) || len(r.Argv)+len(r.Files)+len(r.Paths) != 0 || r.CWD != "" {
			return fmt.Errorf("background job ID required")
		}
	case "", "run", "start":
		if len(r.Argv) == 0 || len(r.Argv) > 32 || len(r.Files)+len(r.Paths) != 0 {
			return fmt.Errorf("bounded argv required")
		}
		for _, arg := range r.Argv {
			if strings.ContainsRune(arg, 0) || len(arg) > 16384 {
				return fmt.Errorf("invalid workspace argument")
			}
		}
	case "import":
		if len(r.Files) == 0 || len(r.Files) > MaxFiles || len(r.Argv)+len(r.Paths) != 0 || r.CWD != "" {
			return fmt.Errorf("bounded file import required")
		}
		total := 0
		for name, data := range r.Files {
			total += len(data)
			if !safePath(name) || total > MaxFileBytes {
				return fmt.Errorf("file import exceeds workspace envelope")
			}
		}
	case "export":
		if len(r.Paths) == 0 || len(r.Paths) > MaxFiles || len(r.Argv)+len(r.Files) != 0 || r.CWD != "" {
			return fmt.Errorf("bounded file export required")
		}
		for _, name := range r.Paths {
			if !safePath(name) {
				return fmt.Errorf("invalid export path")
			}
		}
	default:
		return fmt.Errorf("unsupported workspace operation")
	}
	return nil
}

// Handle is called inside the workspace sandbox, not in the API/controller.
// The trusted controller sets Deadline; each call has an independent process.
func Handle(ctx context.Context, directory string, request Request) (Result, error) {
	if err := request.Validate(); err != nil {
		return Result{}, err
	}
	deadline := time.UnixMilli(request.Deadline)
	ceiling := 121 * time.Second
	if request.Operation == "start" {
		ceiling = (MaxBackgroundSeconds + 1) * time.Second
	}
	if !deadline.After(time.Now()) || deadline.After(time.Now().Add(ceiling)) {
		return Result{}, fmt.Errorf("invalid command deadline")
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	root, err := os.OpenRoot(directory)
	if err != nil {
		return Result{}, fmt.Errorf("workspace unavailable")
	}
	defer func() { _ = root.Close() }()
	switch request.Operation {
	case "import":
		return Result{}, importFiles(root, request.Files)
	case "export":
		return exportFiles(root, request.Paths)
	case "status":
		return jobStatus(request.Job)
	}
	if request.CWD != "" {
		info, err := root.Stat(request.CWD)
		if err != nil || !info.IsDir() {
			return Result{}, fmt.Errorf("workspace directory unavailable")
		}
	}
	if request.Operation == "start" {
		return startJob(directory, request)
	}
	cwd := directory
	if request.CWD != "" {
		cwd = filepath.Join(directory, request.CWD)
	}
	return run(ctx, cwd, request.Argv), nil
}

var writeImportedFile = func(file *os.File, data []byte) error {
	_, err := file.Write(data)
	return errors.Join(err, file.Close())
}

func importFiles(root *os.Root, files map[string][]byte) error {
	for name, data := range files {
		// Never open symlinks or special files supplied by an earlier command.
		file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return fmt.Errorf("workspace import rejected")
		}
		if writeImportedFile(file, data) != nil {
			return fmt.Errorf("workspace import failed")
		}
	}
	return nil
}

func exportFiles(root *os.Root, names []string) (Result, error) {
	result := Result{Files: make(map[string][]byte)}
	total := 0
	for _, name := range names {
		file, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
		if err != nil {
			return Result{}, fmt.Errorf("workspace export rejected")
		}
		info, statError := file.Stat()
		data, readError := io.ReadAll(io.LimitReader(file, int64(MaxFileBytes-total+1)))
		_ = file.Close()
		total += len(data)
		if statError != nil || !info.Mode().IsRegular() || readError != nil || total > MaxFileBytes {
			return Result{}, fmt.Errorf("workspace export exceeds envelope")
		}
		result.Files[name] = data
	}
	return result, nil
}

type boundedOutput struct {
	mu        sync.Mutex
	data      []byte
	truncated bool
}

func (b *boundedOutput) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	remaining := MaxOutputBytes - len(b.data)
	b.data = append(b.data, data[:min(len(data), remaining)]...)
	b.truncated = b.truncated || len(data) > remaining
	return len(data), nil
}

// Seams for start failures that a test cannot otherwise provoke.
var newPipe = os.Pipe

// A process that left the command's process group (setsid) can keep the
// output pipes open; reading stops at most this long after the command ends.
var outputDrainLimit = time.Second

func run(ctx context.Context, directory string, argv []string) Result {
	var stdout, stderr boundedOutput
	command := exec.CommandContext(ctx, argv[0], argv[1:]...)
	command.Dir = directory
	command.Env = []string{}
	// No runtime bearer, cloud identity or arbitrary parent environment enters a command.
	for _, name := range []string{"PATH", "HOME", "TMPDIR", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "GIT_SSL_CAINFO"} {
		if value, ok := os.LookupEnv(name); ok {
			command.Env = append(command.Env, name+"="+value)
		}
	}
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGKILL) }
	// Own pipes: Wait returns when the command exits, not when every
	// descendant that inherited stdout has closed it.
	readers, err := attachOutput(command)
	if err != nil {
		return Result{ExitCode: 126}
	}
	err = command.Start()
	_ = command.Stdout.(*os.File).Close()
	_ = command.Stderr.(*os.File).Close()
	if err != nil {
		closeAll(readers)
		return Result{ExitCode: exitStatus(ctx, err)}
	}
	drained := drain(readers, &stdout, &stderr)
	err = command.Wait()
	// A completed shell must not leave background descendants in the session.
	_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
	select {
	case <-drained:
	case <-time.After(outputDrainLimit):
		closeAll(readers)
		<-drained
	}
	return Result{Stdout: string(stdout.data), Stderr: string(stderr.data), ExitCode: exitStatus(ctx, err), Truncated: stdout.truncated || stderr.truncated}
}

// exitStatus: 124 after the deadline or cancellation, the command's own code,
// or 126 when it could not run.
func exitStatus(ctx context.Context, err error) int {
	var exited *exec.ExitError
	switch {
	case ctx.Err() != nil:
		return 124
	case err == nil:
		return 0
	case errors.As(err, &exited):
		return exited.ExitCode()
	default:
		return 126
	}
}

func attachOutput(command *exec.Cmd) ([]*os.File, error) {
	outRead, outWrite, err := newPipe()
	if err != nil {
		return nil, err
	}
	errRead, errWrite, err := newPipe()
	if err != nil {
		closeAll([]*os.File{outRead, outWrite})
		return nil, err
	}
	command.Stdout, command.Stderr = outWrite, errWrite
	return []*os.File{outRead, errRead}, nil
}

func drain(readers []*os.File, stdout, stderr *boundedOutput) <-chan struct{} {
	done := make(chan struct{})
	var group sync.WaitGroup
	for i, target := range []*boundedOutput{stdout, stderr} {
		group.Go(func() { _, _ = io.Copy(target, readers[i]) })
	}
	go func() { group.Wait(); closeAll(readers); close(done) }()
	return done
}

func closeAll(files []*os.File) {
	for _, file := range files {
		_ = file.Close()
	}
}
