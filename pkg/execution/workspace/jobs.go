package workspace

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"
)

// Background commands outlive the exec call that starts them, so a command
// longer than the synchronous ceiling (git clone, a dependency install, a long
// report) does not hold the model turn or the HTTP request. "start" launches
// the command under a detached supervisor and returns its job ID at once;
// "status" returns the bounded result once the command has ended. Every
// command still has a hard deadline set by the trusted controller.
const (
	MaxBackgroundSeconds = 900
	MaxRunningJobs       = 2
	maxKeptJobs          = 8
	// jobLostGrace is how long after its deadline a job without a result is
	// reported as lost (supervisor killed, pod restarted).
	jobLostGrace = 5 * time.Second
	maxJobResult = 64 << 10
)

var jobID = regexp.MustCompile(`^[a-f0-9]{16}$`)

// Error codes of background commands, returned in Result.ErrorCode.
const (
	ErrorBackgroundLimit = "background_limit"
	ErrorUnknownJob      = "unknown_job"
	ErrorJobLost         = "background_lost"
)

type jobRequest struct {
	Argv     []string `json:"argv"`
	Dir      string   `json:"dir"`
	Deadline int64    `json:"deadline_unix_ms"`
}

// jobsDirectory holds job requests and results outside /workspace, so they
// are never archived, listed or handed off as workspace files.
func jobsDirectory() string { return filepath.Join(os.TempDir(), ".kto-jobs") }

// Seams for failures a test cannot otherwise provoke.
var (
	executable    = os.Executable
	newJobID      = randomJobID
	spawnDetached = func(command *exec.Cmd) error { return command.Start() }
)

func randomJobID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// startJob records the request and launches the supervisor in its own session,
// so it survives the end of the exec stream that started it.
func startJob(directory string, request Request) (Result, error) {
	jobs := jobsDirectory()
	if err := os.MkdirAll(jobs, 0o700); err != nil {
		return Result{}, errors.New("background jobs unavailable")
	}
	if running(jobs) >= MaxRunningJobs {
		return Result{ExitCode: 1, ErrorCode: ErrorBackgroundLimit}, nil
	}
	prune(jobs)
	id := newJobID()
	dir := directory
	if request.CWD != "" {
		dir = filepath.Join(directory, request.CWD)
	}
	encoded, _ := json.Marshal(jobRequest{Argv: request.Argv, Dir: dir, Deadline: request.Deadline})
	if err := os.WriteFile(filepath.Join(jobs, id+".request"), encoded, 0o600); err != nil {
		return Result{}, errors.New("background job not recorded")
	}
	self, err := executable()
	if err != nil {
		_ = os.Remove(filepath.Join(jobs, id+".request"))
		return Result{}, errors.New("background supervisor unavailable")
	}
	supervisor := exec.Command(self, "--supervise", id)
	supervisor.Dir = "/"
	supervisor.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err = spawnDetached(supervisor); err != nil {
		_ = os.Remove(filepath.Join(jobs, id+".request"))
		return Result{}, errors.New("background supervisor unavailable")
	}
	_ = supervisor.Process.Release()
	return Result{Job: id, Running: true}, nil
}

// supervise runs one recorded job to its deadline and stores its result with
// a rename, so status never reads a partial result.
func supervise(ctx context.Context, id string) int {
	jobs := jobsDirectory()
	raw, err := readBounded(filepath.Join(jobs, id+".request"))
	var request jobRequest
	if !jobID.MatchString(id) || err != nil || json.Unmarshal(raw, &request) != nil || len(request.Argv) == 0 {
		return 65
	}
	ctx, cancel := context.WithDeadline(ctx, time.UnixMilli(request.Deadline))
	defer cancel()
	result := run(ctx, request.Dir, request.Argv)
	encoded, _ := json.Marshal(result)
	temporary := filepath.Join(jobs, id+".result.tmp")
	if os.WriteFile(temporary, encoded, 0o600) != nil || os.Rename(temporary, filepath.Join(jobs, id+".result")) != nil {
		_ = os.Remove(temporary)
		return 74
	}
	return 0
}

// jobStatus returns the finished result, or Running while the deadline has
// not passed, or ErrorJobLost when a job ended without leaving a result.
func jobStatus(id string) (Result, error) {
	jobs := jobsDirectory()
	if raw, err := readBounded(filepath.Join(jobs, id+".result")); err == nil {
		var result Result
		if json.Unmarshal(raw, &result) != nil {
			return Result{}, errors.New("background result invalid")
		}
		result.Job, result.Running = id, false
		return result, nil
	}
	deadline, ok := jobDeadline(filepath.Join(jobs, id+".request"))
	switch {
	case !ok:
		return Result{ExitCode: 1, ErrorCode: ErrorUnknownJob}, nil
	case time.Now().After(deadline.Add(jobLostGrace)):
		return Result{Job: id, ExitCode: 125, ErrorCode: ErrorJobLost}, nil
	default:
		return Result{Job: id, Running: true}, nil
	}
}

func jobDeadline(name string) (time.Time, bool) {
	raw, err := readBounded(name)
	var request jobRequest
	if err != nil || json.Unmarshal(raw, &request) != nil {
		return time.Time{}, false
	}
	return time.UnixMilli(request.Deadline), true
}

func readBounded(name string) ([]byte, error) {
	file, err := os.OpenFile(name, os.O_RDONLY|nonBlockNoFollow, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	raw, err := io.ReadAll(io.LimitReader(file, maxJobResult+1))
	if err == nil && len(raw) > maxJobResult {
		err = errors.New("background record too large")
	}
	return raw, err
}

type jobEntry struct {
	id       string
	finished bool
	lost     bool
	modified time.Time
}

func listJobs(jobs string) []jobEntry {
	entries, _ := os.ReadDir(jobs)
	out := []jobEntry{}
	for _, entry := range entries {
		id, isRequest := strings.CutSuffix(entry.Name(), ".request")
		if !isRequest || !jobID.MatchString(id) {
			continue
		}
		// A record removed meanwhile keeps a zero time and is pruned first.
		var modified time.Time
		if info, err := entry.Info(); err == nil {
			modified = info.ModTime()
		}
		_, resultError := os.Lstat(filepath.Join(jobs, id+".result"))
		deadline, ok := jobDeadline(filepath.Join(jobs, entry.Name()))
		out = append(out, jobEntry{id: id, finished: resultError == nil, lost: !ok || time.Now().After(deadline.Add(jobLostGrace)), modified: modified})
	}
	return out
}

func running(jobs string) int {
	count := 0
	for _, job := range listJobs(jobs) {
		if !job.finished && !job.lost {
			count++
		}
	}
	return count
}

// prune keeps at most maxKeptJobs-1 records before a new job, removing the
// oldest finished or lost ones first.
func prune(jobs string) {
	list := listJobs(jobs)
	slices.SortFunc(list, func(a, b jobEntry) int { return a.modified.Compare(b.modified) })
	kept := len(list)
	for _, job := range list {
		if kept < maxKeptJobs {
			return
		}
		if job.finished || job.lost {
			for _, suffix := range []string{".request", ".result", ".result.tmp"} {
				_ = os.Remove(filepath.Join(jobs, job.id+suffix))
			}
			kept--
		}
	}
}
