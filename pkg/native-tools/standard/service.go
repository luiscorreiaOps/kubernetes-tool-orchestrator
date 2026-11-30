package standard

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

const (
	// TokenHeader carries the service token the validator requires.
	TokenHeader      = "X-KTO-Standard-Token"
	maxResponseBytes = 1 << 20
	maxMessageBytes  = 512
)

var (
	filePath   = regexp.MustCompile(`^[A-Za-z0-9._@+~-]+(/[A-Za-z0-9._@+~-]+)*$`)
	severities = []string{"error", "warning", "info"}
)

// Service implements orchestrator.Standards.
type Service struct {
	counts      [2][4]atomic.Uint64 // operation (check, enforce) x result
	config      Config
	guarded     map[string]string
	url         string
	environment string
	client      *http.Client
}

// New validates the configuration and builds the validator client. Redirects
// are never followed and no ambient proxy is used.
func New(config Config, outbound egress.Config, environment string) (*Service, error) {
	guarded, e := config.Validate()
	if e != nil {
		return nil, e
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	if outbound.Configured() {
		policy, e := egress.New(outbound)
		if e != nil {
			return nil, e
		}
		policy.Apply(transport)
	}
	client := &http.Client{Transport: transport, Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Service{config: config, guarded: guarded, url: strings.TrimSuffix(config.ValidatorURL, "/") + "/v1/validate", environment: environment, client: client}, nil
}

func refuse(code, message string) orchestrator.StandardResponse {
	return orchestrator.StandardRefusal(code, message)
}

// usable lists the profiles an agent may use.
func (s *Service) usable(agent string) []string {
	names := []string{}
	for name, p := range s.config.Profiles {
		if len(p.Agents) == 0 || slices.Contains(p.Agents, agent) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

var results = []string{"passed", "violations", "refused", "error"}

// count records one check or enforcement by its result.
func (s *Service) count(operation int, out *orchestrator.StandardResponse, e error) {
	result := 0
	switch {
	case e != nil:
		result = 3
	case !out.OK:
		result = 2
	case !out.Passed:
		result = 1
	}
	s.counts[operation][result].Add(1)
}

// WriteMetrics exposes checks and enforcements by result.
func (s *Service) WriteMetrics(w io.Writer) {
	_, _ = io.WriteString(w, "# TYPE tool_orchestrator_standard_checks_total counter\n")
	for operation, name := range []string{"check", "enforce"} {
		for result, label := range results {
			_, _ = fmt.Fprintf(w, "tool_orchestrator_standard_checks_total{operation=%q,result=%q} %d\n", name, label, s.counts[operation][result].Load())
		}
	}
}

// Check serves the tool: the agent picks one of the profiles it may use.
func (s *Service) Check(ctx context.Context, subject orchestrator.Subject, in orchestrator.StandardRequest) (out orchestrator.StandardResponse, e error) {
	defer func() { s.count(0, &out, e) }()
	usable := s.usable(subject.AgentID)
	if !slices.Contains(usable, in.Profile) {
		return refuse("unknown_profile", "profiles this agent may use: "+strings.Join(usable, ", ")), nil
	}
	if code, message := checkFiles(in.Files); code != "" {
		return refuse(code, message), nil
	}
	return s.validate(ctx, in.Profile, in.Files)
}

// Enforce checks a guarded tool's content right before dispatch. A tool no
// enforced profile guards returns nil. Content that cannot be found where the
// guard says, or that is not valid, is refused: nothing unchecked passes.
func (s *Service) Enforce(ctx context.Context, _ orchestrator.Subject, toolID string, args json.RawMessage) (out *orchestrator.StandardResponse, e error) {
	name, ok := s.guarded[toolID]
	if !ok {
		return nil, nil
	}
	defer func() {
		counted := orchestrator.StandardResponse{}
		if out != nil {
			counted = *out
		}
		s.count(1, &counted, e)
	}()
	var guard Guard
	for _, g := range s.config.Profiles[name].Enforce {
		if g.ToolID == toolID {
			guard = g
		}
	}
	files, found := extract(guard, args)
	refusal := func(code, message string) (*orchestrator.StandardResponse, error) {
		out := refuse(code, message)
		out.Profile = name
		return &out, nil
	}
	if !found {
		return refusal("content_not_found", "the call does not carry its content where the standard expects it")
	}
	if code, message := checkFiles(files); code != "" {
		return refusal(code, message)
	}
	checked, e := s.validate(ctx, name, files)
	if e != nil {
		return nil, e
	}
	return &checked, nil
}

// extract reads the files a guard names from the call arguments.
func extract(g Guard, args json.RawMessage) ([]orchestrator.StandardFile, bool) {
	var document any
	if json.Unmarshal(args, &document) != nil {
		return nil, false
	}
	if g.FilesPointer != "" {
		raw, ok := resolve(document, g.FilesPointer)
		encoded, _ := json.Marshal(raw)
		var files []orchestrator.StandardFile
		return files, ok && json.Unmarshal(encoded, &files) == nil && len(files) > 0
	}
	path, okPath := resolve(document, g.PathPointer)
	content, okContent := resolve(document, g.ContentPointer)
	p, isPath := path.(string)
	c, isContent := content.(string)
	if !okPath || !okContent || !isPath || !isContent {
		return nil, false
	}
	return []orchestrator.StandardFile{{Path: p, Content: c}}, true
}

// resolve follows an RFC 6901 JSON pointer.
func resolve(document any, pointer string) (any, bool) {
	current := document
	for _, token := range strings.Split(pointer, "/")[1:] {
		token = strings.ReplaceAll(strings.ReplaceAll(token, "~1", "/"), "~0", "~")
		switch node := current.(type) {
		case map[string]any:
			next, ok := node[token]
			if !ok {
				return nil, false
			}
			current = next
		case []any:
			index, e := strconv.Atoi(token)
			if e != nil || index < 0 || index >= len(node) {
				return nil, false
			}
			current = node[index]
		default:
			return nil, false
		}
	}
	return current, true
}

// checkFiles bounds what reaches the validator.
func checkFiles(files []orchestrator.StandardFile) (string, string) {
	if len(files) == 0 || len(files) > orchestrator.MaxStandardFiles {
		return "invalid_files", "send 1 to 50 files"
	}
	total := 0
	seen := map[string]bool{}
	for _, f := range files {
		if len(f.Path) > 256 || !filePath.MatchString(f.Path) || slices.Contains(strings.Split(f.Path, "/"), "..") || seen[f.Path] {
			return "invalid_files", "paths must be unique and relative, like src/App.tsx, without .."
		}
		seen[f.Path] = true
		if len(f.Content) > orchestrator.MaxStandardFileBytes || !utf8.ValidString(f.Content) {
			return "invalid_files", "each file must be UTF-8 text of at most 128 KiB"
		}
		total += len(f.Content)
	}
	if total > orchestrator.MaxStandardBytes {
		return "invalid_files", "all files together must be at most 192 KiB"
	}
	return "", ""
}

type validatorAnswer struct {
	Checks     []string                         `json:"checks"`
	Violations []orchestrator.StandardViolation `json:"violations"`
}

func unavailable() error {
	return &orchestrator.Error{Code: "unavailable", Message: "standard validator unavailable"}
}

// validate sends the files to the validator with the profile's checks.
func (s *Service) validate(ctx context.Context, name string, files []orchestrator.StandardFile) (orchestrator.StandardResponse, error) {
	profile := s.config.Profiles[name]
	token, e := orchestrator.ReadScheduleToken(s.config.ServiceTokenFile)
	if e != nil {
		return orchestrator.StandardResponse{}, unavailable()
	}
	body, _ := json.Marshal(map[string]any{"profile": name, "checks": profile.Checks, "files": files})
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(TokenHeader, string(token))
	if s.environment != "" {
		request.Header.Set("X-KTO-Environment", s.environment)
	}
	response, e := s.client.Do(request)
	if e != nil {
		if ctx.Err() != nil {
			return orchestrator.StandardResponse{}, ctx.Err()
		}
		return orchestrator.StandardResponse{}, unavailable()
	}
	defer func() { _ = response.Body.Close() }()
	raw, e := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	var answer validatorAnswer
	if e != nil || len(raw) > maxResponseBytes || response.StatusCode != http.StatusOK || json.Unmarshal(raw, &answer) != nil {
		return orchestrator.StandardResponse{}, unavailable()
	}
	return s.report(name, profile, files, answer)
}

// report checks the validator's answer: findings must name a sent file and a
// check of the profile; messages are bounded.
func (s *Service) report(name string, profile Profile, files []orchestrator.StandardFile, answer validatorAnswer) (orchestrator.StandardResponse, error) {
	sent := map[string]bool{}
	for _, f := range files {
		sent[f.Path] = true
	}
	violations := []orchestrator.StandardViolation{}
	out := orchestrator.StandardResponse{OK: true, Profile: name, Mode: profile.Mode, Passed: true, Checks: profile.Checks}
	if out.Mode == "" {
		out.Mode = ModeAdvise
	}
	for _, v := range answer.Violations {
		if !sent[v.File] || !slices.Contains(profile.Checks, v.Check) || !slices.Contains(severities, v.Severity) || v.Line < 0 || v.Column < 0 || len(v.Rule) > 128 {
			return orchestrator.StandardResponse{}, unavailable()
		}
		if len(v.Message) > maxMessageBytes {
			v.Message = strings.ToValidUTF8(v.Message[:maxMessageBytes], "")
		}
		out.Passed = out.Passed && v.Severity != "error"
		if len(violations) == orchestrator.MaxStandardViolations {
			out.Truncated = true
			continue
		}
		violations = append(violations, v)
	}
	out.Violations = &violations
	return out, nil
}
