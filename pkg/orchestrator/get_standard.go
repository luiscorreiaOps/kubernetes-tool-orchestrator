package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// GetStandard (tool_orchestrator_get_standard) checks generated code or text
// against an operator-defined standard profile (for example the company's
// HTML, React or CSS rules) and returns every violation, so the agent can fix
// its output before delivering it. A profile in enforce mode also guards the
// tools that take generated content out (for example writing a file or
// opening a pull request): KTO validates their content right before dispatch
// and refuses the call while it violates the profile.
//
// The checks run deterministically in an isolated validator service; the
// model never chooses the rules, only the profile its agent may use.

const (
	// GetStandardToolName is the native conformance tool.
	GetStandardToolName = "tool_orchestrator_get_standard"
	// StandardTargetAlias is the Pulse target of validator calls.
	StandardTargetAlias = "get-standard"
	// MaxStandardFiles bounds the files of one check.
	MaxStandardFiles = 50
	// MaxStandardFileBytes bounds one file.
	MaxStandardFileBytes = 128 << 10
	// MaxStandardBytes bounds all files of one check (within the request body
	// limit).
	MaxStandardBytes = 192 << 10
	// MaxStandardViolations bounds the violations returned.
	MaxStandardViolations = 200

	standardComponent = "get_standard"
	// ReasonStandardViolation marks a call refused by an enforced profile.
	ReasonStandardViolation = "standard_violation"
	standardRoute           = "/v1/get-standard"
)

// StandardFile is one file to check. Path is relative and decides how the
// file is checked (its extension), never where anything is written.
type StandardFile struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

// StandardRequest is the tool's argument object.
type StandardRequest struct {
	Profile string         `json:"profile"`
	Files   []StandardFile `json:"files"`
}

// StandardViolation is one finding of a check.
type StandardViolation struct {
	File     string `json:"file"`
	Line     int    `json:"line,omitempty"`
	Column   int    `json:"column,omitempty"`
	Check    string `json:"check"`
	Rule     string `json:"rule,omitempty"`
	Severity string `json:"severity"`
	Message  string `json:"message"`
}

// StandardResponse is what the model receives. Passed means no error-level
// violation; warnings are reported without failing. A refusal (unknown
// profile, agent not allowed, invalid files) has OK false and an Error code.
type StandardResponse struct {
	OK         bool                 `json:"ok"`
	Error      string               `json:"error,omitempty"`
	Message    string               `json:"message,omitempty"`
	Profile    string               `json:"profile,omitempty"`
	Mode       string               `json:"mode,omitempty"`
	Passed     bool                 `json:"passed"`
	Checks     []string             `json:"checks,omitempty"`
	Violations *[]StandardViolation `json:"violations,omitempty"`
	Truncated  bool                 `json:"truncated,omitempty"`
}

// StandardRefusal is a refusal the model sees as a normal tool answer.
func StandardRefusal(code, message string) StandardResponse {
	return StandardResponse{Error: code, Message: message}
}

// Standards is the conformance port. Check serves the tool; Enforce checks a
// call to toolID right before dispatch and returns nil when no enforced
// profile guards that tool. A transport failure is an error.
type Standards interface {
	Check(context.Context, Subject, StandardRequest) (StandardResponse, error)
	Enforce(context.Context, Subject, string, json.RawMessage) (*StandardResponse, error)
}

// StandardsEnabled reports whether GetStandard is configured.
func (c *Core) StandardsEnabled() bool { return c.options.Standards != nil }

// GetStandard checks files against a profile. It records one audit event
// (profile, outcome and number of violations; never the files) and one Pulse
// sample.
func (c *Core) GetStandard(ctx context.Context, s Subject, in StandardRequest) (StandardResponse, error) {
	if !s.Valid() {
		return StandardResponse{}, fail(codeUnauthorized, "verified tenant, actor, product agent and session required")
	}
	if c.options.Standards == nil {
		return StandardResponse{}, fail(codeForbidden, "GetStandard is not enabled")
	}
	ctx, _ = withInvocation(ctx)
	started := time.Now()
	if e := c.NativeToolAvailable(ctx, s, GetStandardToolName); e != nil {
		c.standardEvent(ctx, s, "check", in.Profile, started, StandardResponse{}, e)
		return StandardResponse{}, e
	}
	work, cancel := context.WithTimeout(ctx, c.options.Timeout)
	defer cancel()
	out, e := c.options.Standards.Check(work, s, in)
	c.recordPulse(work, StandardTargetAlias, started, e)
	if e != nil && Code(e) == reasonInternal {
		e = fail(codeUnavailable, "standard validator unavailable")
	}
	c.standardEvent(ctx, s, "check", in.Profile, started, out, e)
	return out, e
}

func standardOutcome(out StandardResponse, e error) (string, string) {
	switch {
	case e != nil:
		return Code(e), Code(e)
	case !out.OK:
		return "refused", out.Error
	case out.Passed:
		return "passed", ""
	}
	return "violations", ReasonStandardViolation
}

func (c *Core) standardEvent(ctx context.Context, s Subject, operation, profile string, started time.Time, out StandardResponse, e error) {
	if c.options.Observer == nil {
		return
	}
	outcome, reason := standardOutcome(out, e)
	event := Event{Component: standardComponent, Timestamp: time.Now().UTC(), InvocationID: InvocationID(ctx), TenantID: AuditID(s.TenantID), ActorID: AuditID(s.ActorID), AgentID: AuditID(s.AgentID), SessionID: AuditID(s.SessionID), ToolID: GetStandardToolName, Operation: operation, Resource: AuditID(profile), Outcome: outcome, ErrorReason: reason, DurationMS: time.Since(started).Milliseconds()}
	if out.Violations != nil {
		event.ResourceCount = len(*out.Violations)
	}
	event.TraceID, event.SpanID, event.ParentSpanID = TraceContextIDs(ctx)
	c.options.Observer.Observe(event)
}

// enforceStandard runs the enforced profile that guards d, if any, right
// before dispatch. Content that violates it refuses the call with the
// violations, so the agent can fix it; a validator that cannot answer
// refuses it too, never letting unchecked content through.
func (c *Core) enforceStandard(ctx context.Context, s Subject, d Definition, args json.RawMessage) error {
	if c.options.Standards == nil {
		return nil
	}
	started := time.Now()
	out, e := c.options.Standards.Enforce(ctx, s, d.ID, args)
	if out == nil && e == nil {
		return nil
	}
	c.recordPulse(ctx, StandardTargetAlias, started, e)
	if e != nil {
		c.standardEvent(ctx, s, "enforce", "", started, StandardResponse{}, e)
		return &Error{Code: codeUnavailable, Message: "the standard check required for this tool is unavailable; the call was not made", Reason: ReasonStandardViolation}
	}
	c.standardEvent(ctx, s, "enforce", out.Profile, started, *out, nil)
	if out.OK && out.Passed {
		return nil
	}
	return &Error{Code: codeForbidden, Message: violationSummary(*out), Reason: ReasonStandardViolation}
}

// violationSummary tells the model what to fix, within the error envelope.
func violationSummary(out StandardResponse) string {
	if !out.OK {
		return fmt.Sprintf("standard %q could not check this call (%s): %s", out.Profile, out.Error, out.Message)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "the content violates standard %q; fix these and call again:", out.Profile)
	shown := 0
	for _, v := range *out.Violations {
		if v.Severity != "error" {
			continue
		}
		if shown == 10 {
			b.WriteString(" …; check with " + GetStandardToolName + " for the full list")
			break
		}
		fmt.Fprintf(&b, " [%s:%d %s %s] %s;", v.File, v.Line, v.Check, v.Rule, v.Message)
		shown++
	}
	return b.String()
}

// GetStandardTool is the model-facing definition.
func GetStandardTool() Discovered {
	return Discovered{Entry: Entry{Name: GetStandardToolName, Description: "Check generated code or text against a company standard before delivering it. Pass the profile your instructions name (for example frontend-react) and the files (relative path with the right extension, and content). Returns passed and every violation with file, line, rule and message; fix them and check again. Some tools refuse content that does not pass its enforced profile."},
		Schema: json.RawMessage(`{"type":"object","properties":{"profile":{"type":"string","minLength":1,"maxLength":64},"files":{"type":"array","minItems":1,"maxItems":50,"items":{"type":"object","properties":{"path":{"type":"string","minLength":1,"maxLength":256},"content":{"type":"string","maxLength":131072}},"required":["path","content"],"additionalProperties":false}}},"required":["profile","files"],"additionalProperties":false}`)}
}

func (s *Server) getStandard(w http.ResponseWriter, r *http.Request, subject Subject) error {
	var in StandardRequest
	if e := decode(w, r, &in); e != nil {
		return e
	}
	out, e := s.Core.GetStandard(r.Context(), subject, in)
	if e != nil {
		return e
	}
	send(w, 200, out)
	return nil
}
