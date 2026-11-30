// Package standard is the GetStandard engine: operator-defined conformance
// profiles, the files a check receives, the content an enforced profile reads
// from a guarded tool call, and the client of the isolated validator service
// that runs the deterministic checks (linters, formatters, pattern rules).
package standard

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// Checks the validator image provides. A profile picks some of them; their
// rules are the profile's files in the validator, never model input.
var Checks = []string{"eslint", "prettier", "html-validate", "stylelint", "semgrep"}

// Modes of a profile.
const (
	ModeAdvise  = "advise"
	ModeEnforce = "enforce"

	maxProfiles = 32
	maxGuards   = 64
)

var profileName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,63}$`)

// Config is the `standards` block (tool-api mode).
type Config struct {
	ValidatorURL     string             `json:"validator_url"`
	ServiceTokenFile string             `json:"service_token_file"`
	Profiles         map[string]Profile `json:"profiles"`
}

// Profile is one standard: the checks it runs, who may use it, and in enforce
// mode the tools whose content it guards.
type Profile struct {
	Description string   `json:"description,omitempty"`
	Checks      []string `json:"checks"`
	Mode        string   `json:"mode,omitempty"`
	Agents      []string `json:"agents,omitempty"`
	Enforce     []Guard  `json:"enforce,omitempty"`
}

// Guard names a tool whose arguments carry generated content, and where:
// either one file (PathPointer and ContentPointer) or a list of files
// (FilesPointer to an array of {path, content}). Pointers are RFC 6901.
type Guard struct {
	ToolID         string `json:"tool_id"`
	PathPointer    string `json:"path_pointer,omitempty"`
	ContentPointer string `json:"content_pointer,omitempty"`
	FilesPointer   string `json:"files_pointer,omitempty"`
}

func validPointer(p string) bool {
	return p != "" && strings.HasPrefix(p, "/") && len(p) <= 256 && !strings.ContainsAny(p, "\x00")
}

func (g Guard) valid() bool {
	single := validPointer(g.PathPointer) && validPointer(g.ContentPointer) && g.FilesPointer == ""
	list := validPointer(g.FilesPointer) && g.PathPointer == "" && g.ContentPointer == ""
	return orchestrator.ValidText(g.ToolID, orchestrator.MaxIdentifierBytes) && (single || list)
}

// Validate checks the block and returns which profile guards each tool.
func (c Config) Validate() (map[string]string, error) {
	u, e := url.Parse(c.ValidatorURL)
	if e != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("standards.validator_url must be an http(s) URL without credentials, query or fragment")
	}
	if c.ServiceTokenFile == "" {
		return nil, fmt.Errorf("standards.service_token_file is required")
	}
	if len(c.Profiles) == 0 || len(c.Profiles) > maxProfiles {
		return nil, fmt.Errorf("standards.profiles needs 1 to %d profiles", maxProfiles)
	}
	guarded := map[string]string{}
	for name, p := range c.Profiles {
		if e = p.validate(name, guarded); e != nil {
			return nil, e
		}
	}
	return guarded, nil
}

func (p Profile) validate(name string, guarded map[string]string) error {
	if !profileName.MatchString(name) {
		return fmt.Errorf("standards: profile names are lowercase letters, digits and dashes (%q)", name)
	}
	if p.Mode != "" && p.Mode != ModeAdvise && p.Mode != ModeEnforce {
		return fmt.Errorf("standards.profiles.%s.mode must be advise or enforce", name)
	}
	if e := p.validateChecks(name); e != nil {
		return e
	}
	if e := p.validateAgents(name); e != nil {
		return e
	}
	return p.validateGuards(name, guarded)
}

func (p Profile) validateChecks(name string) error {
	if len(p.Checks) == 0 || len(p.Checks) > len(Checks) {
		return fmt.Errorf("standards.profiles.%s.checks needs 1 to %d of %s", name, len(Checks), strings.Join(Checks, ", "))
	}
	for i, check := range p.Checks {
		if !slices.Contains(Checks, check) || slices.Contains(p.Checks[:i], check) {
			return fmt.Errorf("standards.profiles.%s.checks has an unknown or repeated check %q", name, check)
		}
	}
	return nil
}

func (p Profile) validateAgents(name string) error {
	if len(p.Agents) > orchestrator.MaxScheduleAgents {
		return fmt.Errorf("standards.profiles.%s.agents is limited to %d", name, orchestrator.MaxScheduleAgents)
	}
	for _, agent := range p.Agents {
		if !orchestrator.ValidText(agent, orchestrator.MaxIdentifierBytes) {
			return fmt.Errorf("standards.profiles.%s.agents has an invalid agent", name)
		}
	}
	return nil
}

func (p Profile) validateGuards(name string, guarded map[string]string) error {
	if len(p.Enforce) > 0 && p.Mode != ModeEnforce {
		return fmt.Errorf("standards.profiles.%s.enforce needs mode enforce", name)
	}
	if len(p.Enforce) > maxGuards {
		return fmt.Errorf("standards.profiles.%s.enforce is limited to %d tools", name, maxGuards)
	}
	for _, g := range p.Enforce {
		if !g.valid() {
			return fmt.Errorf("standards.profiles.%s.enforce needs tool_id and path_pointer with content_pointer, or files_pointer", name)
		}
		if other, taken := guarded[g.ToolID]; taken {
			return fmt.Errorf("standards: tool %q is guarded by profiles %s and %s", g.ToolID, other, name)
		}
		guarded[g.ToolID] = name
	}
	return nil
}
