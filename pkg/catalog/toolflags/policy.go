// Package toolflags implements provider-neutral, restrictive tool availability.
// It never selects a target, changes arguments or grants execution permission.
package toolflags

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const (
	MaxFlags          = 128
	MaxRules          = 8
	MaxSelectorValues = 32
	MaxPolicyBytes    = 128 << 10
	MaxHistory        = 32
	MaxJournalBytes   = 2 << 20
)

type Policy struct {
	EmergencyDisabled bool   `json:"emergency_disabled"`
	Flags             []Flag `json:"flags"`
}
type Flag struct {
	TenantID          string `json:"tenant_id"`
	ToolID            string `json:"tool_id"`
	Enabled           bool   `json:"enabled"`
	EmergencyDisabled bool   `json:"emergency_disabled"`
	Rules             []Rule `json:"rules"`
}

// Rules are ORed. Within a rule all nonempty selectors and the rollout must
// match. Empty selectors mean any verified value, never an unverified claim.
type Rule struct {
	Environments       []string `json:"environments,omitempty"`
	Versions           []string `json:"versions,omitempty"`
	Agents             []string `json:"agents,omitempty"`
	Actors             []string `json:"actors,omitempty"`
	Sessions           []string `json:"sessions,omitempty"`
	RolloutBasisPoints int      `json:"rollout_basis_points"`
	Seed               string   `json:"seed"`
}

func Validate(p Policy) error {
	raw, _ := json.Marshal(p)
	if len(p.Flags) > MaxFlags || len(raw) > MaxPolicyBytes {
		return fmt.Errorf("flag policy exceeds envelope")
	}
	keys := map[string]bool{}
	for _, f := range p.Flags {
		key := flagKey(f.TenantID, f.ToolID)
		if !orchestrator.ValidText(f.TenantID, 128) || !orchestrator.ValidText(f.ToolID, 128) || keys[key] || len(f.Rules) > MaxRules {
			return fmt.Errorf("invalid or duplicate flag")
		}
		keys[key] = true
		for _, r := range f.Rules {
			if !orchestrator.ValidText(r.Seed, 64) || r.RolloutBasisPoints < 0 || r.RolloutBasisPoints > 10000 {
				return fmt.Errorf("invalid flag rollout")
			}
			for _, values := range [][]string{r.Environments, r.Versions, r.Agents, r.Actors, r.Sessions} {
				if len(values) > MaxSelectorValues {
					return fmt.Errorf("flag selector exceeds envelope")
				}
				seen := map[string]bool{}
				for _, value := range values {
					if !orchestrator.ValidText(value, 128) || seen[value] {
						return fmt.Errorf("invalid flag selector")
					}
					seen[value] = true
				}
			}
		}
	}
	return nil
}
func flagKey(tenant, tool string) string { return tenant + "\x00" + tool }
func selected(values []string, value string) bool {
	return len(values) == 0 || slices.Contains(values, value)
}

// Available returns (managed, allowed). Missing flags preserve legacy tools;
// required_tools in the Core independently makes a missing flag deny by default.
func Available(p Policy, environment string, s orchestrator.Subject, e orchestrator.Entry) (bool, bool) {
	if p.EmergencyDisabled {
		return true, false
	}
	for _, f := range p.Flags {
		if f.TenantID != s.TenantID || f.ToolID != e.ID {
			continue
		}
		if !f.Enabled || f.EmergencyDisabled {
			return true, false
		}
		for _, r := range f.Rules {
			if selected(r.Environments, environment) && selected(r.Versions, e.Version) && selected(r.Agents, s.AgentID) && selected(r.Actors, s.ActorID) && selected(r.Sessions, s.SessionID) && cohort(environment, s.TenantID, e.ID, r.Seed, s.ActorID) < uint64(r.RolloutBasisPoints) {
				return true, true
			}
		}
		return true, false
	}
	return false, true
}

func cohort(values ...string) uint64 {
	// JSON array encoding is unambiguous even when identifiers contain separators.
	raw, _ := json.Marshal(values)
	digest := sha256.Sum256(raw)
	return binary.BigEndian.Uint64(digest[:8]) % 10000
}

// Preserve a disabled tombstone for removed flags, including when rolling back
// to a revision created before that tool existed. Removal never enables legacy.
func retainDisabled(previous, next Policy) Policy {
	keys := map[string]bool{}
	for _, f := range next.Flags {
		keys[flagKey(f.TenantID, f.ToolID)] = true
	}
	for _, f := range previous.Flags {
		if !keys[flagKey(f.TenantID, f.ToolID)] {
			next.Flags = append(next.Flags, Flag{TenantID: f.TenantID, ToolID: f.ToolID})
		}
	}
	return next
}
