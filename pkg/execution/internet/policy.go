package internet

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
	"net/url"
	"slices"
	"strings"
)

const (
	MaxPolicies      = orchestrator.MaxTaskDepth + 1
	MaxPolicyDomains = 64
	MaxPolicyTerms   = 128
	MaxCategories    = 16
	MaxQueryBytes    = 1024
	MaxResults       = 5
	// MaxCandidates bounds provider results requested per search; filtering
	// then keeps at most the policy result limit (never above MaxResults).
	MaxCandidates   = 20
	CandidateFactor = 4
	MaxExcerptBytes = 2048
	MaxOutputBytes  = 16 << 10
)

// Policy is resolved by the private platform, not accepted in model arguments.
// Every profile in a verified delegation chain must allow the operation.
type Policy struct {
	ID                 string   `json:"id"`
	Revision           string   `json:"revision"`
	Enabled            bool     `json:"enabled"`
	ExternalQueries    bool     `json:"external_queries"`
	AllowedProviders   []string `json:"allowed_providers"`
	PreferredProvider  string   `json:"preferred_provider"`
	BraveFallback      bool     `json:"brave_fallback"`
	FetchEnabled       bool     `json:"fetch_enabled"`
	PublicInternet     bool     `json:"public_internet"`
	AllowedDomains     []string `json:"allowed_domains"`
	DeniedDomains      []string `json:"denied_domains"`
	BlockedTerms       []string `json:"blocked_terms"`
	BlockedCategories  []string `json:"blocked_categories"`
	AllowedTopics      []string `json:"allowed_topics"`
	ResultLimit        int      `json:"result_limit"`
	OutputBytes        int      `json:"output_bytes"`
	RequestsPerMinute  int      `json:"requests_per_minute"`
	PublicCache        bool     `json:"public_cache"`
	UseDomainBlocklist bool     `json:"use_domain_blocklist"`
}

type ScopedPolicy struct {
	Subject orchestrator.Subject `json:"subject"`
	Policy  Policy               `json:"policy"`
}

type Decision struct {
	Allowed                    bool `json:"allowed"`
	PublicData                 bool `json:"public_data"`
	ExternalDisclosureApproved bool `json:"external_disclosure_approved"`
}

type PolicySource interface {
	ResolveInternetPolicy(context.Context, orchestrator.Subject) ([]ScopedPolicy, error)
}
type Guardrail interface {
	CheckInternetContent(context.Context, []ScopedPolicy, string, string) (Decision, error)
}

type DomainFilter interface {
	Blocked(string) bool
	Revision() string
	Ready() bool
}

func validatePolicyChain(chain []ScopedPolicy, subject orchestrator.Subject) error {
	if len(chain) == 0 || len(chain) > MaxPolicies || chain[len(chain)-1].Subject != subject {
		return fmt.Errorf("verified Internet policy chain unavailable")
	}
	for _, scoped := range chain {
		s := scoped.Subject
		if !s.Valid() || s.TenantID != subject.TenantID || s.ActorID != subject.ActorID || s.SessionID != subject.SessionID || validatePolicy(scoped.Policy) != nil {
			return fmt.Errorf("invalid Internet policy scope")
		}
	}
	return nil
}

func validatePolicy(p Policy) error {
	if !orchestrator.ValidText(p.ID, 128) || !orchestrator.ValidText(p.Revision, 64) || !p.Enabled || p.ResultLimit < 1 || p.ResultLimit > MaxResults || p.OutputBytes < 4096 || p.OutputBytes > MaxOutputBytes || p.RequestsPerMinute < 1 || p.RequestsPerMinute > 60 {
		return fmt.Errorf("Internet policy envelope exceeded")
	}
	if len(p.AllowedProviders) == 0 || len(p.AllowedProviders) > 2 || !slices.Contains(p.AllowedProviders, p.PreferredProvider) {
		return fmt.Errorf("Internet provider not authorized")
	}
	for _, provider := range p.AllowedProviders {
		if provider != "searxng" && provider != "brave" {
			return fmt.Errorf("unsupported Internet provider")
		}
	}
	if !validDomains(p.AllowedDomains) || !validDomains(p.DeniedDomains) || !boundedTerms(p.BlockedTerms, MaxPolicyTerms) || !boundedTerms(p.BlockedCategories, MaxCategories) || !boundedTerms(p.AllowedTopics, MaxCategories) {
		return fmt.Errorf("Internet filtering policy exceeded")
	}
	if !p.PublicInternet && len(p.AllowedDomains) == 0 {
		return fmt.Errorf("approved sites required")
	}
	return nil
}

func validDomains(domains []string) bool {
	if len(domains) > MaxPolicyDomains {
		return false
	}
	for _, domain := range domains {
		if domain != strings.ToLower(domain) || !validateHostname(domain) {
			return false
		}
	}
	return true
}

func boundedTerms(terms []string, maximum int) bool {
	if len(terms) > maximum {
		return false
	}
	for _, term := range terms {
		if !orchestrator.ValidText(strings.TrimSpace(term), 128) {
			return false
		}
	}
	return true
}

func permittedProvider(chain []ScopedPolicy, provider string) bool {
	for _, scoped := range chain {
		if !scoped.Policy.ExternalQueries || !slices.Contains(scoped.Policy.AllowedProviders, provider) {
			return false
		}
	}
	return true
}

func permittedURL(chain []ScopedPolicy, target *url.URL, protected []string, filter DomainFilter) bool {
	host := target.Hostname()
	if matchesAnyDomain(host, protected) || (requiresBlocklist(chain) && (filter == nil || !filter.Ready() || filter.Blocked(host))) {
		return false
	}
	for _, scoped := range chain {
		p := scoped.Policy
		if matchesAnyDomain(host, p.DeniedDomains) {
			return false
		}
		if len(p.AllowedDomains) > 0 {
			if !matchesAnyDomain(host, p.AllowedDomains) {
				return false
			}
		} else if !p.PublicInternet {
			return false
		}
	}
	return true
}

func requiresBlocklist(chain []ScopedPolicy) bool {
	for _, scoped := range chain {
		if scoped.Policy.UseDomainBlocklist {
			return true
		}
	}
	return false
}

func matchesAnyDomain(host string, domains []string) bool {
	for _, domain := range domains {
		if domainMatches(host, domain) {
			return true
		}
	}
	return false
}

func permittedQuery(chain []ScopedPolicy, query string) bool {
	if !orchestrator.ValidText(strings.TrimSpace(query), MaxQueryBytes) || strings.ContainsAny(query, "\r\n") || protection.Mask(query, nil) != query {
		return false
	}
	lower := strings.ToLower(query)
	for _, scoped := range chain {
		for _, term := range scoped.Policy.BlockedTerms {
			if strings.Contains(lower, strings.ToLower(term)) {
				return false
			}
		}
	}
	return true
}

func policyFingerprint(chain []ScopedPolicy, filter DomainFilter) []byte {
	version := ""
	if filter != nil {
		version = filter.Revision()
	}
	encoded, _ := json.Marshal(struct {
		Policies         []ScopedPolicy
		DomainRevision   string
		ExtractorVersion string
	}{chain, version, "plain-text-v1"})
	return encoded
}
