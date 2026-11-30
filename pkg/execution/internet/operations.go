package internet

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
	"time"
)

type sourceResult struct {
	SourceID  string `json:"source_id"`
	URL       string `json:"url"`
	Title     string `json:"title"`
	Content   string `json:"content"`
	Truncated bool   `json:"truncated,omitempty"`
}
type response struct {
	TrustLevel  string         `json:"trust_level"`
	RetrievedAt time.Time      `json:"retrieved_at"`
	Sources     []sourceResult `json:"sources"`
	Omitted     int            `json:"omitted_sources,omitempty"`
}

func resultLimits(chain []ScopedPolicy) (int, int) {
	count, bytes := MaxResults, MaxOutputBytes
	for _, scoped := range chain {
		count = min(count, scoped.Policy.ResultLimit)
		bytes = min(bytes, scoped.Policy.OutputBytes)
	}
	return count, bytes
}

func (x *Executor) search(ctx context.Context, chain []ScopedPolicy, raw json.RawMessage) (json.RawMessage, error) {
	var input struct {
		Query string `json:"query"`
	}
	if !decodeArguments(raw, &input) || !permittedQuery(chain, input.Query) {
		return nil, denied("query", "query_denied")
	}
	provider := chain[len(chain)-1].Policy.PreferredProvider
	if !permittedProvider(chain, provider) {
		return nil, denied("provider", "provider_not_authorized")
	}
	// The operation is counted before the first guardrail call, so a
	// rate-limited actor causes no guardrail traffic. Local validation above
	// does not consume the allowance.
	if e := x.reserveRequest(chain); e != nil {
		return nil, e
	}
	if _, e := x.approve(ctx, chain, "query", input.Query, true); e != nil {
		return nil, e
	}
	limit, outputBytes := resultLimits(chain)
	candidates := candidateLimit(limit)
	results, e := x.providers.search(ctx, provider, input.Query, candidates)
	if mayFallback(chain, provider, e) {
		if e = x.reserveRequest(chain); e != nil {
			return nil, e
		}
		results, e = x.providers.search(ctx, "brave", input.Query, candidates)
	}
	if e != nil {
		return nil, e
	}
	return boundedResponse(x.collectSources(ctx, chain, results, limit), outputBytes), nil
}

// candidateLimit asks the provider for a bounded multiple of the result limit,
// so candidates removed by domain or guardrail filtering do not consume the
// slots of approved results.
func candidateLimit(limit int) int {
	return min(MaxCandidates, limit*CandidateFactor)
}

// collectSources approves candidates in provider order until limit sources are
// accepted. Rejected candidates processed before that point are counted as
// omitted; candidates after it are not inspected.
func (x *Executor) collectSources(ctx context.Context, chain []ScopedPolicy, results []providerResult, limit int) response {
	out := response{TrustLevel: "untrusted", RetrievedAt: x.clock().UTC(), Sources: []sourceResult{}}
	fingerprint := policyFingerprint(chain, x.filter)
	for _, result := range results {
		if len(out.Sources) == limit {
			break
		}
		source, e := x.searchSource(ctx, chain, fingerprint, result)
		if e != nil {
			out.Omitted++
			continue
		}
		out.Sources = append(out.Sources, source)
	}
	return out
}

func mayFallback(chain []ScopedPolicy, provider string, e error) bool {
	var failure *Failure
	if provider != "searxng" || !errors.As(e, &failure) || !failure.Retryable || !permittedProvider(chain, "brave") {
		return false
	}
	for _, scoped := range chain {
		if !scoped.Policy.BraveFallback {
			return false
		}
	}
	return true
}

func (x *Executor) searchSource(ctx context.Context, chain []ScopedPolicy, fingerprint []byte, result providerResult) (sourceResult, error) {
	target, e := PublicURL(result.URL)
	if e != nil || !permittedURL(chain, target, x.config.ProtectedDomains, x.filter) {
		return sourceResult{}, denied(stageSource, "destination_denied")
	}
	title := protection.Mask(boundedText(cleanText(result.Title), MaxTitleBytes), nil)
	text := protection.Mask(boundedText(cleanText(result.Snippet), MaxExcerptBytes), nil)
	if _, e = x.approve(ctx, chain, "search_result", target.String()+"\n"+title+"\n"+text, false); e != nil {
		return sourceResult{}, e
	}
	return sourceResult{SourceID: signReference(x.key, target.String(), fingerprint, x.clock()), URL: target.String(), Title: title, Content: text}, nil
}

type readArguments struct {
	SourceID string `json:"source_id"`
	Focus    string `json:"focus"`
}

func (x *Executor) read(ctx context.Context, chain []ScopedPolicy, raw json.RawMessage) (json.RawMessage, bool, error) {
	var input readArguments
	if !decodeArguments(raw, &input) || len(input.Focus) > MaxQueryBytes {
		return nil, false, denied(stageSource, "read_arguments_denied")
	}
	destination, fingerprint, e := x.authorizeRead(ctx, chain, input.SourceID)
	if e != nil {
		return nil, false, e
	}
	key := cacheKey(x.key, fingerprint, destination)
	eligible := cacheAllowed(chain)
	doc, hit, e := x.loadDocument(ctx, key, destination, eligible)
	if e != nil {
		return nil, false, e
	}
	decision, e := x.approve(ctx, chain, "page", doc.Title+"\n"+doc.Text, false)
	if e != nil {
		x.cache.delete(key)
		return nil, hit, e
	}
	if !decision.PublicData {
		x.cache.delete(key)
	}
	if eligible && decision.PublicData && !hit && protection.Mask(doc.Text, nil) == doc.Text && protection.Mask(doc.Title, nil) == doc.Title {
		x.cache.put(key, doc, x.clock())
	}
	_, limit := resultLimits(chain)
	source := sourceResult{SourceID: input.SourceID, URL: destination, Title: protection.Mask(doc.Title, nil), Content: protection.Mask(focusedExcerpt(doc.Text, input.Focus, MaxExcerptBytes), nil), Truncated: doc.Truncated || len(doc.Text) > MaxExcerptBytes}
	return boundedResponse(response{TrustLevel: "untrusted", RetrievedAt: x.clock().UTC(), Sources: []sourceResult{source}}, limit), hit, nil
}

// authorizeRead verifies the signed source reference against the current
// policy chain, counts the read against the actor's allowance (cache hits
// included) before the first guardrail call, and returns the approved
// destination and policy fingerprint.
func (x *Executor) authorizeRead(ctx context.Context, chain []ScopedPolicy, sourceID string) (string, []byte, error) {
	for _, scoped := range chain {
		if !scoped.Policy.FetchEnabled {
			return "", nil, denied(stageSource, "fetch_disabled")
		}
	}
	fingerprint := policyFingerprint(chain, x.filter)
	destination, e := verifyReference(x.key, sourceID, fingerprint, x.clock())
	if e != nil {
		return "", nil, e
	}
	target, e := PublicURL(destination)
	if e != nil || !permittedURL(chain, target, x.config.ProtectedDomains, x.filter) {
		return "", nil, denied(stageSource, "destination_denied")
	}
	if e = x.reserveRequest(chain); e != nil {
		return "", nil, e
	}
	if _, e = x.approve(ctx, chain, "fetch_destination", destination, true); e != nil {
		return "", nil, e
	}
	return destination, fingerprint, nil
}

// loadDocument returns a cached document only when every policy permits the
// public cache; otherwise it fetches it. authorizeRead already counted the
// operation.
func (x *Executor) loadDocument(ctx context.Context, key, destination string, eligible bool) (document, bool, error) {
	doc, hit := x.cache.get(key, x.clock())
	if eligible && hit {
		return doc, true, nil
	}
	doc, e := x.fetcher.fetch(ctx, destination)
	if e != nil {
		return document{}, false, e
	}
	return doc, false, nil
}

func cacheAllowed(chain []ScopedPolicy) bool {
	for _, scoped := range chain {
		if !scoped.Policy.PublicCache {
			return false
		}
	}
	return true
}

func boundedResponse(out response, maximum int) json.RawMessage {
	for {
		encoded, _ := json.Marshal(out)
		if len(encoded) <= maximum {
			return encoded
		}
		// Drop a complete source rather than returning broken JSON or a partial signature.
		out.Sources = out.Sources[:len(out.Sources)-1]
		out.Omitted++
	}
}

// Failure stage of source errors.
const (
	stageSource = "source"
)
