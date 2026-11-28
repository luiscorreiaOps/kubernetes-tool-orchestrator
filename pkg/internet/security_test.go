package internet

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, errors.New("private read error") }

type timeoutError struct{}

func (timeoutError) Error() string   { return "timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestBoundedExtractionDiscardsActiveAndHiddenMarkup(t *testing.T) {
	doc, e := extractHTML(strings.NewReader(`<title>Title</title><body>fallback<nav>navigation</nav><main><p>Visible</p><p hidden>secret</p><span aria-hidden="true">hidden</span><div style="display: none">hidden</div><script>execute()</script><img src="https://private"><p>Relevant &amp; useful</p></main></body>`))
	if e != nil || doc.Title != "Title" || strings.Contains(doc.Text, "hidden") || strings.Contains(doc.Text, "secret") || strings.Contains(doc.Text, "execute") || strings.Contains(doc.Text, "fallback") || !strings.Contains(doc.Text, "Relevant & useful") {
		t.Fatal(doc, e)
	}
	attributes := ""
	for index := range MaxHTMLAttributes + 1 {
		attributes += fmt.Sprintf("a%d='b' ", index)
	}
	for index, body := range []string{strings.Repeat("<div>", MaxHTMLDepth+1), "<p " + attributes + ">", strings.Repeat("x", 65537), "<!--" + strings.Repeat("x", MaxPageBytes) + "-->"} {
		if _, e := extractHTML(strings.NewReader(body)); e == nil {
			t.Fatal("parser budget bypass", index)
		}
	}
	if _, e := extractHTML(brokenReader{}); e == nil {
		t.Fatal("read error ignored")
	}
	doc, e = extractHTML(strings.NewReader("outside<body>fallback</body>"))
	if e != nil || !strings.Contains(doc.Text, "fallback") {
		t.Fatal(doc, e)
	}
}

func TestTextHelpersSanitizeSplitAndBoundPlainText(t *testing.T) {
	if cleanText("hello\x00\u200b\nworld") != "hello world" {
		t.Fatal("control sanitization")
	}
	if boundedText("éé", 3) != "é" {
		t.Fatal("UTF-8 split")
	}
	if focusedExcerpt("noise\nKubernetes relevant\nend", "Kubernetes", 20) != "Kubernetes relevant\n" {
		t.Fatal("focus")
	}
	if _, e := readPlain(brokenReader{}); e == nil {
		t.Fatal("plain read error")
	}
	if doc, e := readPlain(strings.NewReader(strings.Repeat("x", MaxCleanTextBytes+1))); e != nil || !doc.Truncated {
		t.Fatal(doc, e)
	}
}

func TestFetchRejectsRedirectsTypesCompressionAndParserBudgets(t *testing.T) {
	for _, mutate := range []func(*http.Response){
		func(r *http.Response) { r.StatusCode = 302; r.Header.Set("Location", "http://169.254.169.254") },
		func(r *http.Response) { r.Header.Set("Content-Encoding", "gzip") },
		func(r *http.Response) { r.Header.Set("Content-Type", "application/octet-stream") },
		func(r *http.Response) { r.Header.Set("Content-Type", "text/html; charset=iso-8859-1") },
		func(r *http.Response) {
			r.Body = io.NopCloser(strings.NewReader(strings.Repeat("<div>", MaxHTMLDepth+1)))
		},
	} {
		f := &fetcher{client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Transport: roundTrip(func(*http.Request) (*http.Response, error) {
			response := siteResponse("hello", "text/html")
			mutate(response)
			return response, nil
		})}}
		if _, e := f.fetch(t.Context(), "https://example.com"); e == nil {
			t.Fatal("unsafe response accepted")
		}
	}
	f := &fetcher{client: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { return siteResponse("plain text", "text/plain"), nil })}}
	if doc, e := f.fetch(t.Context(), "https://example.com"); e != nil || doc.Text != "plain text" {
		t.Fatal(doc, e)
	}
	if _, e := f.fetch(t.Context(), "http://localhost"); e == nil {
		t.Fatal("unsafe URL")
	}
	f.client.Transport = roundTrip(func(*http.Request) (*http.Response, error) { return nil, errors.New("private connection error") })
	if _, e := f.fetch(t.Context(), "https://example.com"); e == nil || strings.Contains(e.Error(), "private") {
		t.Fatal(e)
	}
	for _, e := range []error{denied("network", "private"), &net.DNSError{Err: "DNS details"}, &tls.CertificateVerificationError{Err: errors.New("TLS details")}, x509.UnknownAuthorityError{}, context.DeadlineExceeded, context.Canceled, timeoutError{}, errors.New("connection details")} {
		if failure := connectionFailure(e); failure == nil || strings.Contains(failure.Error(), "details") {
			t.Fatal(failure)
		}
	}
}

func TestDomainListIntegrityLimitsAndSubdomainMatching(t *testing.T) {
	data := "# MIT source fixture\n0.0.0.0 blocked.example.com\n127.0.0.1 localhost\nother.example.com # comment\n"
	path := filepath.Join(t.TempDir(), "hosts")
	if e := os.WriteFile(path, []byte(data), 0600); e != nil {
		t.Fatal(e)
	}
	sum := sha256.Sum256([]byte(data))
	digest := hex.EncodeToString(sum[:])
	list, e := LoadDomainList(path, digest)
	if e != nil || !list.Ready() || list.Revision() != digest || !list.Blocked("sub.blocked.example.com") || list.Blocked("notblocked.example.com") {
		t.Fatal(e)
	}
	if e = list.addLine("unreachable_name.example.com"); e != nil || list.IgnoredRecords() != 1 {
		t.Fatal("unreachable feed record", e)
	}
	if _, e = LoadDomainList(path, strings.Repeat("0", 64)); e == nil {
		t.Fatal("digest mismatch")
	}
	if _, e = LoadDomainList(path+"-missing", digest); e == nil {
		t.Fatal("missing list")
	}
	for _, body := range []string{"# empty\n", strings.Repeat("x", 5000), strings.Repeat("x", MaxDomainListBytes+1), "0.0.0.0\n", "https://bad.example.com\n", strings.Repeat("x.example.com ", 17)} {
		if e = os.WriteFile(path, []byte(body), 0600); e != nil {
			t.Fatal(e)
		}
		sum = sha256.Sum256([]byte(body))
		if _, e = LoadDomainList(path, hex.EncodeToString(sum[:])); e == nil {
			t.Fatal("invalid list accepted")
		}
	}
	full := &DomainList{domains: map[string]struct{}{}}
	for i := range MaxBlockedDomains {
		full.domains[fmt.Sprintf("d%d.example.com", i)] = struct{}{}
	}
	if e = full.addLine("extra.example.com"); e == nil {
		t.Fatal("domain capacity")
	}
}

func TestCacheHasFiniteCountBytesExpiryAndShutdown(t *testing.T) {
	cache := newPageCache()
	now := time.Now()
	if _, hit := cache.get("missing", now); hit {
		t.Fatal("false hit")
	}
	cache.put("too-large", document{Text: strings.Repeat("x", MaxCacheBytes+1)}, now)
	if len(cache.entries) != 0 {
		t.Fatal("oversize cache")
	}
	cache.put("one", document{Text: "old"}, now)
	cache.put("one", document{Text: "new"}, now)
	if doc, hit := cache.get("one", now); !hit || doc.Text != "new" {
		t.Fatal(doc, hit)
	}
	for i := range MaxCacheEntries + 1 {
		cache.put(fmt.Sprint(i), document{Text: "value"}, now)
	}
	if len(cache.entries) != MaxCacheEntries || cache.bytes > MaxCacheBytes {
		t.Fatal("count budget")
	}
	cache.put("large-a", document{Text: strings.Repeat("x", MaxCacheBytes/2)}, now)
	cache.put("large-b", document{Text: strings.Repeat("x", MaxCacheBytes/2)}, now)
	if cache.bytes > MaxCacheBytes {
		t.Fatal("byte budget")
	}
	if _, hit := cache.get("large-b", now.Add(31*time.Second)); hit {
		t.Fatal("expired cache")
	}
	cache.put("idle", document{Text: "data"}, now.Add(-31*time.Second))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { cache.run(ctx.Done(), func(time.Time) {}); close(done) }()
	waitForEmptyCache(t, cache)
	cancel()
	<-done
	if len(cache.entries) != 0 {
		t.Fatal("shutdown retention")
	}
	if cacheKey([]byte("key"), []byte("scope"), "URL") == cacheKey([]byte("key"), []byte("other"), "URL") {
		t.Fatal("scope collision")
	}
}

// waitForEmptyCache waits up to two seconds for background maintenance to
// expire every idle entry.
func waitForEmptyCache(t *testing.T, cache *pageCache) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		cache.mu.Lock()
		length := len(cache.entries)
		cache.mu.Unlock()
		if length == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("idle expiration failed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPolicyValidationRejectsInvalidPoliciesAndChains(t *testing.T) {
	p := testPolicy()
	s := testSubject()
	chain := []ScopedPolicy{{s, p}}
	for _, mutate := range []func(*Policy){func(p *Policy) { p.Enabled = false }, func(p *Policy) { p.AllowedProviders = nil }, func(p *Policy) { p.AllowedProviders = []string{"unknown"}; p.PreferredProvider = "unknown" }, func(p *Policy) { p.AllowedDomains = []string{"UPPER.example"} }, func(p *Policy) { p.BlockedTerms = []string{""} }, func(p *Policy) { p.PublicInternet = false; p.AllowedDomains = nil }} {
		changed := p
		mutate(&changed)
		if validatePolicy(changed) == nil {
			t.Fatal("invalid policy")
		}
	}
	if validatePolicyChain(nil, s) == nil || validatePolicyChain(chain, orchestrator.Subject{}) == nil {
		t.Fatal("invalid chain")
	}
	foreign := s
	foreign.TenantID = "foreign"
	if validatePolicyChain([]ScopedPolicy{{foreign, p}, {s, p}}, s) == nil {
		t.Fatal("foreign ancestor")
	}
	if validDomains(make([]string, MaxPolicyDomains+1)) || boundedTerms(make([]string, MaxPolicyTerms+1), MaxPolicyTerms) {
		t.Fatal("list envelope")
	}
}

func TestUserPoliciesNarrowAncestorsAndFailClosed(t *testing.T) {
	chain := []ScopedPolicy{{testSubject(), testPolicy()}}
	target, _ := PublicURL("https://example.com")
	if permittedURL(chain, target, []string{"example.com"}, nil) {
		t.Fatal("protected domain")
	}
	chain[0].Policy.DeniedDomains = []string{"example.com"}
	if permittedURL(chain, target, nil, nil) {
		t.Fatal("denied domain")
	}
	chain[0].Policy.DeniedDomains = nil
	chain[0].Policy.AllowedDomains = []string{"other.example.com"}
	if permittedURL(chain, target, nil, nil) {
		t.Fatal("unapproved domain")
	}
	chain[0].Policy.AllowedDomains = nil
	if permittedURL(chain, target, nil, nil) {
		t.Fatal("closed internet")
	}
	chain[0].Policy.PublicInternet = true
	if !permittedURL(chain, target, nil, nil) {
		t.Fatal("public profile")
	}
	chain[0].Policy.BlockedTerms = []string{"forbidden"}
	if permittedQuery(chain, "forbidden content") {
		t.Fatal("blocked term")
	}
	chain[0].Policy.ExternalQueries = false
	if permittedProvider(chain, "searxng") {
		t.Fatal("egress policy")
	}
	chain[0].Policy.PublicCache = false
	if cacheAllowed(chain) {
		t.Fatal("cache policy")
	}
	filter := &DomainList{domains: map[string]struct{}{"example.com": {}}, revision: "v1"}
	chain[0].Policy.UseDomainBlocklist = true
	if permittedURL(chain, target, nil, filter) {
		t.Fatal("blocked domain")
	}
	if len(policyFingerprint(chain, filter)) == 0 {
		t.Fatal("fingerprint")
	}
	if mayFallback(chain, "searxng", unavailable("provider", "outage")) {
		t.Fatal("unapproved fallback")
	}
}

func TestExtractionDiscardsRawFallbackScriptsHiddenTitlesAndWhitespaceStyles(t *testing.T) {
	for _, body := range []string{
		`<body><noembed><script>execute()</script>secret</noembed><p>Visible</p></body>`,
		`<body><noframes><script>execute()</script>secret</noframes><p>Visible</p></body>`,
		"<body><div style=\"display:\tnone\">secret</div><span style=\"visibility:\nhidden\">secret</span><p>Visible</p></body>",
		`<body><svg><title>secret</title></svg><template><title>secret</title></template><p>Visible</p></body>`,
	} {
		doc, e := extractHTML(strings.NewReader(body))
		if e != nil || doc.Text != "Visible" || doc.Title != "" {
			t.Fatalf("hidden or executable content retained: %q %q %v", doc.Title, doc.Text, e)
		}
	}
}
