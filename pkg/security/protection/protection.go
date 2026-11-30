// Package protection applies conservative, deterministic output redaction.
// It is defense in depth, not an identity/tenant authorization mechanism.
package protection

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
	// RE2 syntax and leftmost-first semantics, like the standard library, with
	// RE2's DFA engine: redaction of large results scans megabytes per call.
	regexp "github.com/wasilibs/go-re2"
)

const Redacted = "[REDACTED]"
const MaxDocumentBytes = 64 << 10
const maxDepth = 32

var quotedSensitive = regexp.MustCompile(`(?i)("(?:password|passwd|secret|token|access_token|refresh_token|authorization|api[_-]?key|client_secret|private_key|cpf|cnpj|ssn|passport|email|phone|credit_card|card_number|bank_account|iban|full[_-]?name|address|birth_date)"\s*:\s*)"(?:\\.|[^"\\])*"`)

type pattern struct {
	*regexp.Regexp
	category Reveal // 0: a credential, never revealed
	// valid, when set, filters matches: a bare digit run that only looks
	// like a document or card (a timestamp, an order ID) is left alone.
	valid func(string) bool
}

var patterns = []pattern{
	{regexp.MustCompile(`\b(?:AKIA|ASIA)[A-Z0-9]{16}\b`), 0, nil},
	{regexp.MustCompile(`(?i)(?:password|passwd|secret|token|api[_-]?key|aws_secret_access_key|client_secret|accountkey)\s*[:=]\s*[^\s,;]+`), 0, nil},
	{regexp.MustCompile(`(?i)bearer\s+[^\s"]+`), 0, nil},
	{regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`), 0, nil},
	{regexp.MustCompile(`-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*?-----END [^-]*PRIVATE KEY-----`), 0, nil},
	{regexp.MustCompile(`\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b`), RevealEmail, nil},
	{regexp.MustCompile(`\b\d{3}\.?\d{3}\.?\d{3}-?\d{2}\b`), RevealNationalID, formattedOr(validCPF)},
	{regexp.MustCompile(`\b\d{2}\.?\d{3}\.?\d{3}/?\d{4}-?\d{2}\b`), RevealNationalID, formattedOr(validCNPJ)},
	{regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`), RevealNationalID, nil},
	{regexp.MustCompile(`\b(?:\d[ -]?){12,18}\d\b`), RevealPayment, validCard},
	{regexp.MustCompile(`\+[1-9]\d{0,2}[ ()-]*\d(?:[ ()-]*\d){6,13}\b`), RevealPhone, nil},
}

func (p pattern) hidden(r Reveal) bool { return p.category == 0 || r&p.category == 0 }

func (p pattern) replace(match string) string {
	if p.valid != nil && !p.valid(match) {
		return match
	}
	return Redacted
}

// quotedKeyHidden reports whether a quotedSensitive match, which starts with
// the quoted field name, is masked under r.
func quotedKeyHidden(match string, r Reveal) bool {
	return hiddenKey(match[1:1+strings.IndexByte(match[1:], '"')], r)
}

// sensitive maps field names to their category; 0 is a credential, which is
// never revealed.
var sensitive = map[string]Reveal{"password": 0, "passwd": 0, "secret": 0, "token": 0, "access_token": 0, "refresh_token": 0, "authorization": 0, "api_key": 0, "client_secret": 0, "private_key": 0, "cpf": RevealNationalID, "cnpj": RevealNationalID, "ssn": RevealNationalID, "passport": RevealNationalID, "email": RevealEmail, "phone": RevealPhone, "credit_card": RevealPayment, "card_number": RevealPayment, "bank_account": RevealPayment, "iban": RevealPayment, "full_name": RevealName, "fullname": RevealName, "address": RevealAddress, "birth_date": RevealBirthDate}

func Mask(value string, literals []string) string { return mask(value, literals, 0) }

func mask(value string, literals []string, r Reveal) string {
	for _, secret := range literals {
		if secret != "" {
			value = strings.ReplaceAll(value, secret, Redacted)
		}
	}
	for _, pattern := range patterns {
		if pattern.hidden(r) {
			value = pattern.ReplaceAllStringFunc(value, pattern.replace)
		}
	}
	return quotedSensitive.ReplaceAllStringFunc(value, func(match string) string {
		if !quotedKeyHidden(match, r) {
			return match
		}
		return quotedSensitive.FindStringSubmatch(match)[1] + `"` + Redacted + `"`
	})
}
func walk(value any, literals []string, depth int, r Reveal) any {
	if depth > maxDepth {
		return Redacted
	}
	switch node := value.(type) {
	case map[string]any:
		protected := make(map[string]any, len(node))
		for key, item := range node {
			maskedKey := mask(key, literals, r)
			if hiddenKey(key, r) {
				protected[maskedKey] = Redacted
			} else {
				protected[maskedKey] = walk(item, literals, depth+1, r)
			}
		}
		return protected
	case []any:
		for i, item := range node {
			node[i] = walk(item, literals, depth+1, r)
		}
		return node
	case string:
		return protectText(node, literals, depth, r)
	case json.Number:
		// A number is masked when its digits are a document or card number,
		// as the text patterns of large results already do.
		if mask(string(node), literals, r) != string(node) {
			return Redacted
		}
		return value
	default:
		return value
	}
}

func decode(raw []byte) (any, error) {
	return jsonlimit.Decode(raw, jsonlimit.Limits{Bytes: MaxDocumentBytes, Depth: maxDepth, Nodes: 4096, Collection: 512, NumberBytes: 128, Exponent: 1024})
}

func protectText(value string, literals []string, depth int, r Reveal) string {
	trimmed := strings.TrimSpace(value)
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		if nested, e := decode([]byte(value)); e == nil {
			encoded, _ := json.Marshal(walk(nested, literals, depth+1, r))
			return string(encoded)
		}
	}
	return mask(value, literals, r)
}

func Text(value string, literals []string) string {
	if len(value) > MaxDocumentBytes {
		return Redacted
	}
	return protectText(value, literals, 0, 0)
}

func JSON(raw json.RawMessage, literals []string) (json.RawMessage, error) {
	return JSONReveal(raw, literals, 0)
}

// JSONReveal is JSON with the personal-data categories in r left unmasked.
func JSONReveal(raw json.RawMessage, literals []string, r Reveal) (json.RawMessage, error) {
	if len(raw) > MaxDocumentBytes {
		return nil, fmt.Errorf("protected result exceeds envelope")
	}
	value, e := decode(raw)
	if e != nil {
		return nil, e
	}
	return json.Marshal(walk(value, literals, 0, r))
}

// Span is a byte range of value that Mask would redact, with its replacement.
type Span struct {
	Start, End  int
	Replacement string
}

// Spans reports, in order and without overlap, every range Mask redacts in
// value. Callers that process a long text in windows use it to redact matches
// that cross a window boundary exactly once.
func Spans(value string, literals []string) []Span { return SpansReveal(value, literals, 0) }

// SpansReveal is Spans with the personal-data categories in r left unmasked.
func SpansReveal(value string, literals []string, r Reveal) []Span {
	var spans []Span
	for _, secret := range literals {
		for offset := 0; secret != ""; {
			index := strings.Index(value[offset:], secret)
			if index < 0 {
				break
			}
			spans = append(spans, Span{offset + index, offset + index + len(secret), Redacted})
			offset += index + len(secret)
		}
	}
	for _, pattern := range patterns {
		if !pattern.hidden(r) {
			continue
		}
		for _, match := range pattern.FindAllStringIndex(value, -1) {
			if pattern.valid == nil || pattern.valid(value[match[0]:match[1]]) {
				spans = append(spans, Span{match[0], match[1], Redacted})
			}
		}
	}
	for _, match := range quotedSensitive.FindAllStringSubmatchIndex(value, -1) {
		if !quotedKeyHidden(value[match[0]:match[1]], r) {
			continue
		}
		spans = append(spans, Span{match[3], match[1], `"` + Redacted + `"`})
	}
	return mergeSpans(spans)
}

func mergeSpans(spans []Span) []Span {
	sort.Slice(spans, func(i, j int) bool { return spans[i].Start < spans[j].Start })
	merged := make([]Span, 0, len(spans))
	for _, span := range spans {
		last := len(merged) - 1
		if last >= 0 && span.Start < merged[last].End {
			// A span inside the previous one keeps its replacement, so a quoted
			// JSON value stays quoted; a span reaching further is redacted bare.
			if span.End > merged[last].End {
				merged[last].End, merged[last].Replacement = span.End, Redacted
			}
			continue
		}
		merged = append(merged, span)
	}
	return merged
}
