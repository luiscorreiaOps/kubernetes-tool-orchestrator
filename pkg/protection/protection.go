// Package protection applies conservative, deterministic output redaction.
// It is defense in depth, not an identity/tenant authorization mechanism.
package protection

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/jsonlimit"
	// RE2 syntax and leftmost-first semantics, like the standard library, with
	// RE2's DFA engine: redaction of large results scans megabytes per call.
	regexp "github.com/wasilibs/go-re2"
)

const Redacted = "[REDACTED]"
const MaxDocumentBytes = 64 << 10
const maxDepth = 32

var quotedSensitive = regexp.MustCompile(`(?i)("(?:password|passwd|secret|token|access_token|refresh_token|authorization|api[_-]?key|client_secret|private_key|cpf|cnpj|ssn|passport|email|phone|credit_card|card_number|bank_account|iban|full[_-]?name|address|birth_date)"\s*:\s*)"(?:\\.|[^"\\])*"`)

var patterns = []*regexp.Regexp{
	regexp.MustCompile(`\b(?:AKIA|ASIA)[A-Z0-9]{16}\b`),
	regexp.MustCompile(`(?i)(?:password|passwd|secret|token|api[_-]?key|aws_secret_access_key|client_secret|accountkey)\s*[:=]\s*[^\s,;]+`),
	regexp.MustCompile(`(?i)bearer\s+[^\s"]+`),
	regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`),
	regexp.MustCompile(`-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*?-----END [^-]*PRIVATE KEY-----`),
	regexp.MustCompile(`\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b`),
	regexp.MustCompile(`\b\d{3}\.?\d{3}\.?\d{3}-?\d{2}\b`),
	regexp.MustCompile(`\b\d{2}\.?\d{3}\.?\d{3}/?\d{4}-?\d{2}\b`),
	regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`),
	regexp.MustCompile(`\b(?:\d[ -]?){12,18}\d\b`),
	regexp.MustCompile(`\+[1-9]\d{0,2}[ ()-]*\d(?:[ ()-]*\d){6,13}\b`),
}
var sensitive = map[string]bool{"password": true, "passwd": true, "secret": true, "token": true, "access_token": true, "refresh_token": true, "authorization": true, "api_key": true, "client_secret": true, "private_key": true, "cpf": true, "cnpj": true, "ssn": true, "passport": true, "email": true, "phone": true, "credit_card": true, "card_number": true, "bank_account": true, "iban": true, "full_name": true, "fullname": true, "address": true, "birth_date": true}

func Mask(value string, literals []string) string {
	for _, secret := range literals {
		if secret != "" {
			value = strings.ReplaceAll(value, secret, Redacted)
		}
	}
	for _, pattern := range patterns {
		value = pattern.ReplaceAllString(value, Redacted)
	}
	value = quotedSensitive.ReplaceAllString(value, `${1}"[REDACTED]"`)
	return value
}
func walk(value any, literals []string, depth int) any {
	if depth > maxDepth {
		return Redacted
	}
	switch node := value.(type) {
	case map[string]any:
		protected := make(map[string]any, len(node))
		for key, item := range node {
			normalized := strings.ToLower(strings.ReplaceAll(key, "-", "_"))
			maskedKey := Mask(key, literals)
			if sensitive[normalized] {
				protected[maskedKey] = Redacted
			} else {
				protected[maskedKey] = walk(item, literals, depth+1)
			}
		}
		return protected
	case []any:
		for i, item := range node {
			node[i] = walk(item, literals, depth+1)
		}
		return node
	case string:
		return protectText(node, literals, depth)
	default:
		return value
	}
}

func decode(raw []byte) (any, error) {
	return jsonlimit.Decode(raw, jsonlimit.Limits{Bytes: MaxDocumentBytes, Depth: maxDepth, Nodes: 4096, Collection: 512, NumberBytes: 128, Exponent: 1024})
}

func protectText(value string, literals []string, depth int) string {
	trimmed := strings.TrimSpace(value)
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		if nested, e := decode([]byte(value)); e == nil {
			encoded, _ := json.Marshal(walk(nested, literals, depth+1))
			return string(encoded)
		}
	}
	return Mask(value, literals)
}

func Text(value string, literals []string) string {
	if len(value) > MaxDocumentBytes {
		return Redacted
	}
	return protectText(value, literals, 0)
}

func JSON(raw json.RawMessage, literals []string) (json.RawMessage, error) {
	if len(raw) > MaxDocumentBytes {
		return nil, fmt.Errorf("protected result exceeds envelope")
	}
	value, e := decode(raw)
	if e != nil {
		return nil, e
	}
	return json.Marshal(walk(value, literals, 0))
}

// Span is a byte range of value that Mask would redact, with its replacement.
type Span struct {
	Start, End  int
	Replacement string
}

// Spans reports, in order and without overlap, every range Mask redacts in
// value. Callers that process a long text in windows use it to redact matches
// that cross a window boundary exactly once.
func Spans(value string, literals []string) []Span {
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
		for _, match := range pattern.FindAllStringIndex(value, -1) {
			spans = append(spans, Span{match[0], match[1], Redacted})
		}
	}
	for _, match := range quotedSensitive.FindAllStringSubmatchIndex(value, -1) {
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
