package protection

import (
	"encoding/json"
	"strings"
)

// StructuralMasker removes sensitive JSON values before text is published.
// It preserves ordinary text and JSON formatting. The caller separately
// validates the JSON document and bounds its total bytes. Keys are buffered
// only up to 256 bytes; sensitive values are discarded as they arrive.
type StructuralMasker struct {
	stack                []maskFrame
	quoted, escaped, key bool
	token                []byte
	// suppressed is the nesting depth of a hidden container, or -1 for a
	// hidden string and -2 for a hidden primitive. Zero means visible.
	suppressed  int
	keyOverflow bool
}

type maskFrame struct{ object, key, value, sensitive bool }

func sensitiveKey(key string) bool {
	return sensitive[strings.ToLower(strings.ReplaceAll(key, "-", "_"))]
}

// Feed returns only bytes safe to hand to the text-pattern masker. A key or
// sensitive value split between calls retains its state across those calls.
func (m *StructuralMasker) Feed(data []byte, final bool) []byte {
	out := make([]byte, 0, len(data))
	for _, b := range data {
		if m.quoted {
			if m.key {
				if len(m.token) < 256 {
					m.token = append(m.token, b)
				} else {
					m.keyOverflow = true
				}
			} else if m.suppressed == 0 {
				out = append(out, b)
			}
			if m.escaped {
				m.escaped = false
				continue
			}
			if b == '\\' {
				m.escaped = true
				continue
			}
			if b != '"' {
				continue
			}
			m.quoted = false
			if m.key {
				var name string
				if m.keyOverflow || json.Unmarshal(m.token, &name) != nil {
					out = append(out, `"[REDACTED]"`...)
				} else {
					out = append(out, m.token...)
				}
				frame := &m.stack[len(m.stack)-1]
				frame.sensitive = sensitiveKey(name)
				m.token = nil
				m.keyOverflow = false
				m.key = false
			}
			if m.suppressed == -1 {
				m.suppressed = 0
			}
			continue
		}
		delimiter := b == ',' || b == '}' || b == ']' || b == ' ' || b == '\n' || b == '\r' || b == '\t'
		if m.suppressed == -2 && delimiter {
			m.suppressed = 0
		}
		whitespace := b == ' ' || b == '\n' || b == '\r' || b == '\t'
		if len(m.stack) > 0 && !whitespace {
			frame := &m.stack[len(m.stack)-1]
			if frame.value {
				frame.value = false
				if frame.sensitive && m.suppressed == 0 {
					out = append(out, `"[REDACTED]"`...)
					switch b {
					case '{', '[':
						m.suppressed = len(m.stack) + 1
					case '"':
						m.suppressed = -1
					default:
						m.suppressed = -2
					}
				}
			}
		}
		switch b {
		case '"':
			m.quoted = true
			m.key = m.suppressed == 0 && len(m.stack) > 0 && m.stack[len(m.stack)-1].object && m.stack[len(m.stack)-1].key
			if m.key {
				m.token = append(m.token, b)
			} else if m.suppressed == 0 {
				out = append(out, b)
			}
		case '{', '[':
			if m.suppressed == 0 {
				out = append(out, b)
			}
			m.stack = append(m.stack, maskFrame{object: b == '{', key: b == '{'})
		case '}', ']':
			if m.suppressed == 0 {
				out = append(out, b)
			}
			if m.suppressed == len(m.stack) {
				m.suppressed = 0
			}
			if len(m.stack) > 0 {
				m.stack = m.stack[:len(m.stack)-1]
			}
		case ':':
			if len(m.stack) > 0 {
				frame := &m.stack[len(m.stack)-1]
				frame.key = false
				frame.value = true
			}
			if m.suppressed == 0 {
				out = append(out, b)
			}
		case ',':
			if len(m.stack) > 0 {
				frame := &m.stack[len(m.stack)-1]
				frame.key = frame.object
				frame.sensitive = false
			}
			if m.suppressed == 0 {
				out = append(out, b)
			}
		default:
			if m.suppressed == 0 {
				out = append(out, b)
			}
		}
	}
	if final {
		m.token = nil
	}
	return out
}
