package protection

import (
	"unicode/utf16"
	"unicode/utf8"
)

// maxPendingBytes bounds how much of a string's start is held while deciding
// whether it holds a JSON document (leading whitespace only).
const maxPendingBytes = 256

// nestedString reads one visible JSON string value. While only whitespace has
// arrived it holds the raw bytes; if the first other character opens an object
// or array, the decoded content goes through a nested StructuralMasker and is
// escaped again, so a document carried as text (an MCP content[].text, for
// example) is masked by key name exactly like a nested value. Any other
// string passes through unchanged.
type nestedString struct {
	reveal  Reveal
	depth   int
	mode    uint8 // pending, plain or nested
	raw     []byte
	decoded []byte
	escape  []byte // an incomplete escape sequence
	high    rune   // a high surrogate waiting for its pair
	inner   *StructuralMasker
}

const (
	pending uint8 = iota
	plain
	nested
)

func (n *nestedString) feed(b byte, out []byte) []byte {
	switch n.mode {
	case plain:
		return append(out, b)
	case nested:
		n.decoded = n.decode(b, n.decoded[:0])
		return appendEscaped(out, n.inner.Feed(n.decoded, false))
	}
	n.raw = append(n.raw, b)
	n.decoded = n.decode(b, n.decoded)
	for _, c := range n.decoded {
		switch c {
		case ' ', '\n', '\r', '\t':
			continue
		case '{', '[':
			if n.depth <= maxDepth {
				n.mode = nested
				n.inner = &StructuralMasker{Reveal: n.reveal, depth: n.depth}
				out = appendEscaped(out, n.inner.Feed(n.decoded, false))
				n.raw, n.decoded = nil, n.decoded[:0]
				return out
			}
		}
		return n.flush(out)
	}
	if len(n.raw) > maxPendingBytes {
		return n.flush(out)
	}
	return out
}

func (n *nestedString) flush(out []byte) []byte {
	n.mode = plain
	out = append(out, n.raw...)
	n.raw, n.decoded = nil, nil
	return out
}

// finish runs when the string's closing quote arrives (or the input ends).
func (n *nestedString) finish(out []byte) []byte {
	switch n.mode {
	case pending:
		return n.flush(out)
	case nested:
		return appendEscaped(out, n.inner.Feed(nil, true))
	}
	return out
}

// decode appends the bytes that b completes to dst, unescaping JSON escapes.
func (n *nestedString) decode(b byte, dst []byte) []byte {
	if len(n.escape) == 0 && b != '\\' {
		return n.rune(dst, -1, b)
	}
	n.escape = append(n.escape, b)
	if len(n.escape) < 2 {
		return dst
	}
	if n.escape[1] != 'u' {
		c := n.escape[1]
		n.escape = n.escape[:0]
		switch c {
		case 'n':
			c = '\n'
		case 'r':
			c = '\r'
		case 't':
			c = '\t'
		case 'b':
			c = '\b'
		case 'f':
			c = '\f'
		}
		return n.rune(dst, -1, c)
	}
	if len(n.escape) < 6 {
		return dst
	}
	var r rune
	for _, h := range n.escape[2:] {
		switch {
		case h >= '0' && h <= '9':
			r = r<<4 | rune(h-'0')
		case h >= 'a' && h <= 'f':
			r = r<<4 | (rune(h-'a') + 10)
		case h >= 'A' && h <= 'F':
			r = r<<4 | (rune(h-'A') + 10)
		default:
			// Invalid JSON; the caller rejects it. Stop decoding safely.
			n.escape = n.escape[:0]
			return n.rune(dst, utf8.RuneError, 0)
		}
	}
	n.escape = n.escape[:0]
	return n.rune(dst, r, 0)
}

// rune appends a decoded code point (r >= 0) or a literal byte (r < 0),
// pairing UTF-16 surrogates written as two \u escapes.
func (n *nestedString) rune(dst []byte, r rune, literal byte) []byte {
	if n.high != 0 {
		high := n.high
		n.high = 0
		if r >= 0 && utf16.IsSurrogate(r) && r >= 0xDC00 {
			return utf8.AppendRune(dst, utf16.DecodeRune(high, r))
		}
		dst = utf8.AppendRune(dst, utf8.RuneError)
	}
	if r < 0 {
		return append(dst, literal)
	}
	if utf16.IsSurrogate(r) && r < 0xDC00 {
		n.high = r
		return dst
	}
	return utf8.AppendRune(dst, r)
}

// appendEscaped writes decoded text back as JSON string content.
func appendEscaped(out, text []byte) []byte {
	const hex = "0123456789abcdef"
	for _, c := range text {
		switch {
		case c == '"' || c == '\\':
			out = append(out, '\\', c)
		case c == '\n':
			out = append(out, '\\', 'n')
		case c == '\r':
			out = append(out, '\\', 'r')
		case c == '\t':
			out = append(out, '\\', 't')
		case c < 0x20:
			out = append(out, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
		default:
			out = append(out, c)
		}
	}
	return out
}
