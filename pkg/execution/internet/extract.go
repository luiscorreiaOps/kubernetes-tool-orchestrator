package internet

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/net/html"
)

const (
	MaxHTMLTokens     = 16384
	MaxHTMLDepth      = 64
	MaxHTMLAttributes = 64
	MaxCleanTextBytes = 32 << 10
	MaxTitleBytes     = 160
)

type document struct {
	Title, Text string
	Truncated   bool
}
type element struct {
	name string
	// hidden includes inherited state; concealing marks the element whose own
	// tag or attributes hide its subtree.
	hidden, concealing, main bool
}
type extraction struct {
	stack     []element
	main      bytes.Buffer
	body      bytes.Buffer
	title     bytes.Buffer
	truncated bool
}

var discardedTags = map[string]bool{"script": true, tagStyle: true, "nav": true, "footer": true, "header": true, "form": true, "iframe": true, tagObject: true, tagEmbed: true, "svg": true, "math": true, "canvas": true, tagTemplate: true, "noscript": true, "noembed": true, "noframes": true, tagButton: true, tagInput: true, "select": true, "textarea": true}
var voidTags = map[string]bool{"area": true, "base": true, "br": true, "col": true, tagEmbed: true, "hr": true, "img": true, tagInput: true, "link": true, "meta": true, "param": true, "source": true, "track": true, "wbr": true}

// specialTags is the HTML "special" category. An end tag for a non-special
// element cannot close past one of these; an end tag for a special element is
// matched only within its scope (see scopeBoundary).
var specialTags = map[string]bool{"address": true, "applet": true, "area": true, "article": true, "aside": true, "base": true, "basefont": true, "bgsound": true, "blockquote": true, "body": true, "br": true, tagButton: true, "caption": true, "center": true, "col": true, "colgroup": true, "dd": true, "details": true, "dir": true, "div": true, "dl": true, "dt": true, tagEmbed: true, "fieldset": true, "figcaption": true, "figure": true, "footer": true, "form": true, "frame": true, "frameset": true, "h1": true, "h2": true, "h3": true, "h4": true, "h5": true, "h6": true, "head": true, "header": true, "hgroup": true, "hr": true, "html": true, "iframe": true, "img": true, tagInput: true, "keygen": true, "li": true, "link": true, "listing": true, "main": true, "marquee": true, "menu": true, "meta": true, "nav": true, "noembed": true, "noframes": true, "noscript": true, tagObject: true, "ol": true, "p": true, "param": true, "plaintext": true, "pre": true, "script": true, "search": true, "section": true, "select": true, "source": true, tagStyle: true, "summary": true, "table": true, "tbody": true, "td": true, tagTemplate: true, "textarea": true, "tfoot": true, "th": true, "thead": true, "title": true, "tr": true, "track": true, "ul": true, "wbr": true, "xmp": true, "mi": true, "mo": true, "mn": true, "ms": true, "mtext": true, "annotation-xml": true, "foreignobject": true, "desc": true}

// scopeTags bound the default HTML element scope; li and p add list-item and
// button scope boundaries respectively.
var scopeTags = map[string]bool{"applet": true, "caption": true, "html": true, "table": true, "td": true, "th": true, "marquee": true, tagObject: true, tagTemplate: true, "mi": true, "mo": true, "mn": true, "ms": true, "mtext": true, "annotation-xml": true, "foreignobject": true, "desc": true}

// impliedEndTags are closed implicitly by an enclosing end tag and are not
// reconstructed by browsers, so popping one cannot reveal browser-hidden text.
var impliedEndTags = map[string]bool{"dd": true, "dt": true, "li": true, "optgroup": true, "option": true, "p": true, "rb": true, "rp": true, "rt": true, "rtc": true}

// extractHTML tokenizes reader until EOF or the token budget. The caller bounds
// the bytes it supplies (see readPage). Reaching the token budget stops reading
// and returns the text extracted so far, marked truncated.
func extractHTML(reader io.Reader) (document, error) {
	tokens := html.NewTokenizer(reader)
	tokens.SetMaxBuf(64 << 10)
	state := extraction{}
	for range MaxHTMLTokens {
		switch tokens.Next() {
		case html.ErrorToken:
			if tokens.Err() != io.EOF {
				return document{}, fmt.Errorf("HTML buffer budget exceeded or invalid stream")
			}
			return state.document(), nil
		case html.StartTagToken, html.SelfClosingTagToken:
			if e := state.start(tokens); e != nil {
				return document{}, e
			}
		case html.EndTagToken:
			name, _ := tokens.TagName()
			state.end(string(name))
		case html.TextToken:
			state.text(string(tokens.Text()))
		}
	}
	state.truncated = true
	return state.document(), nil
}

func (s *extraction) start(tokens *html.Tokenizer) error {
	name, more := tokens.TagName()
	tag := string(name)
	current := element{name: tag, concealing: discardedTags[tag], main: tag == "main" || tag == "article"}
	if len(s.stack) > 0 {
		parent := s.stack[len(s.stack)-1]
		current.hidden = parent.hidden
		current.main = current.main || parent.main
	}
	attributes := 0
	for more {
		attributes++
		if attributes > MaxHTMLAttributes {
			return fmt.Errorf("HTML attribute budget exceeded")
		}
		key, value, remaining := tokens.TagAttr()
		more = remaining
		if hiddenAttribute(string(key), string(value)) {
			current.concealing = true
		}
	}
	current.hidden = current.hidden || current.concealing
	if voidTags[tag] {
		return nil
	}
	if len(s.stack) >= MaxHTMLDepth {
		return fmt.Errorf("HTML depth exceeded")
	}
	s.stack = append(s.stack, current)
	return nil
}

func hiddenAttribute(key, value string) bool {
	lower := strings.ToLower(strings.Join(strings.Fields(value), ""))
	return key == "hidden" || (key == "aria-hidden" && lower == "true") || (key == tagStyle && (strings.Contains(lower, "display:none") || strings.Contains(lower, "visibility:hidden") || strings.Contains(lower, "opacity:0")))
}

// end closes the nearest matching open element within HTML scope and ignores
// unmatched end tags. It is conservative where browsers differ: an end tag is
// ignored when closing would also drop an open concealing element (other than
// one with an implied end tag), because browsers can keep that content hidden,
// for example by reconstructing a hidden formatting element.
func (s *extraction) end(tag string) {
	match := s.match(tag)
	if match < 0 {
		return
	}
	for _, open := range s.stack[match+1:] {
		if open.concealing && !impliedEndTags[open.name] {
			return
		}
	}
	s.stack = s.stack[:match]
}

func (s *extraction) match(tag string) int {
	for i := len(s.stack) - 1; i >= 0; i-- {
		name := s.stack[i].name
		if name == tag {
			return i
		}
		if specialTags[tag] && (scopeTags[name] || tag == "li" && (name == "ol" || name == "ul") || tag == "p" && name == tagButton) {
			return -1
		}
		if !specialTags[tag] && specialTags[name] {
			return -1
		}
	}
	return -1
}

func cleanText(value string) string {
	value = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && !unicode.IsSpace(r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, value)
	return strings.Join(strings.Fields(value), " ")
}

func boundedText(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	value = value[:limit]
	for !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value
}

func appendText(buffer *bytes.Buffer, value string, limit int) bool {
	value = cleanText(value)
	if value == "" {
		return false
	}
	remaining := limit - buffer.Len()
	if remaining <= 1 {
		return true
	}
	if buffer.Len() > 0 {
		buffer.WriteByte('\n')
		remaining--
	}
	buffer.WriteString(boundedText(value, remaining))
	return len(value) > remaining
}

func (s *extraction) text(value string) {
	current := element{}
	if len(s.stack) > 0 {
		current = s.stack[len(s.stack)-1]
	}
	if current.name == "title" {
		if !current.hidden {
			appendText(&s.title, value, MaxTitleBytes)
		}
		return
	}
	if current.hidden {
		return
	}
	if current.main {
		s.truncated = appendText(&s.main, value, MaxCleanTextBytes) || s.truncated
	}
	s.truncated = appendText(&s.body, value, MaxCleanTextBytes) || s.truncated
}

func (s *extraction) document() document {
	text := s.main.String()
	if text == "" {
		text = s.body.String()
	}
	return document{Title: s.title.String(), Text: text, Truncated: s.truncated}
}

// focusedExcerpt selects existing text only. It performs no model inference and
// creates no summary or factual assertion beyond the untrusted source text.
func focusedExcerpt(text, focus string, limit int) string {
	terms := strings.Fields(strings.ToLower(cleanText(boundedText(focus, MaxQueryBytes))))
	terms = terms[:min(len(terms), 16)]
	lines := strings.Split(text, "\n")
	best, score := 0, 0
	for i, line := range lines {
		current, lower := 0, strings.ToLower(line)
		for _, term := range terms {
			if len(term) > 1 && strings.Contains(lower, term) {
				current++
			}
		}
		if current > score {
			best, score = i, current
		}
	}
	return boundedText(strings.Join(lines[best:], "\n"), limit)
}

// HTML tag names that appear in several tag sets.
const (
	tagTemplate = "template"
	tagInput    = "input"
	tagStyle    = "style"
	tagButton   = "button"
	tagObject   = "object"
	tagEmbed    = "embed"
)
