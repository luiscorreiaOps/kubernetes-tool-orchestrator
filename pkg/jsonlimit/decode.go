// Package jsonlimit decodes JSON with allocation bounds enforced during parsing.
// Duplicate object members are rejected to prevent parser interpretation gaps.
package jsonlimit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
)

type Limits struct {
	Bytes       int
	Depth       int
	Nodes       int
	Collection  int
	NumberBytes int
	Exponent    int
}

type parser struct {
	decoder *json.Decoder
	limits  Limits
	nodes   int
}

func Decode(raw []byte, limits Limits) (any, error) {
	if limits.Bytes < 1 || limits.Depth < 0 || limits.Nodes < 1 || limits.Collection < 1 || limits.NumberBytes < 1 || limits.Exponent < 0 || len(raw) > limits.Bytes {
		return nil, fmt.Errorf("JSON envelope exceeded")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	p := parser{decoder: decoder, limits: limits}
	value, e := p.value(0)
	if e != nil {
		return nil, e
	}
	if _, e = decoder.Token(); e != io.EOF {
		return nil, fmt.Errorf("trailing JSON data")
	}
	return value, nil
}

func (p *parser) value(depth int) (any, error) {
	p.nodes++
	if depth > p.limits.Depth || p.nodes > p.limits.Nodes {
		return nil, fmt.Errorf("JSON structure exceeded")
	}
	token, e := p.decoder.Token()
	if e != nil {
		return nil, fmt.Errorf("invalid JSON value")
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			return p.object(depth)
		case '[':
			return p.array(depth)
		default:
			return nil, fmt.Errorf("unexpected JSON delimiter")
		}
	case json.Number:
		if !p.number(value) {
			return nil, fmt.Errorf("JSON number exceeded")
		}
	}
	return token, nil
}

func (p *parser) object(depth int) (any, error) {
	object := map[string]any{}
	for p.decoder.More() {
		if len(object) >= p.limits.Collection {
			return nil, fmt.Errorf("JSON object exceeded")
		}
		token, e := p.decoder.Token()
		if e != nil {
			return nil, fmt.Errorf("invalid JSON object key")
		}
		// Decoder.Token returns a string for an object key or a syntax error.
		key, _ := token.(string)
		if _, exists := object[key]; exists {
			return nil, fmt.Errorf("duplicate JSON object key")
		}
		value, e := p.value(depth + 1)
		if e != nil {
			return nil, e
		}
		object[key] = value
	}
	if _, e := p.decoder.Token(); e != nil {
		return nil, fmt.Errorf("unterminated JSON object")
	}
	return object, nil
}

func (p *parser) array(depth int) (any, error) {
	array := []any{}
	for p.decoder.More() {
		if len(array) >= p.limits.Collection {
			return nil, fmt.Errorf("JSON array exceeded")
		}
		value, e := p.value(depth + 1)
		if e != nil {
			return nil, e
		}
		array = append(array, value)
	}
	if _, e := p.decoder.Token(); e != nil {
		return nil, fmt.Errorf("unterminated JSON array")
	}
	return array, nil
}

func (p *parser) number(number json.Number) bool {
	text := string(number)
	if len(text) > p.limits.NumberBytes {
		return false
	}
	if index := strings.IndexAny(text, "eE"); index >= 0 {
		exponent, e := strconv.ParseInt(text[index+1:], 10, 32)
		return e == nil && exponent >= -int64(p.limits.Exponent) && exponent <= int64(p.limits.Exponent)
	}
	return true
}
