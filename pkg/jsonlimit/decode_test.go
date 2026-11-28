package jsonlimit

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func supportedLimits() Limits { return Limits{65536, 32, 4096, 512, 128, 1024} }

func TestDecodePreservesJSONTypesAndPrecision(t *testing.T) {
	value, e := Decode([]byte(`{"large":9223372036854775807,"values":[true,false,null,{},[],"text",1e-1024]}`), supportedLimits())
	if e != nil {
		t.Fatal(e)
	}
	object := value.(map[string]any)
	if object["large"] != json.Number("9223372036854775807") {
		t.Fatal("integer precision lost", object["large"])
	}
	for _, raw := range []string{`true`, `null`, `"text"`, `1e1024`} {
		if _, e = Decode([]byte(raw), supportedLimits()); e != nil {
			t.Fatal(raw, e)
		}
	}
}

func TestRejectsAmbiguousAndStructurallyUnboundedDocuments(t *testing.T) {
	for _, raw := range []string{``, `{`, `[`, `}`, `]`, `{"a":`, `{"a":1]`, `[1}`, `{"a":1,"a":2}`, `{"a":null,"a":false}`, `{"outer":{"x":1,"x":2}}`, `{"bad\u":1}`, `{1:2}`, `{} {}`, `1 true`, `1e99999999999`, `1e1025`, `1e-1025`, strings.Repeat("1", 129), strings.Repeat("[", 34) + "0" + strings.Repeat("]", 34)} {
		if _, e := Decode([]byte(raw), supportedLimits()); e == nil {
			t.Fatal("unsafe JSON accepted", raw)
		}
	}
	limits := supportedLimits()
	limits.Nodes = 1
	if _, e := Decode([]byte(`[0]`), limits); e == nil {
		t.Fatal("node limit ignored")
	}
	limits = supportedLimits()
	limits.Collection = 1
	for _, raw := range []string{`[1,2]`, `{"a":1,"b":2}`} {
		if _, e := Decode([]byte(raw), limits); e == nil {
			t.Fatal("collection limit ignored")
		}
	}
	if _, e := Decode(bytes.Repeat([]byte{' '}, 65537), supportedLimits()); e == nil {
		t.Fatal("byte limit ignored")
	}
	if _, e := Decode([]byte(`{}`), Limits{}); e == nil {
		t.Fatal("invalid limits accepted")
	}
}

func FuzzDecodeBounds(f *testing.F) {
	for _, seed := range []string{`{"a":1}`, `{"a":1,"a":2}`, `[true,null]`, `{"value":1e999999999}`, strings.Repeat("[", 40)} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		value, e := Decode(raw, supportedLimits())
		if e == nil {
			encoded, err := json.Marshal(value)
			if err != nil || len(encoded) > 6*65536 {
				t.Fatal("accepted document escaped bound", err)
			}
		}
	})
}

func TestParserRejectsClosingDelimiterWhereAValueIsRequired(t *testing.T) {
	decoder := json.NewDecoder(strings.NewReader(`[]`))
	if _, e := decoder.Token(); e != nil {
		t.Fatal(e)
	}
	p := parser{decoder: decoder, limits: supportedLimits()}
	if _, e := p.value(0); e == nil {
		t.Fatal("closing delimiter was accepted as a value")
	}
}
