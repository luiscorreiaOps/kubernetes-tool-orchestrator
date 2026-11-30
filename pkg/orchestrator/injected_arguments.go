package orchestrator

import (
	"encoding/json"
	"regexp"
	"strings"
)

const (
	MaxInjectedArguments     = 16
	MaxInjectedArgumentBytes = 4 << 10
)

var injectedName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

// injectArguments writes the registry's per-subject values into the validated
// arguments object. The model cannot choose them: a value it sent under the
// same name, or a name equal to it ignoring case, is replaced. Malformed
// injections fail closed.
func injectArguments(d Definition, arguments json.RawMessage) (json.RawMessage, error) {
	if len(d.InjectedArguments) == 0 {
		return arguments, nil
	}
	if len(d.InjectedArguments) > MaxInjectedArguments {
		return nil, fail("invalid_schema", "tool definition injects too many arguments")
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(arguments, &object) != nil || object == nil {
		return nil, fail(codeInvalidArguments, "arguments must be an object for this tool")
	}
	for name, value := range d.InjectedArguments {
		if !injectedName.MatchString(name) || len(value) > MaxInjectedArgumentBytes || !json.Valid(value) {
			return nil, fail("invalid_schema", "tool definition injected argument is invalid")
		}
		object[name] = value
	}
	// Downstream decoders often match names ignoring case (Go structs,
	// System.Text.Json, Newtonsoft); a model key equal to an injected name
	// under case folding could override the injected value there.
	for key := range object {
		if _, injected := d.InjectedArguments[key]; injected {
			continue
		}
		for name := range d.InjectedArguments {
			if key != name && strings.EqualFold(key, name) {
				delete(object, key)
			}
		}
	}
	merged, _ := json.Marshal(object)
	if len(merged) > MaxArgumentBytes {
		return nil, fail(codeLimitExceeded, "arguments with injected values exceed envelope")
	}
	return merged, nil
}

// ValidateArguments checks arguments against a tool schema exactly as an
// execution does, for tools outside the serving path (contract checks).
func ValidateArguments(schema, arguments json.RawMessage) error {
	return validateCallArguments(Definition{Schema: schema}, arguments)
}
