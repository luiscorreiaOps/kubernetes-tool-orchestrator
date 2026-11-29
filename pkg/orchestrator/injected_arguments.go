package orchestrator

import (
	"encoding/json"
	"regexp"
)

const (
	MaxInjectedArguments     = 16
	MaxInjectedArgumentBytes = 4 << 10
)

var injectedName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

// injectArguments writes the registry's per-subject values into the validated
// arguments object. The model cannot choose them: a value it sent under the
// same name is replaced. Malformed injections fail closed.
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
