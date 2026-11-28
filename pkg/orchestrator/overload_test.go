package orchestrator

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestDownstreamCapacityUsesControlledOverloadError(t *testing.T) {
	c := fixture(t, nil, func(o *Options) {
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			return nil, &Error{Code: "overloaded", Message: "sensitive downstream details"}
		})
	})
	_, e := c.Execute(t.Context(), subject, call)
	if Code(e) != "overloaded" {
		t.Fatal(e)
	}
	if strings.Contains(e.Error(), "sensitive") {
		t.Fatal("downstream details leaked")
	}
}
