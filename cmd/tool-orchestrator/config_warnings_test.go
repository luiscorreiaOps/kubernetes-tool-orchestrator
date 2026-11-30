package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestWarnUnknownProviderFields(t *testing.T) {
	var out strings.Builder
	c := orchestrator.ServiceConfig{
		Auth:     json.RawMessage(`{"kind":"oidc","issuer":"https://idp.example","required_group":["kto-admins"]}`),
		Registry: json.RawMessage(`{"kind":"kubernetes","catalog":{},"upstream":{"kind":"http","endpoint":"https://r.example","tokn_file":"/x"}}`),
		Policy:   json.RawMessage(`{"kind":"http","endpoint":"https://p.example"}`),
		// A malformed block is reported by its own parser, not here.
		Credentials: json.RawMessage(`{"kind":1}`),
	}
	warnUnknownProviderFields(c, &out)
	got := out.String()
	for _, want := range []string{`auth: json: unknown field "required_group"`, `registry.upstream: json: unknown field "tokn_file"`} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Count(got, "\n") != 2 {
		t.Fatalf("unexpected warnings:\n%s", got)
	}
	out.Reset()
	warnUnknownProviderFields(orchestrator.ServiceConfig{}, &out)
	if out.Len() != 0 {
		t.Fatal(out.String())
	}
}
