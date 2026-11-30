package main

import (
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
)

func TestConfiguredResultReveal(t *testing.T) {
	if r, e := configuredResultReveal(nil); r != nil || e != nil {
		t.Fatal(r, e)
	}
	r, e := configuredResultReveal(map[string][]string{"crm.lookup": {"email", "phone"}})
	if e != nil || r["crm.lookup"] != protection.RevealEmail|protection.RevealPhone {
		t.Fatal(r, e)
	}
	for _, bad := range []map[string][]string{
		{"crm.lookup": {"token"}},
		{"crm.lookup": {}},
		{" ": {"email"}},
	} {
		if _, e := configuredResultReveal(bad); e == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}
