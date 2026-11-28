package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type groupFixture struct {
	*fakeRegistry
	groups []ToolGroup
	err    error
}

func (f groupFixture) Groups(context.Context, Subject) ([]ToolGroup, error) { return f.groups, f.err }

func TestGroupsAreBoundedOptionalAndNeverGrantAccess(t *testing.T) {
	registry := groupFixture{fakeRegistry: &fakeRegistry{}, groups: []ToolGroup{{ID: "permitted", ToolIDs: []string{call.ToolID, call.ToolID, "unbound"}}, {ID: "hidden", ToolIDs: []string{"unbound"}}}}
	c := fixture(t, nil, func(o *Options) { o.Registry = registry })
	groups, e := c.Groups(t.Context(), subject)
	if e != nil || len(groups) != 1 || len(groups[0].ToolIDs) != 1 {
		t.Fatal(groups, e)
	}
	s := &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("GET", "/v1/groups", nil))
	if w.Code != 200 || strings.Contains(w.Body.String(), "unbound") {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, bad := range []groupFixture{{fakeRegistry: &fakeRegistry{}, err: errors.New("private")}, {fakeRegistry: &fakeRegistry{}, groups: make([]ToolGroup, MaxGroupsPerTenant+1)}, {fakeRegistry: &fakeRegistry{}, groups: []ToolGroup{{ID: "", ToolIDs: nil}}}} {
		c.options.Registry = bad
		if _, e = c.Groups(t.Context(), subject); e == nil {
			t.Fatal("bad groups")
		}
		w = httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest("GET", "/v1/groups", nil))
		if w.Code == 200 {
			t.Fatal("group error hidden")
		}
	}
	c.options.Registry = &fakeRegistry{}
	if groups, e = c.Groups(t.Context(), subject); e != nil || len(groups) != 0 {
		t.Fatal(groups, e)
	}
	if _, e = c.Groups(t.Context(), Subject{}); e == nil {
		t.Fatal("invalid identity")
	}
}
