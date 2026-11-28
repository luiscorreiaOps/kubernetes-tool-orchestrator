package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDispatchCannotPrecedeDurableCheckpoint(t *testing.T) {
	c := fixture(t, nil, nil)
	defer c.Close()
	if _, e := c.ExecuteWithCheckpoint(t.Context(), subject, call, nil); e == nil {
		t.Fatal("missing checkpoint accepted")
	}
	if _, e := c.ExecuteWithCheckpoint(t.Context(), subject, call, func(context.Context) error { return errors.New("storage unavailable") }); Code(e) != "unavailable" {
		t.Fatal("uncommitted dispatch accepted", e)
	}
	called := 0
	if _, e := c.ExecuteWithCheckpoint(t.Context(), subject, call, func(ctx context.Context) error {
		called++
		if InvocationID(ctx) == "" {
			t.Fatal("dispatch lacks generated correlation")
		}
		return nil
	}); e != nil || called != 1 {
		t.Fatal("checkpoint not used exactly once", called, e)
	}
}

func TestInvocationPreflightAndAuthenticatedExtension(t *testing.T) {
	c := fixture(t, nil, nil)
	defer c.Close()
	if e := c.CheckInvocation(t.Context(), subject, call); e != nil {
		t.Fatal(e)
	}
	bad := call
	bad.ToolID = "unbound"
	if e := c.CheckInvocation(t.Context(), subject, bad); Code(e) != "forbidden" {
		t.Fatal(e)
	}
	bad = call
	bad.Arguments = []byte(`{}`)
	if e := c.CheckInvocation(t.Context(), subject, bad); Code(e) != "invalid_arguments" {
		t.Fatal(e)
	}
	server := &Server{Core: c, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
	for _, handled := range []bool{false, true} {
		server.InvocationHandler = func(w http.ResponseWriter, _ *http.Request, actual Subject) bool {
			if actual != subject {
				t.Fatal("unverified invocation owner")
			}
			if handled {
				w.WriteHeader(202)
			}
			return handled
		}
		response := httptest.NewRecorder()
		server.ServeHTTP(response, httptest.NewRequest("GET", "/not-a-route", nil))
		if handled && response.Code != 202 {
			t.Fatal(response.Code)
		}
	}
}
