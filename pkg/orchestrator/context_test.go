package orchestrator

import (
	"net/http/httptest"
	"testing"
)

func TestVerifiedContextCannotBeReplacedByHeaders(t *testing.T) {
	s, _ := serverFixture(t)
	for _, header := range []string{"X-Tenant-ID", "X-Actor-ID", "X-Agent-ID", "X-Session-ID", "X-Product-Agent-ID", "X-Chat-Session-ID"} {
		r := httptest.NewRequest("GET", "/v1/catalog", nil)
		r.Header.Set(header, "someone-else")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != 401 {
			t.Fatal("context substitution accepted", header, w.Code)
		}
	}
	r := httptest.NewRequest("GET", "/v1/catalog", nil)
	r.Header.Set("X-Product-Agent-ID", subject.AgentID)
	r.Header.Set("X-Chat-Session-ID", subject.SessionID)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatal("consistent delegated context rejected", w.Code)
	}
}
