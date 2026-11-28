package orchestrator

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRuntimeProofIsBoundedAndCannotBeChosenByAlternateHeader(t *testing.T) {
	if _, e := WithVerifiedRuntimeAuthorization(t.Context(), "Bearer "+strings.Repeat("a", 6000)); e != nil {
		t.Fatal("bounded OIDC-sized proof rejected", e)
	}
	for _, authorization := range []string{"", "Bearer short", "Basic not-supported-credential", "Bearer " + strings.Repeat("a", MaxRuntimeAuthorizationBytes), "Bearer sufficiently-long\r\ncredential"} {
		if _, e := WithVerifiedRuntimeAuthorization(t.Context(), authorization); Code(e) != "unauthorized" {
			t.Fatal("invalid proof accepted", e)
		}
	}
	if RuntimeAuthorization(t.Context()) != "" {
		t.Fatal("context invented a credential")
	}
	s, _ := serverFixture(t)
	received := ""
	s.Core.options.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
		received = RuntimeAuthorization(ctx)
		return json.RawMessage(`{}`), nil
	})
	req := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(`{"tool_id":"id-a","version":"1","arguments":{"message":"hello"}}`))
	req.Header.Set("Authorization", "Bearer verified-runtime-credential-fixture")
	req.Header.Set("X-Runtime-Authorization", "Bearer forged-alternate-credential")
	w := httptest.NewRecorder()
	s.ServeHTTP(w, req)
	if w.Code != 200 || received != "Bearer verified-runtime-credential-fixture" {
		t.Fatal("proof was substituted", w.Code)
	}
	req.Header.Set("Authorization", "Basic not-supported-credential")
	w = httptest.NewRecorder()
	s.ServeHTTP(w, req)
	if w.Code != 401 {
		t.Fatal("unsupported proof accepted", w.Code)
	}
}
