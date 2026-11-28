package orchestrator

import (
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdditionalMetricsRequireTheTelemetryCredential(t *testing.T) {
	s, _ := serverFixture(t)
	s.MetricsToken = func() string { return strings.Repeat("m", 24) }
	calls := 0
	s.ExtraMetrics = func(w io.Writer) {
		calls++
		_, _ = fmt.Fprintln(w, "# TYPE tool_orchestrator_fixture gauge\ntool_orchestrator_fixture 1")
	}
	for _, credential := range []string{"", "Bearer wrong-runtime-token", "Bearer " + strings.Repeat("m", 24)} {
		req := httptest.NewRequest("GET", "/metrics", nil)
		req.Header.Set("Authorization", credential)
		response := httptest.NewRecorder()
		s.ServeHTTP(response, req)
		if strings.HasSuffix(credential, strings.Repeat("m", 24)) {
			if response.Code != 200 || calls != 1 || !strings.Contains(response.Body.String(), "tool_orchestrator_fixture 1") {
				t.Fatal(response.Code, calls, response.Body.String())
			}
		} else if response.Code != 403 || calls != 0 || strings.Contains(response.Body.String(), "tool_orchestrator_fixture") {
			t.Fatal("aggregate metrics crossed the authentication boundary", response.Code, calls)
		}
	}
}
