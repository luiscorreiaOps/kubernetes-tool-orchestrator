package adapters

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// downstreamStatus returns the HTTP status attached to an executor error, or 0.
func downstreamStatus(e error) int {
	var answered interface{ HTTPStatus() int }
	if errors.As(e, &answered) {
		return answered.HTTPStatus()
	}
	return 0
}

func TestProxyRejectionsCarryDownstreamStatus(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusTooManyRequests, http.StatusBadGateway, http.StatusFound} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
		x, e := NewProxyExecutor(map[string]Target{"http": {Kind: targetKindHTTP, URL: server.URL}})
		if e != nil {
			t.Fatal(e)
		}
		_, e = x.Execute(t.Context(), testSubject, orchestrator.Definition{Target: "http", RemoteName: "tool"}, []byte(`{}`), "")
		server.Close()
		if downstreamStatus(e) != status || orchestrator.AuditReason(e) != orchestrator.ReasonDownstreamRejected || orchestrator.Code(e) != "execution_failed" {
			t.Fatal(status, e)
		}
	}
}

func TestMCPToolErrorsCarrySuccessfulStatus(t *testing.T) {
	cases := []struct {
		body   string
		status int
		reason string
	}{
		{`{"error":{"code":-32602}}`, http.StatusOK, orchestrator.ReasonDownstreamRejected},
		{`{"result":{"isError":true}}`, http.StatusOK, reasonInternalForTest},
		{`not json`, 0, orchestrator.ReasonDownstreamRejected},
		{`{"result":"text"}`, 0, reasonInternalForTest},
	}
	for _, test := range cases {
		_, e := decodeMCPToolResult([]byte(test.body))
		if e == nil || downstreamStatus(e) != test.status || orchestrator.AuditReason(e) != test.reason {
			t.Fatal(test.body, e)
		}
	}
	if out, e := decodeMCPToolResult([]byte(`{"result":{"isError":false}}`)); e != nil || string(out) != `{"isError":false}` {
		t.Fatal(out, e)
	}
}

func TestReadBoundedRejectsLargeEventStreams(t *testing.T) {
	answer := func(contentType, body string) *http.Response {
		w := httptest.NewRecorder()
		w.Header().Set("Content-Type", contentType)
		_, _ = w.WriteString(body)
		return w.Result()
	}
	large := "data: " + strings.Repeat("x", 200) + "\n\n"
	if _, e := readBounded(answer("text/event-stream", large), 100); orchestrator.AuditReason(e) != orchestrator.ReasonResponseTooLarge {
		t.Fatal(e)
	}
	if _, e := readBounded(answer("text/event-stream", "data: {}\n\n"), 100); orchestrator.AuditReason(e) != orchestrator.ReasonInvalidResult {
		t.Fatal("a small stream without a response is invalid, not too large", e)
	}
	if b, e := readBounded(answer("application/json", `{"result":1}`), 100); e != nil || string(b) != `{"result":1}` {
		t.Fatal(b, e)
	}
}
