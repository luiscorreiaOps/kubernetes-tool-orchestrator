package adapters

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestExecuteStreamHoldsTheTargetSlotUntilTheBodyCloses(t *testing.T) {
	status := http.StatusOK
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"rows":[1,2,3]}`))
	}))
	defer h.Close()
	x, err := NewProxyExecutor(map[string]Target{"s": {Kind: targetKindHTTP, URL: h.URL, StreamResults: true, Concurrency: 1}, "plain": {Kind: targetKindHTTP, URL: h.URL}})
	if err != nil {
		t.Fatal(err)
	}
	if !x.StreamsResults("s") || x.StreamsResults("plain") || x.StreamsResults("missing") {
		t.Fatal("stream selection")
	}
	d := orchestrator.Definition{Target: "s", RemoteName: "report"}
	body, err := x.ExecuteStream(t.Context(), testSubject, d, json.RawMessage(`{}`), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.ExecuteStream(t.Context(), testSubject, d, nil, ""); orchestrator.Code(err) != "overloaded" {
		t.Fatal("slot released before the body closed", err)
	}
	raw, _ := io.ReadAll(body)
	_ = body.Close()
	_ = body.Close()
	if string(raw) != `{"rows":[1,2,3]}` {
		t.Fatal(string(raw))
	}
	status = http.StatusBadGateway
	if _, err := x.ExecuteStream(t.Context(), testSubject, d, nil, ""); err == nil {
		t.Fatal("rejected stream")
	}
	status = http.StatusOK
	if body, err = x.ExecuteStream(t.Context(), testSubject, d, nil, ""); err != nil {
		t.Fatal("slot not released after a failure", err)
	}
	_ = body.Close()
	if _, err := x.ExecuteStream(t.Context(), testSubject, orchestrator.Definition{Target: "plain"}, nil, ""); err == nil {
		t.Fatal("stream from a target without stream_results")
	}
	if _, err := NewProxyExecutor(map[string]Target{"m": {Kind: targetKindMCP, URL: h.URL, StreamResults: true}}); err == nil {
		t.Fatal("stream_results on an mcp target")
	}
}
