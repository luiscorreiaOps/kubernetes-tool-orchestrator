package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestConfiguredBatchEventsRoute(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"value":"ok"}`)) }))
	defer target.Close()
	for _, enabled := range []bool{false, true} {
		config := configFixture(t)
		config.BatchEventsEnabled = enabled
		config.Targets = raw(map[string]adapters.Target{"http": {Kind: "http", URL: target.URL}})
		api, err := build(config)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(api)
		req, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/v1/execute-batch/events", strings.NewReader(`{"calls":[{"call_id":"first","tool_id":"echo","version":"1","arguments":{}}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer runtime-context-bound-token")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if enabled {
			decoder := json.NewDecoder(resp.Body)
			for _, kind := range []string{"start", "result", "end"} {
				var event orchestrator.BatchEvent
				if err = decoder.Decode(&event); err != nil || event.Type != kind {
					t.Fatal(event, err)
				}
			}
		} else if resp.StatusCode != 404 {
			t.Fatal(resp.StatusCode)
		}
		_ = resp.Body.Close()
		server.Close()
		api.(*orchestrator.Server).Core.Close()
	}
}
