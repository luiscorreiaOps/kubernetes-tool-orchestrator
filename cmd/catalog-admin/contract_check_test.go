package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

type contractMCP struct {
	mu       sync.Mutex
	schema   string
	callBody string
	auth     []string
}

func (m *contractMCP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete {
		return
	}
	var call struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	_ = json.NewDecoder(r.Body).Decode(&call)
	m.mu.Lock()
	m.auth = append(m.auth, r.Header.Get("Authorization"))
	schema, callBody := m.schema, m.callBody
	m.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch call.Method {
	case "initialize":
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-06-18"}}`, call.ID)
	case "tools/list":
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"tools":[{"name":"report","inputSchema":%s}]}}`, call.ID, schema)
	case "tools/call":
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, call.ID, callBody)
	default:
		w.WriteHeader(http.StatusAccepted)
	}
}

const reportSchema = `{"type":"object","properties":{"month":{"type":"string"}},"required":["month"]}`

func writeCheck(t *testing.T, dir string, check map[string]any) string {
	t.Helper()
	raw, _ := json.Marshal(check)
	path := filepath.Join(dir, "check.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func contractRun(t *testing.T, check map[string]any) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := executeContractCheck(t.Context(), []string{writeCheck(t, t.TempDir(), check)}, &out)
	return out.String(), err
}

func TestContractCheckPublishesOnlyMatchingWorkingTools(t *testing.T) {
	mcp := &contractMCP{schema: reportSchema, callBody: `{"content":[{"type":"text","text":"ok"}]}`}
	server := httptest.NewServer(mcp)
	defer server.Close()
	dir := t.TempDir()
	credential := filepath.Join(dir, "token")
	if err := os.WriteFile(credential, []byte("publisher-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := map[string]any{"endpoint": server.URL, "tool": "report", "input_schema": json.RawMessage(`{"required":["month"],"type":"object","properties":{"month":{"type":"string"}}}`), "credential_file": credential, "call": map[string]any{"arguments": map[string]string{"month": "2026-11"}}}
	out, err := contractRun(t, base)
	if err != nil || !strings.Contains(out, `"schema_matches":true`) || !strings.Contains(out, `"call":"ok"`) || mcp.auth[0] != "Bearer publisher-token" {
		t.Fatal(out, err, mcp.auth)
	}
	noCall := map[string]any{"endpoint": server.URL, "tool": "report", "input_schema": json.RawMessage(reportSchema)}
	if out, err = contractRun(t, noCall); err != nil || !strings.Contains(out, `"call":"skipped"`) {
		t.Fatal(out, err)
	}
	mcp.callBody = `{"isError":true,"content":[{"type":"text","text":"boom"}]}`
	if out, err = contractRun(t, base); err == nil || !strings.Contains(out, `"call":"failed"`) {
		t.Fatal("failing test call published", out, err)
	}
	mcp.schema = `{"type":"object","properties":{"month":{"type":"integer"}}}`
	if out, err = contractRun(t, base); err == nil || !strings.Contains(out, `"schema_matches":false`) {
		t.Fatal("changed schema published", out, err)
	}
}

func TestContractCheckRejections(t *testing.T) {
	mcp := &contractMCP{schema: reportSchema, callBody: `{"content":[]}`}
	server := httptest.NewServer(mcp)
	defer server.Close()
	dir := t.TempDir()
	public := filepath.Join(dir, "public-token")
	_ = os.WriteFile(public, []byte("x"), 0o644)
	good := json.RawMessage(reportSchema)
	for name, check := range map[string]map[string]any{
		"missing tool":      {"endpoint": server.URL, "tool": "other", "input_schema": good},
		"bad schema":        {"endpoint": server.URL, "tool": "report", "input_schema": json.RawMessage(`{"type":"array"}`)},
		"no tool":           {"endpoint": server.URL, "input_schema": good},
		"unknown field":     {"endpoint": server.URL, "tool": "report", "input_schema": good, "extra": 1},
		"public credential": {"endpoint": server.URL, "tool": "report", "input_schema": good, "credential_file": public},
		"bad arguments":     {"endpoint": server.URL, "tool": "report", "input_schema": good, "call": map[string]any{"arguments": map[string]int{"month": 1}}},
		"bad outbound":      {"endpoint": server.URL, "tool": "report", "input_schema": good, "outbound": map[string]string{"proxy_url": "ftp://proxy"}},
		"target rejected":   {"endpoint": server.URL + "#fragment", "tool": "report", "input_schema": good, "call": map[string]any{"arguments": map[string]string{"month": "x"}}},
	} {
		if _, err := contractRun(t, check); err == nil {
			t.Fatal(name)
		}
	}
	if err := executeContractCheck(t.Context(), nil, &bytes.Buffer{}); err == nil {
		t.Fatal("usage")
	}
	if err := executeContractCheck(t.Context(), []string{filepath.Join(dir, "missing.json")}, &bytes.Buffer{}); err == nil {
		t.Fatal("missing file")
	}
	headerCheck := contractCheck{CredentialFile: filepath.Join(dir, "token2"), CredentialHeaders: []string{"X-User-Token", "Authorization"}}
	_ = os.WriteFile(headerCheck.CredentialFile, []byte("user-jwt"), 0o600)
	if credential, header, err := contractCredential(headerCheck); err != nil || credential != "user-jwt" || header.Get("X-User-Token") != "user-jwt" || header.Get("Authorization") != "Bearer user-jwt" {
		t.Fatal(header, err)
	}
	if err := execute(t.Context(), []string{"contract-check"}); err == nil {
		t.Fatal("dispatch without a check file")
	}
}
