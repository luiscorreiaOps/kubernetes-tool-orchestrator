package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// contractCheck verifies, before a tool is published, that an MCP server
// lists it with exactly the schema that will be published and, optionally,
// that a test call with sample arguments succeeds.
type contractCheck struct {
	Endpoint          string          `json:"endpoint"`
	Tool              string          `json:"tool"`
	InputSchema       json.RawMessage `json:"input_schema"`
	CredentialFile    string          `json:"credential_file,omitempty"`
	CredentialHeaders []string        `json:"credential_headers,omitempty"`
	Call              *struct {
		Arguments json.RawMessage `json:"arguments"`
	} `json:"call,omitempty"`
	Outbound egress.Config `json:"outbound,omitempty"`
}

type contractReport struct {
	Tool          string `json:"tool"`
	Listed        bool   `json:"listed"`
	SchemaMatches bool   `json:"schema_matches"`
	Call          string `json:"call"`
}

var contractSubject = orchestrator.Subject{TenantID: "contract-check", ActorID: "contract-check", AgentID: "contract-check", SessionID: "contract-check"}

func executeContractCheck(ctx context.Context, args []string, output io.Writer) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: catalog-admin contract-check CHECK.json")
	}
	raw, err := boundedFile(args[0], 64<<10, false)
	if err != nil {
		return err
	}
	var check contractCheck
	if err = document(raw, 64<<10, &check); err != nil || !orchestrator.ValidText(check.Tool, orchestrator.MaxIdentifierBytes) {
		return fmt.Errorf("invalid contract check: endpoint, tool and input_schema required")
	}
	if err = orchestrator.ValidateSchema(check.InputSchema); err != nil {
		return fmt.Errorf("declared input_schema cannot be served by KTO")
	}
	credential, header, err := contractCredential(check)
	if err != nil {
		return err
	}
	report := contractReport{Tool: check.Tool, Call: "skipped"}
	lister, err := adapters.NewMCPToolLister(check.Outbound)
	if err != nil {
		return err
	}
	limits := pulse.MCPListLimits{PageBytes: pulse.DefaultMCPPageBytes, TotalBytes: pulse.DefaultMCPTotalBytes, Pages: pulse.DefaultMCPPages, Tools: pulse.DefaultMCPTools}
	listed, err := lister.ToolSchema(ctx, check.Endpoint, header, check.Tool, limits)
	if err != nil {
		return fmt.Errorf("tool not listed by the server: %w", err)
	}
	report.Listed = true
	if report.SchemaMatches = sameJSON(listed, check.InputSchema); !report.SchemaMatches {
		_ = json.NewEncoder(output).Encode(report)
		return fmt.Errorf("listed inputSchema differs from the schema to publish")
	}
	if check.Call != nil {
		if err = runContractCall(ctx, check, credential); err != nil {
			report.Call = "failed"
			_ = json.NewEncoder(output).Encode(report)
			return err
		}
		report.Call = "ok"
	}
	return json.NewEncoder(output).Encode(report)
}

// contractCredential reads the optional credential and builds the listing
// headers the same way targets send it (Authorization as a bearer).
func contractCredential(check contractCheck) (string, http.Header, error) {
	header := http.Header{}
	if check.CredentialFile == "" {
		return "", header, nil
	}
	data, err := boundedFile(check.CredentialFile, 8<<10, true)
	credential := strings.TrimSpace(string(data))
	if err != nil || credential == "" || strings.ContainsAny(credential, "\r\n") {
		return "", nil, fmt.Errorf("credential_file unavailable or invalid")
	}
	names := check.CredentialHeaders
	if len(names) == 0 {
		names = []string{"Authorization"}
	}
	for _, name := range names {
		value := credential
		if strings.EqualFold(name, "Authorization") {
			value = "Bearer " + credential
		}
		header.Set(name, value)
	}
	return credential, header, nil
}

func runContractCall(ctx context.Context, check contractCheck, credential string) error {
	if err := orchestrator.ValidateArguments(check.InputSchema, check.Call.Arguments); err != nil {
		return fmt.Errorf("sample arguments do not match the schema to publish")
	}
	executor, err := adapters.NewProxyExecutorWithEgress(map[string]adapters.Target{"contract": {Kind: "mcp", URL: check.Endpoint, CredentialHeaders: check.CredentialHeaders}}, check.Outbound)
	if err != nil {
		return err
	}
	if _, err = executor.Execute(ctx, contractSubject, orchestrator.Definition{Target: "contract", RemoteName: check.Tool}, check.Call.Arguments, credential); err != nil {
		return fmt.Errorf("test call failed: %w", err)
	}
	return nil
}

func sameJSON(a, b json.RawMessage) bool {
	var left, right any
	return json.Unmarshal(a, &left) == nil && json.Unmarshal(b, &right) == nil && reflect.DeepEqual(left, right)
}
