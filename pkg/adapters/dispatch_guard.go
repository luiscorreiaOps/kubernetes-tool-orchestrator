package adapters

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
)

// DispatchGuard uses an independently authenticated, trusted approval/audit
// service. The service must verify runtime proof, current resource policy and
// every ancestor, and atomically consume any required human approval. This
// adapter is not an approval issuer and never treats allowed alone as a receipt.
type DispatchGuard struct {
	Remote               *Remote
	RequireWriteApproval bool
	RequireDurableAudit  bool
}

// DispatchScope is the canonical content hashed into scope_sha256. The digest
// is a binding, not a credential. Values are sent only to the trusted service.
// InvocationID is separate so a prior exact approval can be consumed for the
// newly generated invocation; the receipt must echo both fields.
type DispatchScope struct {
	Subject    orchestrator.Subject    `json:"subject"`
	Definition orchestrator.Definition `json:"definition"`
	Delegation []orchestrator.Subject  `json:"delegation"`
	Arguments  any                     `json:"arguments"`
}

type dispatchRequest struct {
	DispatchScope
	InvocationID         string `json:"invocation_id"`
	ScopeSHA256          string `json:"scope_sha256"`
	RequireWriteApproval bool   `json:"require_write_approval"`
	RequireDurableAudit  bool   `json:"require_durable_audit"`
}

type dispatchReceipt struct {
	Allowed               bool      `json:"allowed"`
	InvocationID          string    `json:"invocation_id"`
	ScopeSHA256           string    `json:"scope_sha256"`
	AuthorizationRevision string    `json:"authorization_revision"`
	ExpiresAt             time.Time `json:"expires_at"`
	ApprovalConsumed      bool      `json:"approval_consumed"`
	AuditCommitted        bool      `json:"audit_committed"`
}

func dispatchDenied() error {
	return &orchestrator.Error{Code: "forbidden", Message: "dispatch receipt invalid or denied"}
}

func (g *DispatchGuard) AuthorizeDispatch(ctx context.Context, s orchestrator.Subject, d orchestrator.Definition, args json.RawMessage) (time.Time, error) {
	id := orchestrator.InvocationID(ctx)
	if g.Remote == nil || id == "" || orchestrator.RuntimeAuthorization(ctx) == "" {
		return time.Time{}, dispatchDenied()
	}
	arguments, err := jsonlimit.Decode(args, jsonlimit.Limits{Bytes: orchestrator.MaxArgumentBytes, Depth: 32, Nodes: 4096, Collection: 512, NumberBytes: orchestrator.MaxNumberBytes, Exponent: orchestrator.MaxNumberExponent})
	if err != nil {
		return time.Time{}, dispatchDenied()
	}
	scope := DispatchScope{Subject: s, Definition: d, Delegation: orchestrator.DelegationSubjects(ctx), Arguments: arguments}
	canonical, err := json.Marshal(scope)
	if err != nil {
		return time.Time{}, dispatchDenied()
	}
	digest := sha256.Sum256(canonical)
	input := dispatchRequest{DispatchScope: scope, InvocationID: id, ScopeSHA256: hex.EncodeToString(digest[:]), RequireWriteApproval: g.RequireWriteApproval, RequireDurableAudit: g.RequireDurableAudit}
	var raw json.RawMessage
	if err = g.Remote.call(ctx, "/dispatch-authorize", input, &raw, ""); err != nil {
		return time.Time{}, &orchestrator.Error{Code: "unavailable", Message: "dispatch authority unavailable"}
	}
	// Reject duplicates and excessive structure before decoding the narrow receipt.
	if _, err = jsonlimit.Decode(raw, jsonlimit.Limits{Bytes: 4096, Depth: 2, Nodes: 32, Collection: 8, NumberBytes: 32, Exponent: 0}); err != nil {
		return time.Time{}, dispatchDenied()
	}
	var receipt dispatchReceipt
	if !decodeDispatchReceipt(raw, &receipt) || !receipt.Allowed || receipt.InvocationID != id || receipt.ScopeSHA256 != input.ScopeSHA256 || !orchestrator.ValidText(receipt.AuthorizationRevision, orchestrator.MaxVersionBytes) || !receipt.ExpiresAt.After(time.Now()) || receipt.ExpiresAt.After(time.Now().Add(orchestrator.MaxDispatchGrantTTL)) || (d.Effect == "write" && g.RequireWriteApproval && !receipt.ApprovalConsumed) || (g.RequireDurableAudit && !receipt.AuditCommitted) {
		return time.Time{}, dispatchDenied()
	}
	return receipt.ExpiresAt, nil
}

func decodeDispatchReceipt(raw []byte, receipt *dispatchReceipt) bool {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(receipt) != nil {
		return false
	}
	return decoder.Decode(new(any)) == io.EOF
}
