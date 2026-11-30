package orchestrator

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

// A handle granted by a replica with peers names its owner in clear:
// "kvh_" + base64url(owner address) + "." + sealed. The owner is bound to the
// sealed payload, so it cannot be changed; it is only a pod address.
const (
	secretHandlePrefix = "kvh_"
	// secretRedeemPath exists only on the mTLS peer listener.
	secretRedeemPath = "/v1/secrets/redeem"
	// maxPeerRedeemBytes bounds the owner's answer.
	maxPeerRedeemBytes = 4 << 10
)

// SecretHandleOwner returns the peer address a handle names, or "" when the
// handle names none or is malformed.
func SecretHandleOwner(handle string) string {
	encoded, ok := strings.CutPrefix(handle, secretHandlePrefix)
	head, _, routed := strings.Cut(encoded, ".")
	if !ok || !routed {
		return ""
	}
	owner, e := base64.RawURLEncoding.DecodeString(head)
	if e != nil || !validPeerAddress(string(owner)) {
		return ""
	}
	return string(owner)
}

type peerListenerKey struct{}
type secretPeerKey struct{}

// FromPeerListener marks a request received on the mTLS peer listener. Only
// the peer listener calls it; a remote client cannot set a context value.
func FromPeerListener(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), peerListenerKey{}, true))
}

func fromPeerListener(ctx context.Context) bool {
	marked, _ := ctx.Value(peerListenerKey{}).(bool)
	return marked
}

// secretPeer forwards a redemption to the owner replica with the caller's own
// credential and context headers, so the owner authenticates the caller again.
type secretPeer struct {
	client  *http.Client
	headers http.Header
}

// withSecretPeer lets executions of this request redeem handles of other
// replicas. It is set only with secrets and an mTLS peer client.
func (s *Server) withSecretPeer(r *http.Request) *http.Request {
	if s.PeerClient == nil || !s.Core.SecretsEnabled() || fromPeerListener(r.Context()) {
		return r
	}
	headers := http.Header{}
	for _, name := range append([]string{authorizationHeader}, contextHeaders...) {
		if value := r.Header.Get(name); value != "" {
			headers.Set(name, value)
		}
	}
	return r.WithContext(context.WithValue(r.Context(), secretPeerKey{}, secretPeer{client: s.PeerClient, headers: headers}))
}

type peerRedeemRequest struct {
	Handle  string `json:"handle"`
	ToolID  string `json:"tool_id"`
	Version string `json:"version"`
	Target  string `json:"target"`
}

type peerRedeemAnswer struct {
	Alias    string `json:"alias,omitempty"`
	HandleID string `json:"handle_id,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// redeemHandle consumes a handle on this replica, or once on its owner after
// confirming the owner is a current peer. The value is never transferred:
// the owner only burns the handle and returns its alias; this replica then
// resolves the alias itself.
func (c *Core) redeemHandle(ctx context.Context, handle string, b SecretBinding) (SecretClaim, error) {
	owner := SecretHandleOwner(handle)
	if owner == "" || owner == c.LargeResultSelf() {
		return c.options.Secrets.Redeem(ctx, handle, b)
	}
	peer, ok := ctx.Value(secretPeerKey{}).(secretPeer)
	if !ok || !c.LargeResultPeer(ctx, owner) {
		return SecretClaim{}, SecretError("instance_mismatch")
	}
	return peer.redeem(ctx, owner, peerRedeemRequest{Handle: handle, ToolID: b.ToolID, Version: b.Version, Target: b.Target})
}

func (p secretPeer) redeem(ctx context.Context, owner string, in peerRedeemRequest) (SecretClaim, error) {
	body, _ := json.Marshal(in)
	// owner is a validated IP:port, so the request is always well formed.
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+owner+secretRedeemPath, bytes.NewReader(body))
	request.Header = p.headers.Clone()
	request.Header.Set("Content-Type", "application/json")
	response, e := p.client.Do(request)
	if e != nil {
		return SecretClaim{}, SecretError("owner_unavailable")
	}
	defer func() { _ = response.Body.Close() }()
	raw, e := io.ReadAll(io.LimitReader(response.Body, maxPeerRedeemBytes+1))
	var answer peerRedeemAnswer
	if e != nil || len(raw) > maxPeerRedeemBytes || response.StatusCode != http.StatusOK || json.Unmarshal(raw, &answer) != nil {
		return SecretClaim{}, SecretError("owner_unavailable")
	}
	claim := SecretClaim{Alias: answer.Alias, HandleID: answer.HandleID}
	if answer.Reason != "" {
		if !SecretReasons[answer.Reason] {
			answer.Reason = reasonInternal
		}
		return claim, SecretError(answer.Reason)
	}
	if !ValidSecretAlias(claim.Alias) || !validHandleID(claim.HandleID) {
		return SecretClaim{}, SecretError("owner_unavailable")
	}
	return claim, nil
}

func validHandleID(id string) bool {
	if len(id) != 16 {
		return false
	}
	for _, c := range id {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// redeemForPeer is the owner side, reachable only on the peer listener: the
// caller was authenticated again by this replica, the handle must name this
// replica, and the consumption is audited here before the handle is burned.
func (s *Server) redeemForPeer(w http.ResponseWriter, r *http.Request, subject Subject) error {
	var in peerRedeemRequest
	if e := decode(w, r, &in); e != nil {
		return e
	}
	self := s.Core.LargeResultSelf()
	if !ValidText(in.Handle, MaxSecretHandleBytes) || !ValidText(in.ToolID, MaxIdentifierBytes) || (in.Version != "" && !ValidText(in.Version, MaxVersionBytes)) || !ValidText(in.Target, MaxIdentifierBytes) || self == "" || SecretHandleOwner(in.Handle) != self {
		return fail(codeInvalidArguments, "invalid secret redemption")
	}
	binding := SecretBinding{Subject: subject, ToolID: in.ToolID, Version: in.Version, Target: in.Target}
	claim, e := s.Core.redeemForPeer(r.Context(), subject, binding, in.Handle)
	answer := peerRedeemAnswer{Alias: claim.Alias, HandleID: claim.HandleID}
	if e != nil {
		answer = peerRedeemAnswer{Reason: secretReason(e)}
	}
	w.Header().Set("Cache-Control", "no-store")
	send(w, 200, answer)
	return nil
}

func (c *Core) redeemForPeer(ctx context.Context, s Subject, b SecretBinding, handle string) (SecretClaim, error) {
	emit, ok := c.secretEmitter()
	if !ok {
		return SecretClaim{}, SecretError("audit_unavailable")
	}
	claim, e := c.options.Secrets.Redeem(ctx, handle, b)
	b.Alias = claim.Alias
	if e != nil {
		emit(c.secretEvent(ctx, secretConsumeComponent, s, b, claim.HandleID, "rejected", secretReason(e)))
		return SecretClaim{}, e
	}
	emit(c.secretEvent(ctx, secretConsumeComponent, s, b, claim.HandleID, "consumed_for_peer", ""))
	return claim, nil
}
