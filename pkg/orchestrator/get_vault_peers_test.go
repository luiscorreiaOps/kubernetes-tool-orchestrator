package orchestrator

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

const peerHandleID = "0123456789abcdef"

// ownedBroker issues handles that name their owner replica, as the real
// broker does with peers.
type ownedBroker struct {
	*fakeBroker
	owner string
}

func (b *ownedBroker) Grant(ctx context.Context, binding SecretBinding, purpose string) (SecretGrant, error) {
	g, e := b.fakeBroker.Grant(ctx, binding, purpose)
	if e != nil {
		return g, e
	}
	routed := "kvh_" + base64.RawURLEncoding.EncodeToString([]byte(b.owner)) + "." + g.Handle[4:]
	b.mu.Lock()
	b.issued[routed] = b.issued[g.Handle]
	b.mu.Unlock()
	g.Handle = routed
	return g, nil
}

func (b *ownedBroker) Redeem(ctx context.Context, handle string, binding SecretBinding) (SecretClaim, error) {
	claim, e := b.fakeBroker.Redeem(ctx, handle, binding)
	if claim.Alias != "" {
		claim.HandleID = peerHandleID
	}
	return claim, e
}

func peerOptions(self string, peers LargeResultPeers) func(*Options) {
	return func(o *Options) {
		options := smallLargeOptions()
		options.Self, options.Peers = self, peers
		o.LargeResults = &options
	}
}

func tokenServer(c *Core) *Server {
	return &Server{Core: c, Auth: AuthenticatorFunc(func(_ context.Context, r *http.Request) (Subject, error) {
		if r.Header.Get(authorizationHeader) != runtimeToken {
			return Subject{}, errors.New("token")
		}
		return subject, nil
	})}
}

type vaultReplicas struct {
	owner       *Core
	ownerEvents *eventLog
	ownerServer *httptest.Server
	ownerHits   atomic.Int32
	front       *Server
	frontSeen   *secretExecution
	frontEvents *eventLog
	peers       *peerSet
}

// startVaultReplicas runs an owner replica behind a TLS peer listener and a
// front replica that confirms it as a peer.
func startVaultReplicas(t *testing.T) *vaultReplicas {
	t.Helper()
	v := &vaultReplicas{ownerServer: httptest.NewUnstartedServer(nil)}
	address := v.ownerServer.Listener.Addr().String()
	v.owner, _, v.ownerEvents = secretCore(t, newFakeBroker(), nil, peerOptions(address, &peerSet{}))
	v.owner.options.Secrets = &ownedBroker{fakeBroker: newFakeBroker(), owner: address}
	ownerHTTP := tokenServer(v.owner)
	v.ownerServer.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v.ownerHits.Add(1)
		ownerHTTP.ServeHTTP(w, FromPeerListener(r))
	})
	v.ownerServer.StartTLS()
	t.Cleanup(v.ownerServer.Close)
	v.peers = &peerSet{allowed: address}
	var core *Core
	core, v.frontSeen, v.frontEvents = secretCore(t, newFakeBroker(), nil, peerOptions("192.0.2.10:8080", v.peers))
	v.front = tokenServer(core)
	v.front.PeerClient = testTLSPeerClient(v.ownerServer)
	return v
}

func executeRequest(s *Server, handle string) *httptest.ResponseRecorder {
	body := `{"tool_id":"id-a","version":"1","arguments":{"message":"hello"},"secret_handles":["` + handle + `"]}`
	r := httptest.NewRequest("POST", "/v1/execute", strings.NewReader(body))
	r.Header.Set(authorizationHeader, runtimeToken)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestSecretHandleOwner(t *testing.T) {
	encode := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	cases := map[string]string{
		"kvh_" + encode("10.0.0.5:8443") + ".sealed": "10.0.0.5:8443",
		"kvh_sealedwithoutowner":                     "",
		"kvh_" + encode("evil.example:443") + ".x":   "",
		"kvh_!!!.sealed":                             "",
		"xyz_" + encode("10.0.0.5:8443") + ".sealed": "",
	}
	for handle, want := range cases {
		if got := SecretHandleOwner(handle); got != want {
			t.Fatal(handle, got)
		}
	}
}

func TestSecretHandleRedeemedOnceAtItsOwner(t *testing.T) {
	v := startVaultReplicas(t)
	g := grant(t, v.owner, subject, "billing")
	if SecretHandleOwner(g.Handle) != v.ownerServer.Listener.Addr().String() {
		t.Fatal("handle does not name its owner", g.Handle)
	}
	w := executeRequest(v.front, g.Handle)
	if w.Code != 200 || len(v.frontSeen.headers) != 1 || v.frontSeen.headers[0].Name != "X-Api-Key" || !strings.Contains(w.Body.String(), `"X-Api-Key":"[REDACTED]"`) {
		t.Fatal("forwarded redemption", w.Code, w.Body.String())
	}
	if got := strings.Join(components(v.ownerEvents), ","); !strings.Contains(got, "secret-consume:consumed_for_peer:") {
		t.Fatal("owner audit", got)
	}
	if got := eventsJSON(v.frontEvents); !strings.Contains(got, `"secret_handle_id":"`+peerHandleID+`"`) || !strings.Contains(got, "secret-resolve") {
		t.Fatal("front audit", got)
	}
	// The owner keeps the single-use set: a replay through any replica fails.
	if w = executeRequest(v.front, g.Handle); w.Code != 503 || v.frontSeen.calls.Load() != 1 {
		t.Fatal("replayed", w.Code)
	}
	if !strings.Contains(strings.Join(components(v.frontEvents), ","), "secret-consume:rejected:handle_replayed") {
		t.Fatal(components(v.frontEvents))
	}
	// The owner itself redeems its own handles locally.
	local := grant(t, v.owner, subject, "billing")
	if _, e := v.owner.Execute(t.Context(), subject, withHandles(local.Handle)); e != nil {
		t.Fatal("local redemption", e)
	}
}

func TestSecretHandleNeverForwardedToUnconfirmedOwners(t *testing.T) {
	v := startVaultReplicas(t)
	g := grant(t, v.owner, subject, "billing")
	v.peers.allowed = "192.0.2.99:8443"
	if w := executeRequest(v.front, g.Handle); w.Code != 503 || v.ownerHits.Load() != 0 {
		t.Fatal("unconfirmed owner contacted", w.Code)
	}
	v.peers.allowed = v.ownerServer.Listener.Addr().String()
	v.front.PeerClient = nil
	if w := executeRequest(v.front, g.Handle); w.Code != 503 || v.ownerHits.Load() != 0 {
		t.Fatal("forwarded without peer TLS", w.Code)
	}
	if !strings.Contains(strings.Join(components(v.frontEvents), ","), "secret-consume:rejected:instance_mismatch") {
		t.Fatal(components(v.frontEvents))
	}
	// The redeem route is never served outside the peer listener.
	for _, s := range []*Server{v.front, tokenServer(v.owner)} {
		r := httptest.NewRequest("POST", secretRedeemPath, strings.NewReader(`{}`))
		r.Header.Set(authorizationHeader, runtimeToken)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != 404 {
			t.Fatal("public redeem route", w.Code)
		}
	}
	plain, _ := serverFixture(t)
	r := FromPeerListener(httptest.NewRequest("POST", secretRedeemPath, strings.NewReader(`{}`)))
	w := httptest.NewRecorder()
	plain.ServeHTTP(w, r)
	if w.Code == 200 {
		t.Fatal("redeem served without secrets")
	}
}

func peerRedeem(t *testing.T, v *vaultReplicas, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest("POST", v.ownerServer.URL+secretRedeemPath, strings.NewReader(body))
	r.Header.Set(authorizationHeader, runtimeToken)
	w := httptest.NewRecorder()
	tokenServer(v.owner).ServeHTTP(w, FromPeerListener(r))
	return w
}

func TestSecretRedeemOwnerEndpoint(t *testing.T) {
	v := startVaultReplicas(t)
	g := grant(t, v.owner, subject, "billing")
	elsewhere := "kvh_" + base64.RawURLEncoding.EncodeToString([]byte("192.0.2.99:8443")) + ".x"
	for _, bad := range []string{`{`, `{"handle":"` + elsewhere + `","tool_id":"id-a","target":"t"}`, `{"handle":"` + g.Handle + `","tool_id":"","target":"t"}`, `{"handle":"` + g.Handle + `","tool_id":"id-a","version":"\u0000","target":"t"}`, `{"handle":"` + g.Handle + `","tool_id":"id-a","target":""}`, `{"handle":"","tool_id":"id-a","target":"t"}`} {
		if w := peerRedeem(t, v, bad); w.Code != 400 {
			t.Fatal(bad, w.Code, w.Body.String())
		}
	}
	// A mismatching binding burns the handle and answers only a reason.
	w := peerRedeem(t, v, `{"handle":"`+g.Handle+`","tool_id":"id-a","version":"1","target":"other"}`)
	if w.Code != 200 || w.Body.String() != `{"reason":"binding_mismatch"}`+"\n" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal(w.Code, w.Body.String())
	}
	// Without an audit reservation nothing is burned.
	audit := &reserver{}
	v.owner.options.Observer = audit
	v.owner.options.Secrets.(*ownedBroker).audit = true
	fresh := "kvh_" + base64.RawURLEncoding.EncodeToString([]byte(v.ownerServer.Listener.Addr().String())) + ".unknown"
	if w = peerRedeem(t, v, `{"handle":"`+fresh+`","tool_id":"id-a","version":"1","target":"t"}`); w.Body.String() != `{"reason":"audit_unavailable"}`+"\n" {
		t.Fatal(w.Body.String())
	}
}

func TestSecretPeerAnswersMapToSafeReasons(t *testing.T) {
	var status atomic.Int32
	var body atomic.Value
	fake := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(status.Load()))
		_, _ = io.WriteString(w, body.Load().(string))
	}))
	t.Cleanup(fake.Close)
	peer := secretPeer{client: testTLSPeerClient(fake), headers: http.Header{}}
	owner := fake.Listener.Addr().String()
	cases := []struct {
		status       int
		body, reason string
	}{
		{500, `{"alias":"billing","handle_id":"` + peerHandleID + `"}`, "owner_unavailable"},
		{200, `not json`, "owner_unavailable"},
		{200, `{"alias":"` + strings.Repeat("a", maxPeerRedeemBytes) + `"}`, "owner_unavailable"},
		{200, `{"reason":"handle_replayed"}`, "handle_replayed"},
		{200, `{"reason":"something new"}`, reasonInternal},
		{200, `{"alias":"Bad Alias","handle_id":"` + peerHandleID + `"}`, "owner_unavailable"},
		{200, `{"alias":"billing","handle_id":"short"}`, "owner_unavailable"},
		{200, `{"alias":"billing","handle_id":"0123456789abcdeg"}`, "owner_unavailable"},
		{200, `{"alias":"billing","handle_id":"0123456789ABCDEF"}`, "owner_unavailable"},
		{200, `{"alias":"billing","handle_id":"` + peerHandleID + `"}`, ""},
	}
	for _, test := range cases {
		status.Store(int32(test.status))
		body.Store(test.body)
		claim, e := peer.redeem(t.Context(), owner, peerRedeemRequest{Handle: "kvh_x"})
		if (test.reason == "") != (e == nil) || (e != nil && secretReason(e) != test.reason) {
			t.Fatal(test.body, claim, e)
		}
		if e == nil && (claim.Alias != "billing" || claim.HandleID != peerHandleID) {
			t.Fatal(claim)
		}
	}
	fake.Close()
	if _, e := peer.redeem(t.Context(), owner, peerRedeemRequest{}); secretReason(e) != "owner_unavailable" {
		t.Fatal(e)
	}
	encoded, _ := json.Marshal(peerRedeemRequest{Handle: "h", ToolID: "t", Version: "1", Target: "x"})
	if string(encoded) != `{"handle":"h","tool_id":"t","version":"1","target":"x"}` {
		t.Fatal(string(encoded))
	}
}
