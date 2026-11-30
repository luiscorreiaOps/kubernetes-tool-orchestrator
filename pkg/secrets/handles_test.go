package secrets

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func secretErrorReason(e error) string {
	var failure *orchestrator.Error
	if errors.As(e, &failure) && failure.Code == "unavailable" {
		return failure.Reason
	}
	return "not a secret error"
}

var boundSubject = orchestrator.Subject{TenantID: "tenant-a", ActorID: "user-a", AgentID: "agent-a", SessionID: "chat-a"}

func binding() orchestrator.SecretBinding {
	return orchestrator.SecretBinding{Subject: boundSubject, ToolID: tool, Version: "1", Target: target, Alias: "billing"}
}

func testSealer(t *testing.T, capacity int) (*sealer, []byte) {
	t.Helper()
	key, e := readKeyFile(keyFile(t))
	if e != nil {
		t.Fatal(e)
	}
	return newSealer(key, capacity), key
}

func sealed(t *testing.T, s *sealer, b orchestrator.SecretBinding, ttl time.Duration) orchestrator.SecretGrant {
	t.Helper()
	g, e := s.seal(b, ttl)
	if e != nil || !strings.HasPrefix(g.Handle, "kvh_") || len(g.HandleID) != 16 || strings.Contains(g.Handle, b.Alias) || strings.Contains(g.Handle, b.Subject.TenantID) {
		t.Fatal("seal", g, e)
	}
	return g
}

func TestReadKeyFile(t *testing.T) {
	key := strings.Repeat("ab", 32)
	if k, e := readKeyFile(writeFile(t, "hex.key", key, 0o400)); e != nil || hex.EncodeToString(k) != key {
		t.Fatal("hex key", e)
	}
	directory := t.TempDir()
	for name, path := range map[string]string{
		"missing":        filepath.Join(directory, "missing"),
		"directory":      directory,
		"world-readable": writeFile(t, "open.key", base64.StdEncoding.EncodeToString(make([]byte, 32)), 0o644),
		"group-writable": writeFile(t, "gw.key", base64.StdEncoding.EncodeToString(make([]byte, 32)), 0o660),
		"too large":      writeFile(t, "big.key", strings.Repeat("A", 300), 0o600),
		"short key":      writeFile(t, "short.key", base64.StdEncoding.EncodeToString(make([]byte, 16)), 0o600),
		"not encoded":    writeFile(t, "text.key", "correct horse battery staple", 0o600),
	} {
		if _, e := readKeyFile(path); e == nil {
			t.Fatal("accepted key file:", name)
		}
	}
	if _, e := New(Config{HandleKeyFile: filepath.Join(directory, "missing")}, Options{}); e == nil {
		t.Fatal("broker without key")
	}
	_ = os.Remove(filepath.Join(directory, "missing"))
}

// TestHandleBindingMismatchesAreRefusedAndBurned covers cross-tenant,
// cross-actor, cross-agent, cross-chat, wrong tool, wrong version and wrong
// target: each is refused, and the handle can never be used afterwards.
func TestHandleBindingMismatchesAreRefusedAndBurned(t *testing.T) {
	s, _ := testSealer(t, 64)
	mismatches := map[string]func(*orchestrator.SecretBinding){
		"cross-tenant":  func(b *orchestrator.SecretBinding) { b.Subject.TenantID = "tenant-b" },
		"cross-actor":   func(b *orchestrator.SecretBinding) { b.Subject.ActorID = "user-b" },
		"cross-agent":   func(b *orchestrator.SecretBinding) { b.Subject.AgentID = "agent-b" },
		"cross-chat":    func(b *orchestrator.SecretBinding) { b.Subject.SessionID = "chat-b" },
		"wrong tool":    func(b *orchestrator.SecretBinding) { b.ToolID = "billing.refund" },
		"wrong version": func(b *orchestrator.SecretBinding) { b.Version = "2" },
		"wrong target":  func(b *orchestrator.SecretBinding) { b.Target = "attacker" },
		// Field boundaries are length-prefixed: shifting bytes between two
		// fields is a different binding.
		"shifted fields": func(b *orchestrator.SecretBinding) { b.Subject.TenantID, b.Subject.ActorID = "tenant-au", "ser-a" },
	}
	for name, change := range mismatches {
		g := sealed(t, s, binding(), time.Minute)
		other := binding()
		change(&other)
		other.Alias = ""
		if _, e := s.redeem(g.Handle, other); reason(e) != "binding_mismatch" {
			t.Fatal(name, e)
		}
		exact := binding()
		exact.Alias = ""
		if _, e := s.redeem(g.Handle, exact); reason(e) != "handle_replayed" {
			t.Fatal(name, "mismatching handle was not burned", e)
		}
	}
	g := sealed(t, s, binding(), time.Minute)
	exact := binding()
	exact.Alias = ""
	claim, e := s.redeem(g.Handle, exact)
	if e != nil || claim.Alias != "billing" || claim.HandleID != g.HandleID {
		t.Fatal(claim, e)
	}
	if _, e = s.redeem(g.Handle, exact); reason(e) != "handle_replayed" {
		t.Fatal("replay", e)
	}
}

func TestHandleExpiryTamperingAndInstance(t *testing.T) {
	s, key := testSealer(t, 64)
	now := time.Now()
	s.now = func() time.Time { return now }
	exact := binding()
	exact.Alias = ""
	g := sealed(t, s, binding(), 10*time.Second)
	now = now.Add(11 * time.Second)
	if _, e := s.redeem(g.Handle, exact); reason(e) != "handle_expired" {
		t.Fatal(e)
	}
	g = sealed(t, s, binding(), time.Minute)
	raw, _ := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(g.Handle, "kvh_"))
	for i := range raw {
		tampered := append([]byte(nil), raw...)
		tampered[i] ^= 0x01
		if _, e := s.redeem("kvh_"+base64.RawURLEncoding.EncodeToString(tampered), exact); reason(e) != "handle_invalid" {
			t.Fatal("tampered byte accepted", i, e)
		}
	}
	for _, bad := range []string{"", "kvh_", "kvh_***", "kvx_" + strings.TrimPrefix(g.Handle, "kvh_"), "kvh_" + base64.RawURLEncoding.EncodeToString(raw[:40])} {
		if _, e := s.redeem(bad, exact); reason(e) != "handle_invalid" {
			t.Fatal(bad, e)
		}
	}
	// A handle from a previous process (same key, other instance) is refused.
	restarted := newSealer(key, 64)
	if _, e := restarted.redeem(g.Handle, exact); reason(e) != "instance_mismatch" {
		t.Fatal(e)
	}
	// A payload of another format version is refused even when authentic.
	payload := make([]byte, payloadFixed+len("billing"))
	payload[0] = handleVersion + 1
	copy(payload[1:], s.instance[:])
	binary.BigEndian.PutUint64(payload[1+instanceBytes+handleIDBytes:], uint64(now.Add(time.Minute).Unix()))
	nonce := make([]byte, nonceBytes)
	forged := s.aead.Seal(nonce, nonce, payload, []byte(handleAssociation))
	if _, e := s.redeem("kvh_"+base64.RawURLEncoding.EncodeToString(forged), exact); reason(e) != "handle_invalid" {
		t.Fatal(e)
	}
}

func TestConcurrentDoubleConsumeHasOneWinner(t *testing.T) {
	s, _ := testSealer(t, 64)
	g := sealed(t, s, binding(), time.Minute)
	exact := binding()
	exact.Alias = ""
	var wins, replays atomic.Int32
	var group sync.WaitGroup
	for range 64 {
		group.Go(func() {
			if _, e := s.redeem(g.Handle, exact); e == nil {
				wins.Add(1)
			} else if reason(e) == "handle_replayed" {
				replays.Add(1)
			}
		})
	}
	group.Wait()
	if wins.Load() != 1 || replays.Load() != 63 {
		t.Fatal(wins.Load(), replays.Load())
	}
}

func TestConsumedSetEvictsOnlyExpiredHandles(t *testing.T) {
	s, _ := testSealer(t, 1)
	now := time.Now()
	s.now = func() time.Time { return now }
	exact := binding()
	exact.Alias = ""
	short := sealed(t, s, binding(), 10*time.Second)
	long := sealed(t, s, binding(), 300*time.Second)
	if _, e := s.redeem(short.Handle, exact); e != nil {
		t.Fatal(e)
	}
	if _, e := s.redeem(long.Handle, exact); reason(e) != "consumed_capacity" {
		t.Fatal("evicted an unexpired handle", e)
	}
	now = now.Add(20 * time.Second)
	if _, e := s.redeem(long.Handle, exact); e != nil {
		t.Fatal(e)
	}
}

type failingReader struct{ left int }

func (r *failingReader) Read(p []byte) (int, error) {
	if r.left <= 0 {
		return 0, io.ErrUnexpectedEOF
	}
	n := min(len(p), r.left)
	r.left -= n
	return n, nil
}

func TestSealFailsClosedWithoutRandomness(t *testing.T) {
	s, _ := testSealer(t, 1)
	for _, left := range []int{0, handleIDBytes} {
		s.random = &failingReader{left: left}
		if _, e := s.seal(binding(), time.Minute); reason(e) != "internal" {
			t.Fatal(left, e)
		}
	}
}

// FuzzRedeemRejectsForgedHandles: no input that the sealer did not produce
// is ever accepted, and parsing never panics.
func FuzzRedeemRejectsForgedHandles(f *testing.F) {
	key := make([]byte, handleKeyBytes)
	s := newSealer(key, 16)
	g, _ := s.seal(binding(), time.Minute)
	f.Add(g.Handle)
	f.Add("kvh_")
	f.Add("kvh_" + strings.Repeat("A", 120))
	exact := binding()
	exact.Alias = ""
	f.Fuzz(func(t *testing.T, handle string) {
		if handle == g.Handle {
			return
		}
		if _, e := s.redeem(handle, exact); e == nil {
			t.Fatal("forged handle accepted", handle)
		}
	})
}

func TestHandlesNameTheirOwnerReplica(t *testing.T) {
	s, key := testSealer(t, 64)
	s.owner = "10.0.0.5:8443"
	g := sealed(t, s, binding(), time.Minute)
	if orchestrator.SecretHandleOwner(g.Handle) != s.owner {
		t.Fatal("owner not named", g.Handle)
	}
	encoded := strings.TrimPrefix(g.Handle, "kvh_")
	_, body, _ := strings.Cut(encoded, ".")
	// Another replica, even with the same key, refuses it without opening it.
	other := newSealer(key, 64)
	other.owner = "10.0.0.6:8443"
	if _, e := other.redeem(g.Handle, binding()); secretErrorReason(e) != "instance_mismatch" {
		t.Fatal(e)
	}
	// The owner is bound: renaming it to the redeeming replica fails to open.
	renamed := "kvh_" + base64.RawURLEncoding.EncodeToString([]byte(other.owner)) + "." + body
	if _, e := other.redeem(renamed, binding()); secretErrorReason(e) != "handle_invalid" {
		t.Fatal(e)
	}
	// Dropping the owner or corrupting it is invalid.
	for _, bad := range []string{"kvh_" + body, "kvh_!!." + body} {
		if _, e := s.redeem(bad, binding()); secretErrorReason(e) != "handle_invalid" {
			t.Fatal(bad, e)
		}
	}
	if claim, e := s.redeem(g.Handle, binding()); e != nil || claim.Alias != "billing" {
		t.Fatal(claim, e)
	}
	// A replica without peers never opens a handle that names an owner.
	plain := newSealer(key, 64)
	if _, e := plain.redeem(g.Handle, binding()); secretErrorReason(e) != "instance_mismatch" {
		t.Fatal(e)
	}
}
