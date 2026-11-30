package secrets

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// A handle is "kvh_" + base64url(nonce || AES-256-GCM(payload)). The payload
// is: format version, this process's instance ID, a 128-bit random handle ID,
// the expiry, a SHA-256 digest of the binding and the alias. Only this
// process can open it (key + instance), it cannot be forged or altered, and
// it reveals nothing to its holder. A replica with peers prefixes its own
// peer address, "kvh_" + base64url(owner) + "." + sealed, and binds it as
// associated data, so other replicas forward the handle to its owner.
const (
	handlePrefix       = "kvh_"
	handleVersion      = 1
	handleIDBytes      = 16
	instanceBytes      = 16
	nonceBytes         = 12
	digestBytes        = sha256.Size
	payloadFixed       = 1 + instanceBytes + handleIDBytes + 8 + digestBytes
	maxKeyFileBytes    = 256
	handleKeyBytes     = 32
	handleAssociation  = "kto-get-vault-handle-v1"
	handleFingerprintN = 8
)

// readKeyFile reads the handle key from a private regular file: base64 or
// hex text of exactly 32 bytes. Like other credential files of the service,
// it must not be group-writable nor readable by others.
func readKeyFile(name string) ([]byte, error) {
	file, e := os.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if e != nil {
		return nil, fmt.Errorf("secrets.handle_key_file unavailable")
	}
	defer func() { _ = file.Close() }()
	info, e := file.Stat()
	if e != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0037 != 0 {
		return nil, fmt.Errorf("secrets.handle_key_file must be a private regular file")
	}
	content, e := io.ReadAll(io.LimitReader(file, maxKeyFileBytes+1))
	defer clear(content)
	text := strings.TrimSpace(string(content))
	if e != nil || len(content) > maxKeyFileBytes {
		return nil, fmt.Errorf("secrets.handle_key_file exceeds envelope")
	}
	if key, e := base64.StdEncoding.DecodeString(text); e == nil && len(key) == handleKeyBytes {
		return key, nil
	}
	if key, e := hex.DecodeString(text); e == nil && len(key) == handleKeyBytes {
		return key, nil
	}
	return nil, fmt.Errorf("secrets.handle_key_file must hold 32 bytes as base64 or hex")
}

// sealer seals and redeems handles. consumed holds redeemed handle IDs until
// their expiry; it never evicts an unexpired ID, and when full of unexpired
// IDs every redemption fails closed.
type sealer struct {
	aead     cipher.AEAD
	instance [instanceBytes]byte
	now      func() time.Time
	random   io.Reader
	mu       sync.Mutex
	consumed map[[handleIDBytes]byte]time.Time
	capacity int
	// owner is this replica's peer address, empty without peers.
	owner string
}

func newSealer(key []byte, capacity int) *sealer {
	block, _ := aes.NewCipher(key)
	aead, _ := cipher.NewGCM(block)
	s := &sealer{aead: aead, now: time.Now, random: rand.Reader, consumed: map[[handleIDBytes]byte]time.Time{}, capacity: capacity}
	_, _ = rand.Read(s.instance[:])
	return s
}

// bindingDigest commits to every bound field with length prefixes, so no two
// bindings share an encoding.
func bindingDigest(b orchestrator.SecretBinding, alias string) [digestBytes]byte {
	hash := sha256.New()
	for _, field := range []string{b.Subject.TenantID, b.Subject.ActorID, b.Subject.AgentID, b.Subject.SessionID, b.ToolID, b.Version, b.Target, alias} {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(field)))
		hash.Write(size[:])
		hash.Write([]byte(field))
	}
	var digest [digestBytes]byte
	copy(digest[:], hash.Sum(nil))
	return digest
}

// fingerprint is the audit identity of a handle: a truncated hash of its
// random ID, which neither is nor reveals the handle.
func fingerprint(id []byte) string {
	sum := sha256.Sum256(append([]byte("kto-handle-id:"), id...))
	return hex.EncodeToString(sum[:handleFingerprintN])
}

func (s *sealer) seal(b orchestrator.SecretBinding, ttl time.Duration) (orchestrator.SecretGrant, error) {
	payload := make([]byte, payloadFixed, payloadFixed+len(b.Alias))
	payload[0] = handleVersion
	copy(payload[1:], s.instance[:])
	id := payload[1+instanceBytes : 1+instanceBytes+handleIDBytes]
	nonce := make([]byte, nonceBytes)
	if _, e := io.ReadFull(s.random, id); e != nil {
		return orchestrator.SecretGrant{}, orchestrator.SecretError("internal")
	}
	if _, e := io.ReadFull(s.random, nonce); e != nil {
		return orchestrator.SecretGrant{}, orchestrator.SecretError("internal")
	}
	expires := s.now().Add(ttl).Truncate(time.Second)
	binary.BigEndian.PutUint64(payload[1+instanceBytes+handleIDBytes:], uint64(expires.Unix()))
	digest := bindingDigest(b, b.Alias)
	copy(payload[1+instanceBytes+handleIDBytes+8:], digest[:])
	payload = append(payload, b.Alias...)
	sealed := s.aead.Seal(nonce, nonce, payload, association(s.owner))
	handle := handlePrefix + base64.RawURLEncoding.EncodeToString(sealed)
	if s.owner != "" {
		handle = handlePrefix + base64.RawURLEncoding.EncodeToString([]byte(s.owner)) + "." + handle[len(handlePrefix):]
	}
	return orchestrator.SecretGrant{Handle: handle, HandleID: fingerprint(id), Expires: expires}, nil
}

func association(owner string) []byte {
	if owner == "" {
		return []byte(handleAssociation)
	}
	return []byte(handleAssociation + "\x00" + owner)
}

// redeem opens a handle, burns it, and only then compares its binding, so a
// handle presented with any mismatching field can never be used again.
func (s *sealer) redeem(handle string, b orchestrator.SecretBinding) (orchestrator.SecretClaim, error) {
	encoded, ok := strings.CutPrefix(handle, handlePrefix)
	owner := ""
	if _, body, routed := strings.Cut(encoded, "."); routed {
		if owner = orchestrator.SecretHandleOwner(handle); owner == "" {
			return orchestrator.SecretClaim{}, orchestrator.SecretError("handle_invalid")
		}
		if owner != s.owner {
			return orchestrator.SecretClaim{}, orchestrator.SecretError("instance_mismatch")
		}
		encoded = body
	}
	sealed, e := base64.RawURLEncoding.DecodeString(encoded)
	if !ok || e != nil || len(sealed) < nonceBytes+payloadFixed+1+s.aead.Overhead() {
		return orchestrator.SecretClaim{}, orchestrator.SecretError("handle_invalid")
	}
	payload, e := s.aead.Open(nil, sealed[:nonceBytes], sealed[nonceBytes:], association(owner))
	if e != nil || payload[0] != handleVersion {
		return orchestrator.SecretClaim{}, orchestrator.SecretError("handle_invalid")
	}
	var id [handleIDBytes]byte
	copy(id[:], payload[1+instanceBytes:])
	claim := orchestrator.SecretClaim{Alias: string(payload[payloadFixed:]), HandleID: fingerprint(id[:])}
	if subtle.ConstantTimeCompare(payload[1:1+instanceBytes], s.instance[:]) != 1 {
		return claim, orchestrator.SecretError("instance_mismatch")
	}
	expires := time.Unix(int64(binary.BigEndian.Uint64(payload[1+instanceBytes+handleIDBytes:])), 0)
	now := s.now()
	if !now.Before(expires) {
		return claim, orchestrator.SecretError("handle_expired")
	}
	if e = s.consume(id, expires, now); e != nil {
		return claim, e
	}
	digest := bindingDigest(b, claim.Alias)
	if subtle.ConstantTimeCompare(payload[1+instanceBytes+handleIDBytes+8:payloadFixed], digest[:]) != 1 {
		return claim, orchestrator.SecretError("binding_mismatch")
	}
	return claim, nil
}

// consume records id atomically: of two concurrent redemptions only one wins.
func (s *sealer) consume(id [handleIDBytes]byte, expires, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, used := s.consumed[id]; used {
		return orchestrator.SecretError("handle_replayed")
	}
	if len(s.consumed) >= s.capacity {
		for key, until := range s.consumed {
			if !now.Before(until) {
				delete(s.consumed, key)
			}
		}
	}
	if len(s.consumed) >= s.capacity {
		return orchestrator.SecretError("consumed_capacity")
	}
	s.consumed[id] = expires
	return nil
}
