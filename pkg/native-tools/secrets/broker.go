package secrets

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/ratelimit"
)

// Options are the service-wide settings a broker inherits.
type Options struct {
	// Outbound is the service outbound policy, used by backends that do not
	// set their own.
	Outbound egress.Config
	// Self is this replica's peer address when large_results peers are
	// configured; handles then name it so other replicas forward them here.
	Self string
}

type resolver interface {
	fetch(context.Context, AliasConfig) ([]byte, error)
}

type backend struct {
	kind     string
	resolver resolver
	timeout  time.Duration
}

// Broker implements orchestrator.SecretBroker over the operator catalog. It
// keeps no value: each one is fetched at dispatch and returned to the core.
type Broker struct {
	config   Config
	sealer   *sealer
	backends map[string]backend
	actors   *ratelimit.Keyed
	aliases  *ratelimit.Keyed
	mu       sync.Mutex
	outcomes map[[2]string]uint64
}

var _ orchestrator.SecretBroker = (*Broker)(nil)

// New validates nothing beyond ParseConfig; it reads the handle key and
// prepares one client per backend. AWS backends need workload identity.
func New(c Config, o Options) (*Broker, error) {
	key, e := readKeyFile(c.HandleKeyFile)
	if e != nil {
		return nil, e
	}
	defer clear(key)
	b := &Broker{config: c, sealer: newSealer(key, cmp.Or(c.ConsumedHandles, DefaultConsumedHandles)), backends: map[string]backend{}, outcomes: map[[2]string]uint64{}}
	b.sealer.owner = o.Self
	for id, config := range c.Backends {
		client, e := newClient(config, o.Outbound)
		if e != nil {
			return nil, fmt.Errorf("secrets.backends[%q]: %w", id, e)
		}
		var r resolver
		if config.Kind == KindVaultKV2 {
			r = newVault(config, client)
		} else if r, e = newAWS(config, client); e != nil {
			return nil, fmt.Errorf("secrets.backends[%q] requires workload identity: %w", id, e)
		}
		b.backends[id] = backend{kind: config.Kind, resolver: r, timeout: client.timeout}
	}
	b.actors = limiter(cmp.Or(c.ActorGrantsPerMinute, defaultActorGrants))
	b.aliases = limiter(cmp.Or(c.AliasGrantsPerMinute, defaultAliasGrants))
	return b, nil
}

func limiter(perMinute int) *ratelimit.Keyed {
	return ratelimit.New(float64(perMinute)/60, float64(max(1, perMinute/4)), 4096, nil)
}

// RequireAudit implements orchestrator.SecretBroker.
func (b *Broker) RequireAudit() bool { return b.config.RequiresAudit() }

// AdmitGrant limits grants per tenant actor and per tenant alias. The alias
// limit applies whether or not the alias exists.
func (b *Broker) AdmitGrant(s orchestrator.Subject, alias string) time.Duration {
	if wait := b.actors.Take(s.TenantID+"\x00"+s.ActorID, 1); wait > 0 {
		return wait
	}
	return b.aliases.Take(s.TenantID+"\x00"+alias, 1)
}

// Grant checks that the operator alias exists and allows the tool and its
// target, then seals a handle with the alias TTL.
func (b *Broker) Grant(_ context.Context, binding orchestrator.SecretBinding, _ string) (orchestrator.SecretGrant, error) {
	alias, ok := b.config.Aliases[binding.Alias]
	switch {
	case !ok:
		return orchestrator.SecretGrant{}, orchestrator.SecretError("alias_unknown")
	case !slices.Contains(alias.Tools, binding.ToolID):
		return orchestrator.SecretGrant{}, orchestrator.SecretError("tool_not_allowed")
	case !slices.Contains(alias.Targets, binding.Target):
		return orchestrator.SecretGrant{}, orchestrator.SecretError("target_not_allowed")
	}
	return b.sealer.seal(binding, time.Duration(cmp.Or(alias.TTLSeconds, DefaultTTLSeconds))*time.Second)
}

// Redeem consumes a handle once and checks its binding.
func (b *Broker) Redeem(_ context.Context, handle string, binding orchestrator.SecretBinding) (orchestrator.SecretClaim, error) {
	return b.sealer.redeem(handle, binding)
}

// Resolve fetches the alias value from its single backend, validates it as a
// header value and formats it. Nothing is cached.
func (b *Broker) Resolve(ctx context.Context, name string) (orchestrator.SecretHeader, error) {
	alias, ok := b.config.Aliases[name]
	if !ok {
		return orchestrator.SecretHeader{}, orchestrator.SecretError("alias_unknown")
	}
	source := b.backends[alias.Backend]
	work, cancel := context.WithTimeout(ctx, source.timeout)
	defer cancel()
	value, e := source.resolver.fetch(work, alias)
	if e == nil && !validValue(value) {
		clear(value)
		e = orchestrator.SecretError("value_invalid")
	}
	b.count(source.kind, e)
	if e != nil {
		return orchestrator.SecretHeader{}, e
	}
	if alias.Inject.Format == "bearer" {
		formatted := append([]byte("Bearer "), value...)
		clear(value)
		value = formatted
	}
	return orchestrator.SecretHeader{Name: http.CanonicalHeaderKey(alias.Inject.Header), Value: value}, nil
}

// validValue accepts printable ASCII without surrounding spaces, as a header
// value must be, of at most MaxSecretValueBytes.
func validValue(value []byte) bool {
	if len(value) == 0 || len(value) > orchestrator.MaxSecretValueBytes || value[0] == ' ' || value[len(value)-1] == ' ' {
		return false
	}
	for _, c := range value {
		if c < 0x20 || c > 0x7e {
			return false
		}
	}
	return true
}

func (b *Broker) count(kind string, e error) {
	outcome := "resolved"
	var failure *orchestrator.Error
	if errors.As(e, &failure) {
		outcome = failure.Reason
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.outcomes[[2]string{kind, outcome}]++
}

// WriteMetrics exposes resolutions by backend kind and controlled outcome;
// no label carries an alias, identity or source.
func (b *Broker) WriteMetrics(w io.Writer) {
	b.mu.Lock()
	keys := make([][2]string, 0, len(b.outcomes))
	for key := range b.outcomes {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i][0]+keys[i][1] < keys[j][0]+keys[j][1] })
	_, _ = io.WriteString(w, "# TYPE tool_orchestrator_secret_resolutions_total counter\n")
	for _, key := range keys {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_secret_resolutions_total{backend_kind=%q,outcome=%q} %d\n", key[0], key[1], b.outcomes[key])
	}
	b.mu.Unlock()
}
