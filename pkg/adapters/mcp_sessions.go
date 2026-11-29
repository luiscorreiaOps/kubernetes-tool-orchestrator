package adapters

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// SessionPool keeps initialized MCP sessions of one target open between calls
// of the same context, saving initialize and notifications/initialized on
// each execution. A session is reused only by the same tenant, actor, product
// agent and chat with the same credential; it is never shared between
// identities. Authorization and credential resolution still run on every
// call. Servers that return no session ID are not pooled.
type SessionPool struct {
	MaxSessions   int `json:"max_sessions"`
	IdleSeconds   int `json:"idle_seconds"`
	MaxAgeSeconds int `json:"max_age_seconds"`
}

const (
	maxPooledSessions = 1024
	maxSessionAge     = 3600
)

func validSessionPool(kind string, p *SessionPool) bool {
	return p == nil || (kind == targetKindMCP && p.MaxSessions >= 1 && p.MaxSessions <= maxPooledSessions &&
		p.IdleSeconds >= 1 && p.MaxAgeSeconds >= p.IdleSeconds && p.MaxAgeSeconds <= maxSessionAge)
}

type pooledSession struct {
	id       string
	version  string
	created  time.Time
	lastUsed time.Time
}

// mcpSessions holds idle sessions; a session taken by a call is removed until
// the call returns it, so one session never serves two calls at once.
type mcpSessions struct {
	mu       sync.Mutex
	config   SessionPool
	idle     map[string]pooledSession
	now      func() time.Time
	opened   atomic.Uint64
	reused   atomic.Uint64
	expired  atomic.Uint64
	dropped  atomic.Uint64
	notFound atomic.Uint64
}

func newMCPSessions(c SessionPool) *mcpSessions {
	return &mcpSessions{config: c, idle: map[string]pooledSession{}, now: time.Now}
}

// sessionKey binds a session to the target, the verified context and a digest
// of the credential, so a rotated credential never reuses an old session.
func sessionKey(target string, s orchestrator.Subject, credential string) string {
	h := sha256.New()
	for _, part := range []string{target, s.TenantID, s.ActorID, s.AgentID, s.SessionID, credential} {
		_, _ = fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (p *mcpSessions) usable(session pooledSession, now time.Time) bool {
	return now.Sub(session.lastUsed) < time.Duration(p.config.IdleSeconds)*time.Second &&
		now.Sub(session.created) < time.Duration(p.config.MaxAgeSeconds)*time.Second
}

// take removes and returns the idle session of key. An expired one is
// returned as stale so the caller, which holds the matching credential, can
// close it.
func (p *mcpSessions) take(key string) (session pooledSession, ok bool, stale string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	session, found := p.idle[key]
	if !found {
		return pooledSession{}, false, ""
	}
	delete(p.idle, key)
	if !p.usable(session, p.now()) {
		p.expired.Add(1)
		return pooledSession{}, false, session.id
	}
	p.reused.Add(1)
	return session, true, ""
}

// put returns a healthy session. When the pool is full, expired entries and
// then the least recently used one are dropped without a DELETE: the pool
// keeps no credentials, and the server's own idle timeout ends them.
func (p *mcpSessions) put(key string, session pooledSession) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	session.lastUsed = now
	if _, busy := p.idle[key]; busy {
		return false
	}
	if len(p.idle) >= p.config.MaxSessions {
		oldest := ""
		for k, s := range p.idle {
			if !p.usable(s, now) {
				delete(p.idle, k)
				p.expired.Add(1)
			} else if oldest == "" || s.lastUsed.Before(p.idle[oldest].lastUsed) {
				oldest = k
			}
		}
		if len(p.idle) >= p.config.MaxSessions {
			delete(p.idle, oldest)
			p.dropped.Add(1)
		}
	}
	p.idle[key] = session
	return true
}

func (p *mcpSessions) size() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}

// sessionNotFound is the MCP answer to a request with an unknown or expired
// session: the server did not process the call, so it is safe to open a new
// session and send the call once more.
func sessionNotFound(err error) bool {
	var status interface{ HTTPStatus() int }
	return errors.As(err, &status) && status.HTTPStatus() == http.StatusNotFound
}

// executePooledMCP runs tools/call on a pooled session when one is usable.
// Only a 404 (session unknown to the server) leads to a new session and a
// second send; any other failure discards the session and is returned, never
// retried, since its effect is uncertain.
func (x *ProxyExecutor) executePooledMCP(ctx context.Context, s orchestrator.Subject, t Target, d orchestrator.Definition, args json.RawMessage, credential string) (json.RawMessage, error) {
	pool := x.sessions[d.Target]
	key := sessionKey(d.Target, s, credential)
	session, ok, stale := pool.take(key)
	if stale != "" {
		x.closeMCPSession(ctx, s, t, credential, stale)
	}
	if ok {
		t.protocolVersion = session.version
		b, e := x.callMCPTool(ctx, s, t, d, args, credential, session.id)
		if !sessionNotFound(e) {
			x.release(ctx, pool, key, session, s, t, credential, e)
			return b, e
		}
		pool.notFound.Add(1)
	}
	id, version, e := x.openMCPSession(ctx, s, t, credential)
	if e != nil || id == "" {
		if e == nil && id == "" {
			// A server without sessions answers each call on its own.
			t.protocolVersion = version
			return x.callMCPTool(ctx, s, t, d, args, credential, "")
		}
		return nil, e
	}
	pool.opened.Add(1)
	now := pool.now()
	session = pooledSession{id: id, version: version, created: now}
	t.protocolVersion = version
	b, e := x.callMCPTool(ctx, s, t, d, args, credential, id)
	x.release(ctx, pool, key, session, s, t, credential, e)
	return b, e
}

// release keeps the session after a complete answer, including a tool or
// JSON-RPC error inside it; a transport failure or HTTP error closes it.
func (x *ProxyExecutor) release(ctx context.Context, pool *mcpSessions, key string, session pooledSession, s orchestrator.Subject, t Target, credential string, e error) {
	var status interface{ HTTPStatus() int }
	healthy := e == nil || (errors.As(e, &status) && status.HTTPStatus() == http.StatusOK)
	if healthy && pool.put(key, session) {
		return
	}
	x.closeMCPSession(ctx, s, t, credential, session.id)
}

// WriteMetrics exposes pooled MCP session counters per target.
func (x *ProxyExecutor) WriteMetrics(w io.Writer) {
	if len(x.sessions) == 0 {
		return
	}
	targets := slices.Sorted(maps.Keys(x.sessions))
	_, _ = io.WriteString(w, "# TYPE tool_orchestrator_mcp_sessions_total counter\n")
	for _, target := range targets {
		p := x.sessions[target]
		for _, event := range []struct {
			name  string
			value uint64
		}{{"opened", p.opened.Load()}, {"reused", p.reused.Load()}, {"expired", p.expired.Load()}, {"evicted", p.dropped.Load()}, {"not_found", p.notFound.Load()}} {
			_, _ = fmt.Fprintf(w, "tool_orchestrator_mcp_sessions_total{target=%q,event=%q} %d\n", target, event.name, event.value)
		}
	}
	_, _ = io.WriteString(w, "# TYPE tool_orchestrator_mcp_sessions_idle gauge\n")
	for _, target := range targets {
		_, _ = fmt.Fprintf(w, "tool_orchestrator_mcp_sessions_idle{target=%q} %d\n", target, x.sessions[target].size())
	}
}
