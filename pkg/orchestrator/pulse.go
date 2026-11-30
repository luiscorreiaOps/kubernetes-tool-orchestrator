package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/pulse"
)

// maxPulsePeers bounds how many replicas one pulse read consults.
const maxPulsePeers = 16

// Pulse returns the operational-health registry, or nil when it is disabled.
func (c *Core) Pulse() *pulse.Registry { return c.options.Pulse }

func (c *Core) attachPulse() {
	p := c.options.Pulse
	if p == nil {
		return
	}
	p.SetSaturation(c.saturation)
	if observer := c.options.Observer; observer != nil {
		p.SetObserver(func(t pulse.Transition) {
			observer.Observe(Event{Component: "pulse", Timestamp: t.At, Outcome: "pulse_state_changed", Resource: t.Resource, FromState: string(t.From), ToState: string(t.To), Reason: t.Reason})
		})
	}
}

func (c *Core) saturation() pulse.Saturation {
	return pulse.Saturation{Active: len(c.slots), Capacity: cap(c.slots), Admitted: len(c.pending), QueueCapacity: cap(c.pending), Closed: c.closed.Load()}
}

// recordPulse turns one dispatched execution into a health sample for the
// target's resource. Failures a caller can cause on purpose say nothing about
// the target's health and are not recorded: policy denials, envelope
// violations, missing runtime credentials, a cancelled request, and a 4xx or
// tool-level error answer to the caller's arguments or credential. Otherwise
// any runtime could mark a target shared with other tenants offline.
func (c *Core) recordPulse(ctx context.Context, target string, started time.Time, e error) {
	if c.options.Pulse == nil {
		return
	}
	if outcome, ok := pulseOutcome(ctx, e); ok {
		c.options.Pulse.RecordTarget(target, outcome, time.Since(started))
	}
}

func pulseOutcome(ctx context.Context, e error) (pulse.Outcome, bool) {
	if errors.Is(ctx.Err(), context.Canceled) {
		return 0, false
	}
	if ctx.Err() != nil {
		return pulse.OutcomeTimeout, true
	}
	if e == nil {
		return pulse.OutcomeOK, true
	}
	var answered interface{ HTTPStatus() int }
	if errors.As(e, &answered) {
		return answerOutcome(answered.HTTPStatus())
	}
	switch Code(e) {
	case codeTimeout:
		return pulse.OutcomeTimeout, true
	case codeOverloaded:
		return pulse.OutcomeRateLimited, true
	case codeUnavailable:
		return pulse.OutcomeUnavailable, true
	case codeForbidden, codeLimitExceeded, codeUnauthorized:
		return 0, false
	}
	return pulse.OutcomeError, true
}

// answerOutcome maps the HTTP status of a downstream answer. A 2xx with a tool
// error is a functional failure of a reachable target: counted as tool_error,
// not as unhealthy. A 4xx other than 408 and 429 answers the caller's own
// request and is not a sample.
func answerOutcome(status int) (pulse.Outcome, bool) {
	switch {
	case status == http.StatusRequestTimeout:
		return pulse.OutcomeTimeout, true
	case status == http.StatusTooManyRequests:
		return pulse.OutcomeRateLimited, true
	case status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout:
		return pulse.OutcomeUnavailable, true
	case status < 300:
		return pulse.OutcomeToolError, true
	case status >= 400 && status < 500:
		return 0, false
	}
	return pulse.OutcomeError, true
}

// downstreamStatusError carries the HTTP status of the answer that failed an
// execution. It keeps the executor's error, code and audit reason.
type downstreamStatusError struct {
	status int
	err    error
}

func (e *downstreamStatusError) Error() string   { return e.err.Error() }
func (e *downstreamStatusError) Unwrap() error   { return e.err }
func (e *downstreamStatusError) HTTPStatus() int { return e.status }

// WithDownstreamStatus annotates an executor error with the HTTP status of the
// downstream answer, so pulse does not count a rejection of the caller's own
// arguments or credential as a target failure. Executors pass 200 for a tool
// or JSON-RPC error inside a successful answer.
func WithDownstreamStatus(status int, err error) error {
	if err == nil {
		return nil
	}
	return &downstreamStatusError{status: status, err: err}
}

// pulsePeers lists the other current replicas when large-result peers are
// configured with a resolvable Service.
func (c *Core) pulsePeers(ctx context.Context) []string {
	if c.large == nil || c.large.options.Self == "" {
		return nil
	}
	lister, ok := c.large.options.Peers.(interface {
		Addresses(context.Context) []string
	})
	if !ok {
		return nil
	}
	out := []string{}
	for _, address := range lister.Addresses(ctx) {
		if address != c.large.options.Self && len(out) < maxPulsePeers {
			out = append(out, address)
		}
	}
	return out
}

func pulseFailure(e error) error {
	var p *pulse.Error
	if errors.As(e, &p) {
		return &Error{Code: p.Code, Message: p.Message, RetryAfter: p.RetryAfter}
	}
	return e
}
