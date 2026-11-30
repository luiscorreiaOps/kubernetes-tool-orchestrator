package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

// maxScheduleResponseBytes bounds one coordinator answer (20 schedules or 20
// runs with their text).
const maxScheduleResponseBytes = 256 << 10

// ScheduleRemote forwards GetSchedule calls of an API replica to the schedule
// coordinator. The coordinator authenticates the same user independently:
// it receives the verified runtime bearer and context headers, plus the
// service token that proves the call comes from a KTO replica.
type ScheduleRemote struct {
	url, tokenFile, environment string
	client                      *http.Client
}

// NewScheduleRemote builds the client. Redirects are never followed and no
// ambient proxy is used.
func NewScheduleRemote(coordinatorURL, tokenFile, environment string, outbound egress.Config) (*ScheduleRemote, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	if outbound.Configured() {
		policy, e := egress.New(outbound)
		if e != nil {
			return nil, e
		}
		policy.Apply(transport)
	}
	client := &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &ScheduleRemote{url: strings.TrimSuffix(coordinatorURL, "/") + "/v1/get-schedule", tokenFile: tokenFile, environment: environment, client: client}, nil
}

func scheduleUnavailable() error {
	return &orchestrator.Error{Code: "unavailable", Message: "schedule service unavailable"}
}

// Schedule implements orchestrator.ScheduleBackend.
func (r *ScheduleRemote) Schedule(ctx context.Context, s orchestrator.Subject, in orchestrator.ScheduleRequest) (orchestrator.ScheduleResponse, error) {
	authorization := orchestrator.RuntimeAuthorization(ctx)
	if authorization == "" {
		return orchestrator.ScheduleResponse{}, &orchestrator.Error{Code: "unauthorized", Message: "verified runtime bearer unavailable"}
	}
	token, e := orchestrator.ReadScheduleToken(r.tokenFile)
	if e != nil {
		return orchestrator.ScheduleResponse{}, scheduleUnavailable()
	}
	body, _ := json.Marshal(in)
	request, e := http.NewRequestWithContext(ctx, http.MethodPost, r.url, bytes.NewReader(body))
	if e != nil {
		return orchestrator.ScheduleResponse{}, scheduleUnavailable()
	}
	setContextHeaders(ctx, request.Header, s, Target{}, "")
	request.Header.Set("Authorization", authorization)
	request.Header.Set(orchestrator.ScheduleTokenHeader, string(token))
	if r.environment != "" {
		request.Header.Set("X-KTO-Environment", r.environment)
	}
	response, e := r.client.Do(request)
	if e != nil {
		if ctx.Err() != nil {
			return orchestrator.ScheduleResponse{}, ctx.Err()
		}
		return orchestrator.ScheduleResponse{}, scheduleUnavailable()
	}
	defer func() { _ = response.Body.Close() }()
	raw, e := io.ReadAll(io.LimitReader(response.Body, maxScheduleResponseBytes+1))
	if e != nil || len(raw) > maxScheduleResponseBytes {
		return orchestrator.ScheduleResponse{}, scheduleUnavailable()
	}
	switch response.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		return orchestrator.ScheduleResponse{}, &orchestrator.Error{Code: "unauthorized", Message: "the schedule service did not accept this caller"}
	case http.StatusTooManyRequests:
		return orchestrator.ScheduleResponse{}, &orchestrator.Error{Code: "overloaded", Message: "schedule service busy", RetryAfter: time.Second}
	default:
		return orchestrator.ScheduleResponse{}, scheduleUnavailable()
	}
	var out orchestrator.ScheduleResponse
	// Unknown fields are ignored so a newer coordinator does not break
	// replicas still on the previous version during a rolling upgrade.
	if json.Unmarshal(raw, &out) != nil || (!out.OK && out.Error == "") {
		return orchestrator.ScheduleResponse{}, scheduleUnavailable()
	}
	return out, nil
}
