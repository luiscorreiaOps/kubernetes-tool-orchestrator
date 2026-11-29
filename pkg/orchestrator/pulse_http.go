package orchestrator

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/pulse"
)

// forwardedPulseHeader marks a pulse read already sent by a replica, so the
// peer answers with its local view only. It grants nothing.
const forwardedPulseHeader = "X-KTO-Forwarded-Pulse"

const pulseToolName = "tool_orchestrator_pulse"

const maxPeerPulseBytes = 1 << 20

// PulseTool is the meta-tool listed only when pulse is enabled.
func PulseTool() Discovered {
	return Discovered{Entry: Entry{Name: pulseToolName, Description: "Check whether models, providers, MCP servers and tools are operational, degraded, offline or unknown. Pass group to get the recommended member of a fallback group, or resource_id for one resource."},
		Schema: json.RawMessage(`{"type":"object","properties":{"group":{"type":"string","minLength":1,"maxLength":64},"resource_id":{"type":"string","minLength":1,"maxLength":128}},"additionalProperties":false}`)}
}

var peerPulseClient = &http.Client{Timeout: 2 * time.Second, Transport: peerTransport(),
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func pulseDisabled() error { return fail("not_found", "pulse is not enabled") }

func (s *Server) pulseStatus(w http.ResponseWriter, r *http.Request) {
	view, e := s.pulseView(r, r.URL.Query().Get("group"))
	if e != nil {
		respondError(w, e)
		return
	}
	send(w, 200, view)
}

func (s *Server) pulseRecommend(w http.ResponseWriter, r *http.Request) {
	group := r.URL.Query().Get("group")
	if group == "" {
		respondError(w, fail(codeInvalidArguments, "group required"))
		return
	}
	view, e := s.pulseView(r, group)
	if e != nil {
		respondError(w, e)
		return
	}
	recommendation, _ := s.Core.Pulse().Recommend(view, group)
	send(w, 200, recommendation)
}

func (s *Server) pulseReport(w http.ResponseWriter, r *http.Request, subject Subject) error {
	registry := s.Core.Pulse()
	if registry == nil {
		return pulseDisabled()
	}
	var in struct {
		Samples []pulse.ReportSample `json:"samples"`
	}
	if e := decode(w, r, &in); e != nil {
		return e
	}
	accepted, e := registry.Report(pulse.Reporter{Tenant: subject.TenantID, Actor: subject.ActorID}, in.Samples)
	if e != nil {
		e = pulseFailure(e)
		if Code(e) == codeOverloaded {
			s.Limits.limited[limitPulseReport].Add(1)
		}
		return e
	}
	s.Core.reportUsage(subject, in.Samples)
	send(w, 200, map[string]int{"accepted": accepted})
	return nil
}

func (s *Server) rpcPulse(r *http.Request, arguments json.RawMessage) (any, error) {
	var in struct {
		Group      string `json:"group"`
		ResourceID string `json:"resource_id"`
	}
	if s.Core.Pulse() == nil || (len(arguments) > 0 && !strictJSON(arguments, &in)) {
		return nil, fail(codeInvalidArguments, "invalid pulse arguments")
	}
	view, e := s.pulseView(r, in.Group)
	if e != nil {
		return nil, e
	}
	out, e := s.Core.Pulse().Brief(view, in.Group, in.ResourceID)
	return out, pulseFailure(e)
}

// pulseView returns the local view merged with every current peer replica.
// A peer that does not answer marks the view partial.
func (s *Server) pulseView(r *http.Request, group string) (pulse.View, error) {
	registry := s.Core.Pulse()
	if registry == nil {
		return pulse.View{}, pulseDisabled()
	}
	view, e := registry.Local(group)
	if e != nil {
		return pulse.View{}, pulseFailure(e)
	}
	if r.Header.Get(forwardedPulseHeader) == "" {
		peers, partial := peerPulseViews(r, s.Core.pulsePeers(r.Context()), group)
		view = registry.Merge(view, peers)
		view.Partial = partial
	}
	registry.Summarize(&view)
	return view, nil
}

func peerPulseViews(r *http.Request, peers []string, group string) ([]pulse.View, bool) {
	views := make([]pulse.View, len(peers))
	failed := make([]bool, len(peers))
	var wait sync.WaitGroup
	for i, address := range peers {
		wait.Go(func() {
			view, e := peerPulseView(r, address, group)
			views[i], failed[i] = view, e != nil
		})
	}
	wait.Wait()
	out, partial := []pulse.View{}, false
	for i, view := range views {
		if failed[i] {
			partial = true
			continue
		}
		out = append(out, view)
	}
	return out, partial
}

func peerPulseView(r *http.Request, address, group string) (pulse.View, error) {
	target := "http://" + address + "/v1/pulse"
	if group != "" {
		target += "?group=" + url.QueryEscape(group)
	}
	request, e := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
	if e != nil {
		return pulse.View{}, e
	}
	request.Header.Set(authorizationHeader, r.Header.Get(authorizationHeader))
	request.Header.Set(forwardedPulseHeader, "1")
	for _, header := range contextHeaders {
		if value := r.Header.Get(header); value != "" {
			request.Header.Set(header, value)
		}
	}
	response, e := peerPulseClient.Do(request)
	if e != nil {
		return pulse.View{}, e
	}
	defer func() { _ = response.Body.Close() }()
	raw, e := io.ReadAll(io.LimitReader(response.Body, maxPeerPulseBytes))
	var view pulse.View
	if e != nil || response.StatusCode != http.StatusOK || json.Unmarshal(raw, &view) != nil {
		return pulse.View{}, fmt.Errorf("peer pulse view unavailable")
	}
	return view, nil
}
