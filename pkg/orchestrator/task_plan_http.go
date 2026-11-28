package orchestrator

import "net/http"

func (s *Server) executeTaskPlan(w http.ResponseWriter, r *http.Request, subject Subject) {
	if s.TaskPolicies == nil {
		respondError(w, fail(codeForbidden, "remote task plans are disabled"))
		return
	}
	var plan TaskPlan
	if e := decode(w, r, &plan); e != nil {
		respondError(w, e)
		return
	}
	policy, e := s.TaskPolicies.ResolveTaskPolicy(r.Context(), subject)
	if e != nil {
		respondError(w, fail(codeForbidden, "task plan policy unavailable"))
		return
	}
	results, e := s.Core.ExecutePlan(r.Context(), subject, plan, policy)
	if e != nil {
		respondError(w, e)
		return
	}
	send(w, 200, map[string]any{"results": results})
}
