package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
)

const batchEventWriteTimeout = 2 * time.Second

func decodeBatchEvents(w http.ResponseWriter, r *http.Request) ([]BatchCall, error) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxRequestBodyBytes))
	if err != nil {
		return nil, requestDecodeError(err, "invalid batch request")
	}
	if _, err = jsonlimit.Decode(raw, jsonlimit.Limits{Bytes: MaxRequestBodyBytes, Depth: 40, Nodes: 1 << 17, Collection: 512, NumberBytes: MaxNumberBytes, Exponent: MaxNumberExponent}); err != nil {
		return nil, fail(codeInvalidArguments, "invalid batch request JSON")
	}
	var input struct {
		Calls []BatchCall `json:"calls"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil {
		return nil, fail(codeInvalidArguments, "invalid batch request fields")
	}
	if err = validateBatch(input.Calls); err != nil {
		return nil, err
	}
	return input.Calls, nil
}

func (s *Server) executeBatchEvents(w http.ResponseWriter, r *http.Request, subject Subject) {
	if !s.BatchEventsEnabled {
		http.NotFound(w, r)
		return
	}
	calls, err := decodeBatchEvents(w, r)
	if err != nil {
		respondError(w, err)
		return
	}
	if _, ok := w.(http.Flusher); !ok {
		respondError(w, fail(codeUnavailable, "batch event transport unavailable"))
		return
	}
	work, cancel := context.WithTimeout(r.Context(), s.Core.batchTimeout(len(calls)))
	defer cancel()
	deadline, _ := work.Deadline()
	controller := http.NewResponseController(w)
	if controller.SetWriteDeadline(deadline) != nil {
		respondError(w, fail(codeUnavailable, "batch event transport unavailable"))
		return
	}
	writer := &batchEventWriter{writer: w, controller: controller, bytesLeft: MaxBatchEventBytes * (MaxBatchCalls + 2)}
	err = s.Core.ExecuteBatchEvents(work, subject, calls, writer.emit)
	if err != nil && !writer.started {
		_ = controller.SetWriteDeadline(time.Now().Add(batchEventWriteTimeout))
		respondError(w, err)
	}
	// After start, EOF without end signals incomplete delivery. Do not append
	// unrelated JSON errors or retry operations with potentially unknown effects.
}

type batchEventWriter struct {
	writer     http.ResponseWriter
	controller *http.ResponseController
	started    bool
	bytesLeft  int
}

func (w *batchEventWriter) emit(ctx context.Context, event BatchEvent) error {
	raw, err := json.Marshal(event)
	if err != nil || len(raw)+1 > MaxBatchEventBytes || len(raw)+1 > w.bytesLeft {
		return fail(codeLimitExceeded, "batch event envelope exceeded")
	}
	deadline, _ := ctx.Deadline()
	if err = w.controller.SetWriteDeadline(minWriteDeadline(deadline)); err != nil {
		return fail(codeUnavailable, "batch event transport unavailable")
	}
	if !w.started {
		w.writer.Header().Set("Content-Type", "application/x-ndjson")
		w.writer.Header().Set("Cache-Control", "no-store, no-transform")
		w.writer.Header().Set("X-Tool-Batch-ID", event.BatchID)
		w.started = true
	}
	raw = append(raw, '\n')
	n, err := w.writer.Write(raw)
	if err != nil || n != len(raw) {
		return fail(codeUnavailable, "batch event delivery interrupted")
	}
	w.bytesLeft -= n
	if w.controller.Flush() != nil {
		return fail(codeUnavailable, "batch event delivery interrupted")
	}
	return nil
}

func minWriteDeadline(deadline time.Time) time.Time {
	next := time.Now().Add(batchEventWriteTimeout)
	if !deadline.IsZero() && deadline.Before(next) {
		return deadline
	}
	return next
}
