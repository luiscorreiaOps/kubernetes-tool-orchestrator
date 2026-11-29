package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"sync"
	"time"
)

const MaxBatchEventBytes = MaxResultBytes + MaxRequestEnvelopeBytes

type BatchInvocation struct {
	CallID       string `json:"call_id"`
	InvocationID string `json:"invocation_id"`
}

// BatchEvent carries only a protected result, controlled error, or correlation.
// An end event is required to distinguish completion from a truncated stream.
type BatchEvent struct {
	Type      string            `json:"type"`
	BatchID   string            `json:"batch_id"`
	Calls     []BatchInvocation `json:"calls,omitempty"`
	Item      *BatchResult      `json:"item,omitempty"`
	Completed int               `json:"completed,omitempty"`
}

type batchEventKey struct{}
type batchEventCall struct {
	call BatchCall
	ctx  context.Context
	id   string
}

func (c *Core) batchTimeout(count int) time.Duration {
	workers := min(count, c.options.BatchParallelism)
	waves := (count + workers - 1) / workers
	return min(c.options.Timeout*time.Duration(waves), MaxTimeoutSeconds*time.Second)
}

// ExecuteBatchEvents preflights the whole batch without dispatching, then emits
// results by completion. Each Execute revalidates policy and consumes its own
// optional dispatch approval. The caller must bound and cancel a blocked emit.
// Errors after start mean incomplete delivery, never permission to retry effects.
func (c *Core) ExecuteBatchEvents(ctx context.Context, s Subject, calls []BatchCall, emit func(context.Context, BatchEvent) error) error {
	if !s.Valid() {
		return fail(codeUnauthorized, "verified execution context required")
	}
	if emit == nil {
		return fail(codeInvalidArguments, "batch event receiver required")
	}
	if err := validateBatch(calls); err != nil {
		return err
	}
	work, cancel := context.WithTimeout(ctx, c.batchTimeout(len(calls)))
	defer cancel()
	copied := make([]BatchCall, len(calls))
	for i, call := range calls {
		if !ValidText(call.ToolID, MaxIdentifierBytes) || !ValidText(call.Version, MaxVersionBytes) || len(call.Arguments) == 0 || len(call.Arguments) > MaxArgumentBytes {
			return fail(codeInvalidArguments, "tool_id, discovered version and arguments required")
		}
		copied[i] = call
		copied[i].Arguments = append(json.RawMessage(nil), call.Arguments...)
		if work.Err() != nil {
			return fail(codeTimeout, executionDeadlineMessage)
		}
		if err := c.CheckInvocation(work, s, copied[i].Call); err != nil {
			return err
		}
	}
	if work.Err() != nil {
		return fail(codeTimeout, executionDeadlineMessage)
	}
	batchID := rand.Text()
	work = context.WithValue(work, batchEventKey{}, batchID)
	prepared := make([]batchEventCall, len(copied))
	ids := make([]BatchInvocation, len(copied))
	for i, call := range copied {
		invocation, id := newInvocation(work)
		prepared[i] = batchEventCall{call: call, ctx: invocation, id: id}
		ids[i] = BatchInvocation{CallID: call.CallID, InvocationID: id}
	}
	if err := emit(work, BatchEvent{Type: "start", BatchID: batchID, Calls: append([]BatchInvocation(nil), ids...)}); err != nil {
		return err
	}
	if work.Err() != nil {
		return fail(codeTimeout, executionDeadlineMessage)
	}
	workers := min(len(copied), c.options.BatchParallelism)
	results := make(chan BatchResult, workers)
	jobs := make(chan int, len(copied))
	for i := range copied {
		jobs <- i
	}
	close(jobs)
	var group sync.WaitGroup
	for range workers {
		group.Go(func() { c.runBatchEventWorker(work, s, prepared, jobs, results) })
	}
	// Workers do not close results: a canceled consumer may return before a
	// non-cooperative trusted executor stops. Global Core admission still bounds it.
	for completed := 0; completed < len(copied); completed++ {
		select {
		case item := <-results:
			if err := emitBatchEventResult(work, emit, BatchEvent{Type: "result", BatchID: batchID, Item: &item}); err != nil {
				return err
			}
		case <-work.Done():
			return fail(codeTimeout, executionDeadlineMessage)
		}
	}
	group.Wait()
	if work.Err() != nil {
		return fail(codeTimeout, executionDeadlineMessage)
	}
	return emit(work, BatchEvent{Type: "end", BatchID: batchID, Completed: len(copied)})
}

func (c *Core) runBatchEventWorker(work context.Context, s Subject, prepared []batchEventCall, jobs <-chan int, results chan<- BatchResult) {
	for i := range jobs {
		if work.Err() != nil {
			return
		}
		call := prepared[i]
		output, err := c.Execute(call.ctx, s, call.call.Call)
		item := BatchResult{CallID: call.call.CallID, InvocationID: call.id, Result: output}
		if err != nil {
			item.Error = &CallFailure{Code: Code(err), Message: err.Error()}
		}
		select {
		case results <- item:
		case <-work.Done():
			return
		}
	}
}

func emitBatchEventResult(ctx context.Context, emit func(context.Context, BatchEvent) error, event BatchEvent) error {
	if ctx.Err() != nil {
		return fail(codeTimeout, executionDeadlineMessage)
	}
	return emit(ctx, event)
}
