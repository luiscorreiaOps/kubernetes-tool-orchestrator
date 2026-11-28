package orchestrator

import (
	"context"
	"encoding/json"
	"sync"
	"time"
)

// CallID is correlation only. It grants no identity or permission.
type BatchCall struct {
	CallID string `json:"call_id"`
	Call
}

type CallFailure struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type BatchResult struct {
	CallID       string          `json:"call_id"`
	InvocationID string          `json:"invocation_id"`
	Result       json.RawMessage `json:"result,omitempty"`
	Error        *CallFailure    `json:"error,omitempty"`
}

func validateBatch(calls []BatchCall) error {
	if len(calls) == 0 || len(calls) > MaxBatchCalls {
		return fail(codeLimitExceeded, "batch requires between 1 and 16 calls")
	}
	seen, bytes := make(map[string]bool, len(calls)), 0
	for _, call := range calls {
		if !ValidText(call.CallID, MaxIdentifierBytes) || seen[call.CallID] {
			return fail(codeInvalidArguments, "batch call IDs must be unique and bounded")
		}
		seen[call.CallID] = true
		bytes += len(call.Arguments)
	}
	if bytes > MaxBatchArgumentBytes {
		return fail(codeLimitExceeded, "batch argument budget exceeded")
	}
	return nil
}

// ExecuteBatch runs independent calls, not a dependency graph or model loop.
// Each item uses Execute and the same verified subject, admission, and policy.
// Executors must honor context cancellation; process isolation belongs to the
// executor. Results preserve input order. No item is retried automatically.
func (c *Core) ExecuteBatch(ctx context.Context, s Subject, calls []BatchCall) ([]BatchResult, error) {
	if !s.Valid() {
		return nil, fail(codeUnauthorized, "verified execution context required")
	}
	if e := validateBatch(calls); e != nil {
		return nil, e
	}
	workers := min(len(calls), c.options.BatchParallelism)
	waves := (len(calls) + workers - 1) / workers
	deadline := min(c.options.Timeout*time.Duration(waves), MaxTimeoutSeconds*time.Second)
	work, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	results := make([]BatchResult, len(calls))
	jobs := make(chan int, len(calls))
	for i := range calls {
		jobs <- i
	}
	close(jobs)
	var group sync.WaitGroup
	for range workers {
		group.Go(func() {
			for i := range jobs {
				invocation, id := newInvocation(work)
				out, e := c.Execute(invocation, s, calls[i].Call)
				results[i] = BatchResult{CallID: calls[i].CallID, InvocationID: id, Result: out}
				if e != nil {
					results[i].Error = &CallFailure{Code: Code(e), Message: e.Error()}
				}
			}
		})
	}
	group.Wait()
	return results, nil
}
