package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type batchTestWriter struct {
	header                             http.Header
	body                               bytes.Buffer
	status                             int
	writes, deadlines, flushes         int
	failDeadlineAt                     int
	writeError, flushError, shortWrite bool
}

func (w *batchTestWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}
func (w *batchTestWriter) WriteHeader(status int) { w.status = status }
func (w *batchTestWriter) Write(data []byte) (int, error) {
	w.writes++
	if w.writeError {
		return 0, errors.New("private writer detail")
	}
	if w.status == 0 {
		w.status = 200
	}
	_, _ = w.body.Write(data)
	if w.shortWrite {
		return len(data) - 1, nil
	}
	return len(data), nil
}
func (w *batchTestWriter) SetWriteDeadline(time.Time) error {
	w.deadlines++
	if w.deadlines == w.failDeadlineAt {
		return errors.New("private deadline detail")
	}
	return nil
}
func (w *batchTestWriter) Flush() { _ = w.FlushError() }
func (w *batchTestWriter) FlushError() error {
	w.flushes++
	if w.flushError {
		return errors.New("private flush detail")
	}
	return nil
}

type batchNoFlusher struct {
	body   bytes.Buffer
	header http.Header
	status int
}

func (w *batchNoFlusher) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}
func (w *batchNoFlusher) WriteHeader(status int)         { w.status = status }
func (w *batchNoFlusher) Write(data []byte) (int, error) { return w.body.Write(data) }

type batchReadError struct{}

func (batchReadError) Read([]byte) (int, error) { return 0, errors.New("private reader detail") }

func batchEventsServer(c *Core) *Server {
	return &Server{Core: c, BatchEventsEnabled: true, Auth: AuthenticatorFunc(func(context.Context, *http.Request) (Subject, error) { return subject, nil })}
}
func batchEventBody(calls []BatchCall) string {
	raw, _ := json.Marshal(map[string]any{"calls": calls})
	return string(raw)
}

func TestBatchEventsHTTPFlushesProtectedFastResultBeforeSlowCompletes(t *testing.T) {
	release := make(chan struct{})
	c := fixture(t, nil, func(o *Options) {
		o.BatchParallelism = 2
		o.PerActorConcurrency = 2
		o.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, args json.RawMessage, _ string) (json.RawMessage, error) {
			if strings.Contains(string(args), `"slow"`) {
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return json.RawMessage(`{"password":"never-forward-this-value"}`), nil
		})
	})
	defer c.Close()
	api := httptest.NewServer(batchEventsServer(c))
	defer api.Close()
	calls := batchCalls(2)
	calls[0].Arguments = json.RawMessage(`{"message":"slow"}`)
	calls[1].Arguments = json.RawMessage(`{"message":"fast"}`)
	request, _ := http.NewRequest("POST", api.URL+"/v1/execute-batch/events", strings.NewReader(batchEventBody(calls)))
	request.Header.Set("X-Tool-Batch-ID", "forged-batch-id")
	client := &http.Client{Timeout: 3 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != 200 || response.Header.Get("Content-Type") != "application/x-ndjson" || response.Header.Get("X-Tool-Batch-ID") == "forged-batch-id" || response.Header.Get("Cache-Control") != "no-store, no-transform" {
		t.Fatal(response.StatusCode, response.Header)
	}
	decoder := json.NewDecoder(response.Body)
	var start, fast, slow, end BatchEvent
	if decoder.Decode(&start) != nil || start.Type != "start" || start.BatchID != response.Header.Get("X-Tool-Batch-ID") {
		t.Fatal(start)
	}
	if decoder.Decode(&fast) != nil || fast.Type != "result" || fast.Item.CallID != calls[1].CallID || strings.Contains(string(fast.Item.Result), "never-forward-this-value") {
		t.Fatal("first result waited for slow or leaked data", fast)
	}
	close(release)
	if decoder.Decode(&slow) != nil || slow.Item.CallID != calls[0].CallID {
		t.Fatal(slow)
	}
	if decoder.Decode(&end) != nil || end.Type != "end" || end.Completed != 2 {
		t.Fatal(end)
	}
	if decoder.Decode(new(any)) != io.EOF {
		t.Fatal("unexpected trailing event")
	}
}

func TestBatchEventsHTTPValidatesWholeBatchBeforeHeadersOrEffects(t *testing.T) {
	var effects atomic.Int32
	c := fixture(t, nil, func(o *Options) {
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			effects.Add(1)
			return json.RawMessage(`{}`), nil
		})
	})
	defer c.Close()
	api := httptest.NewServer(batchEventsServer(c))
	defer api.Close()
	valid := batchEventBody(batchCalls(1))
	invalid := []struct {
		body   string
		status int
	}{
		{`{`, 400}, {`{"calls":[],"calls":[]}`, 400}, {`{"calls":[],"unknown":true}`, 400}, {`{"calls":"wrong-type"}`, 400}, {`{"calls":[]}`, 413},
		{strings.Repeat("x", MaxRequestBodyBytes+1), 413},
		{`{"calls":[{"call_id":"a","tool_id":"id-a","version":"1","arguments":{}}]}`, 400},
		{`{"calls":[{"call_id":"a","tool_id":"id-a","version":"1","arguments":{"message":"a","message":"b"}}]}`, 400},
		{strings.Replace(valid, `"version":"1"`, `"version":"stale"`, 1), 409},
	}
	for _, test := range invalid {
		response, err := api.Client().Post(api.URL+"/v1/execute-batch/events", "application/json", strings.NewReader(test.body))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if response.StatusCode != test.status || response.Header.Get("X-Tool-Batch-ID") != "" || bytes.Contains(body, []byte(`"type":"start"`)) {
			t.Fatal(test.status, response.StatusCode, string(body))
		}
	}
	if effects.Load() != 0 {
		t.Fatal("invalid request dispatched", effects.Load())
	}
}

func TestBatchEventTransportFailureNeverStartsExecution(t *testing.T) {
	c := fixture(t, nil, func(o *Options) {
		o.Executor = executeFunc(func(context.Context, Subject, Definition, json.RawMessage, string) (json.RawMessage, error) {
			t.Fatal("failed start dispatched")
			return nil, nil
		})
	})
	defer c.Close()
	server := batchEventsServer(c)
	for _, writer := range []http.ResponseWriter{&batchNoFlusher{}, httptest.NewRecorder(), &batchTestWriter{failDeadlineAt: 1}, &batchTestWriter{failDeadlineAt: 2}, &batchTestWriter{flushError: true}} {
		req := httptest.NewRequest("POST", "/v1/execute-batch/events", strings.NewReader(batchEventBody(batchCalls(1))))
		server.ServeHTTP(writer, req)
		if fake, ok := writer.(*batchTestWriter); ok && strings.Contains(fake.body.String(), "private") {
			t.Fatal("transport detail leaked")
		}
	}
	server.BatchEventsEnabled = false
	response := httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest("POST", "/v1/execute-batch/events", strings.NewReader(`{}`)))
	if response.Code != 404 {
		t.Fatal("disabled stream available", response.Code)
	}
	req := httptest.NewRequest("POST", "/v1/execute-batch/events", nil)
	req.Body = io.NopCloser(batchReadError{})
	if _, err := decodeBatchEvents(httptest.NewRecorder(), req); Code(err) != codeInvalidArguments || strings.Contains(err.Error(), "private") {
		t.Fatal(err)
	}
}

func TestBatchEventWriterBoundsAndInterruptedDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	start := BatchEvent{Type: "start", BatchID: "batch-id"}
	for _, kind := range []string{"invalid-json", "too-large", "budget", "deadline", "write", "short", "flush", "ok"} {
		fake := &batchTestWriter{}
		event := start
		writer := &batchEventWriter{writer: fake, controller: http.NewResponseController(fake), bytesLeft: MaxBatchEventBytes * (MaxBatchCalls + 2)}
		switch kind {
		case "invalid-json":
			event.Item = &BatchResult{Result: json.RawMessage(`{`)}
		case "too-large":
			event.Item = &BatchResult{Result: json.RawMessage(`"` + strings.Repeat("x", MaxBatchEventBytes) + `"`)}
		case "budget":
			writer.bytesLeft = 0
		case "deadline":
			fake.failDeadlineAt = 1
		case "write":
			fake.writeError = true
		case "short":
			fake.shortWrite = true
		case "flush":
			fake.flushError = true
		}
		err := writer.emit(ctx, event)
		if (err == nil) != (kind == "ok") || err != nil && strings.Contains(err.Error(), "private") {
			t.Fatal(kind, err)
		}
	}
	near := time.Now().Add(time.Millisecond)
	if minWriteDeadline(near) != near {
		t.Fatal("overall deadline extended")
	}
	for _, deadline := range []time.Time{{}, time.Now().Add(time.Hour)} {
		before := time.Now()
		actual := minWriteDeadline(deadline)
		if actual.Before(before) || actual.After(time.Now().Add(batchEventWriteTimeout)) {
			t.Fatal("unbounded write", actual)
		}
	}
}

func TestBatchEventsHTTPDisconnectCancelsRunningExecutor(t *testing.T) {
	started, stopped := make(chan struct{}), make(chan struct{})
	c := fixture(t, nil, func(o *Options) {
		o.Executor = executeFunc(func(ctx context.Context, _ Subject, _ Definition, _ json.RawMessage, _ string) (json.RawMessage, error) {
			close(started)
			<-ctx.Done()
			close(stopped)
			return nil, ctx.Err()
		})
	})
	defer c.Close()
	server := httptest.NewServer(batchEventsServer(c))
	defer server.Close()
	request, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/v1/execute-batch/events", strings.NewReader(batchEventBody([]BatchCall{{CallID: "one", Call: call}})))
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	var event BatchEvent
	if err = json.NewDecoder(response.Body).Decode(&event); err != nil || event.Type != "start" {
		t.Fatal(event, err)
	}
	<-started
	_ = response.Body.Close()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("disconnected client left executor running")
	}
}
