package orchestrator

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"time"
)

// forwardedReadHeader marks a read already forwarded once; it only prevents a
// second hop and grants nothing.
const forwardedReadHeader = "X-KTO-Forwarded-Read"

// ReadResultTool is the third meta-tool, listed only when large results are on.
func ReadResultTool() Discovered {
	return Discovered{Entry: Entry{Name: ReadResultToolName, Description: "Read more of a large tool result returned with a result_ref: pass next_offset to read the next page, or query to find text in the full result. A page with pending true is a result still arriving: read again from next_offset until a page reports complete."},
		Schema: json.RawMessage(`{"type":"object","properties":{"result_ref":{"type":"string"},"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":32768},"query":{"type":"string","minLength":1,"maxLength":256},"max_matches":{"type":"integer","minimum":1,"maximum":20}},"required":["result_ref"],"additionalProperties":false}`)}
}

// NewPeerClient caps replica connections and refuses redirects.
func NewPeerClient(config *tls.Config) *http.Client {
	transport := &http.Transport{TLSClientConfig: config, DialContext: (&net.Dialer{Timeout: time.Second}).DialContext,
		TLSHandshakeTimeout: time.Second, MaxIdleConns: 16, MaxIdleConnsPerHost: 2, MaxConnsPerHost: 4,
		IdleConnTimeout: 30 * time.Second, ResponseHeaderTimeout: 2 * time.Second, MaxResponseHeaderBytes: MaxHeaderBytes}
	return &http.Client{Timeout: 3 * time.Second, Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// contextHeaders are copied to a peer so it verifies the same execution context.
var contextHeaders = []string{"X-Tenant-ID", "X-Actor-ID", "X-Agent-ID", "X-Session-ID", "X-Product-Agent-ID", "X-Chat-Session-ID"}

func (s *Server) readLargeResult(w http.ResponseWriter, r *http.Request, subject Subject) error {
	var in ResultRead
	if e := decode(w, r, &in); e != nil {
		return e
	}
	page, e := s.resultPage(r, subject, in)
	if e != nil {
		return e
	}
	w.Header().Set("Cache-Control", "no-store")
	send(w, 200, page)
	return nil
}

// resultPage reads locally, or forwards once to the owning replica after
// confirming the owner is a current peer. Unknown owners are never contacted.
func (s *Server) resultPage(r *http.Request, subject Subject, in ResultRead) (ResultPage, error) {
	if e := s.Core.NativeToolAvailable(r.Context(), subject, ReadResultToolName); e != nil {
		return ResultPage{}, e
	}
	owner := LargeResultOwner(in.ResultRef)
	if owner == "" || owner == s.Core.LargeResultSelf() || r.Header.Get(forwardedReadHeader) != "" {
		return s.Core.ReadResultContext(r.Context(), subject, in)
	}
	if !s.Core.LargeResultPeer(r.Context(), owner) {
		return ResultPage{}, largeResultMissing()
	}
	if s.PeerClient == nil {
		return ResultPage{}, ownerUnavailable()
	}
	return forwardResultRead(s.PeerClient, r, owner, in)
}

func forwardResultRead(client *http.Client, r *http.Request, owner string, in ResultRead) (ResultPage, error) {
	body, _ := json.Marshal(in)
	request, e := http.NewRequestWithContext(r.Context(), http.MethodPost, "https://"+owner+"/v1/results/read", bytes.NewReader(body))
	if e != nil {
		return ResultPage{}, ownerUnavailable()
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(authorizationHeader, r.Header.Get(authorizationHeader))
	request.Header.Set(forwardedReadHeader, "1")
	for _, header := range contextHeaders {
		if value := r.Header.Get(header); value != "" {
			request.Header.Set(header, value)
		}
	}
	response, e := client.Do(request)
	if e != nil {
		return ResultPage{}, ownerUnavailable()
	}
	defer func() { _ = response.Body.Close() }()
	return decodePeerPage(response)
}

func decodePeerPage(response *http.Response) (ResultPage, error) {
	raw, e := io.ReadAll(io.LimitReader(response.Body, 4*MaxLargeResultPageBytes+(64<<10)))
	if e != nil {
		return ResultPage{}, ownerUnavailable()
	}
	if response.StatusCode == http.StatusOK {
		var page ResultPage
		if json.Unmarshal(raw, &page) != nil {
			return ResultPage{}, fail(codeUnavailable, "invalid result owner response")
		}
		return page, nil
	}
	var failure struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(raw, &failure)
	switch failure.Code {
	case "not_found", codeUnauthorized, codeInvalidArguments:
		return ResultPage{}, fail(failure.Code, peerFailureMessage(failure.Code))
	}
	return ResultPage{}, ownerUnavailable()
}

func peerFailureMessage(code string) string {
	switch code {
	case "not_found":
		return largeResultNotFound
	case codeUnauthorized:
		return "verified runtime identity required"
	}
	return "invalid result read request"
}

func ownerUnavailable() error { return fail(codeUnavailable, "result owner unavailable") }
