package adapters

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
)

const scheduleTestBearer = "Bearer user-token-0123456789abcdef"

func scheduleToken(t *testing.T) string {
	path := filepath.Join(t.TempDir(), "token")
	if e := os.WriteFile(path, []byte(strings.Repeat("s", 40)), 0o600); e != nil {
		t.Fatal(e)
	}
	return path
}

func verifiedContext(t *testing.T) context.Context {
	ctx, e := orchestrator.WithVerifiedRuntimeAuthorization(t.Context(), scheduleTestBearer)
	if e != nil {
		t.Fatal(e)
	}
	return ctx
}

func TestScheduleRemoteForwardsIdentityAndToken(t *testing.T) {
	var seen *http.Request
	var body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		seen, body = r.Clone(context.Background()), string(raw)
		_, _ = io.WriteString(w, `{"ok":true,"schedules":[],"limit":20}`)
	}))
	defer server.Close()
	remote, e := NewScheduleRemote(server.URL+"/", scheduleToken(t), "hml", egress.Config{})
	if e != nil {
		t.Fatal(e)
	}
	out, e := remote.Schedule(verifiedContext(t), testSubject, orchestrator.ScheduleRequest{Action: "list"})
	if e != nil || !out.OK || out.Schedules == nil || out.Limit != 20 {
		t.Fatal(out, e)
	}
	if seen.URL.Path != "/v1/get-schedule" || seen.Header.Get("Authorization") != scheduleTestBearer || seen.Header.Get(orchestrator.ScheduleTokenHeader) != strings.Repeat("s", 40) || seen.Header.Get("X-Product-Agent-ID") != testSubject.AgentID || seen.Header.Get("X-Chat-Session-ID") != testSubject.SessionID || seen.Header.Get("X-KTO-Environment") != "hml" || body != `{"action":"list"}` {
		t.Fatal(seen.Header, body)
	}
}

func TestScheduleRemoteFailures(t *testing.T) {
	status, answer := 200, `{"ok":true}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status == 302 {
			w.Header().Set("Location", "/elsewhere")
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	defer server.Close()
	token := scheduleToken(t)
	remote, _ := NewScheduleRemote(server.URL, token, "", egress.Config{})
	ctx := verifiedContext(t)
	if _, e := remote.Schedule(t.Context(), testSubject, orchestrator.ScheduleRequest{Action: "list"}); orchestrator.Code(e) != "unauthorized" {
		t.Fatal("a call without the verified bearer must be refused", e)
	}
	for _, c := range []struct {
		status int
		answer string
		code   string
	}{
		{401, "", "unauthorized"},
		{403, "", "unauthorized"},
		{429, "", "overloaded"},
		{503, "", "unavailable"},
		{302, "", "unavailable"},
		{200, `{"ok":false}`, "unavailable"},
		{200, `{`, "unavailable"},
		{200, strings.Repeat(" ", maxScheduleResponseBytes+1), "unavailable"},
	} {
		status, answer = c.status, c.answer
		if _, e := remote.Schedule(ctx, testSubject, orchestrator.ScheduleRequest{Action: "list"}); orchestrator.Code(e) != c.code {
			t.Fatal(c.status, c.answer[:min(len(c.answer), 20)], e)
		}
	}
	// A newer coordinator may add fields; an older replica ignores them.
	status, answer = 200, `{"ok":true,"added_later":1}`
	if out, e := remote.Schedule(ctx, testSubject, orchestrator.ScheduleRequest{Action: "list"}); e != nil || !out.OK {
		t.Fatal(out, e)
	}
	status, answer = 200, `{"ok":false,"error":"not_found","message":"no such schedule"}`
	if out, e := remote.Schedule(ctx, testSubject, orchestrator.ScheduleRequest{Action: "explain", ScheduleID: "x"}); e != nil || out.Error != "not_found" {
		t.Fatal(out, e)
	}
	missing, _ := NewScheduleRemote(server.URL, filepath.Join(t.TempDir(), "none"), "", egress.Config{})
	if _, e := missing.Schedule(ctx, testSubject, orchestrator.ScheduleRequest{Action: "list"}); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	down, _ := NewScheduleRemote("http://127.0.0.1:1", token, "", egress.Config{})
	if _, e := down.Schedule(ctx, testSubject, orchestrator.ScheduleRequest{Action: "list"}); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, e := remote.Schedule(canceled, testSubject, orchestrator.ScheduleRequest{Action: "list"}); e != context.Canceled {
		t.Fatal(e)
	}
	invalid, _ := NewScheduleRemote("http://bad host", token, "", egress.Config{})
	if _, e := invalid.Schedule(ctx, testSubject, orchestrator.ScheduleRequest{Action: "list"}); orchestrator.Code(e) != "unavailable" {
		t.Fatal(e)
	}
	if _, e := NewScheduleRemote(server.URL, token, "", egress.Config{CAFile: "/nonexistent"}); e == nil {
		t.Fatal("invalid outbound accepted")
	}
	if _, e := NewScheduleRemote(server.URL, token, "", egress.Config{Direct: true}); e != nil {
		t.Fatal(e)
	}
	_ = time.Second
}
