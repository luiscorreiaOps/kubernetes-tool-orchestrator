package adapters

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

func TestAllowLargeResultsBoundsAndReadLimit(t *testing.T) {
	x, e := NewProxyExecutor(map[string]Target{"http": {Kind: "http", URL: "http://example.test"}})
	if e != nil {
		t.Fatal(e)
	}
	for _, limit := range []int{orchestrator.MaxResultBytes - 1, orchestrator.MaxLargeResultBytes + 1} {
		if x.AllowLargeResults(limit) == nil {
			t.Fatal("accepted limit outside the envelope", limit)
		}
	}
	size := 256 << 10
	body := strings.Repeat("x", size)
	x.client.Transport = roundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	target := Target{Kind: "http", URL: "http://example.test"}
	if _, _, e = x.do(t.Context(), testSubject, target, "", "", "POST", nil); e == nil {
		t.Fatal("default limit accepted a large response")
	}
	if e = x.AllowLargeResults(size); e != nil {
		t.Fatal(e)
	}
	got, _, e := x.do(t.Context(), testSubject, target, "", "", "POST", nil)
	if e != nil || len(got) != size {
		t.Fatal(len(got), e)
	}
	body += "y"
	if _, _, e = x.do(t.Context(), testSubject, target, "", "", "POST", nil); e == nil {
		t.Fatal("raised limit is not finite")
	}
}

func TestNewServicePeersValidation(t *testing.T) {
	for _, test := range []struct {
		service string
		port    int
	}{{"", 8080}, {"single", 8080}, {"Upper.ns", 8080}, {"svc.ns", 0}, {"svc.ns", 65536}, {strings.Repeat("a", 60) + "." + strings.Repeat("b.", 100) + "cc", 8080}} {
		if _, e := NewServicePeers(test.service, test.port); e == nil {
			t.Fatal("accepted invalid peer service", test)
		}
	}
	peers, e := NewServicePeers("orchestrator-peers.tools.svc.cluster.local", 8080)
	if e != nil || peers.Lookup == nil || peers.Port != 8080 {
		t.Fatal(peers, e)
	}
}

func TestServicePeersContains(t *testing.T) {
	var lookups []string
	answer := []string{"10.0.0.7", "not-an-ip", "10.0.0.8"}
	var failure error
	peers := &ServicePeers{Service: "peers.tools.svc", Port: 8080, Lookup: func(ctx context.Context, host string) ([]string, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("lookup without deadline")
		}
		lookups = append(lookups, host)
		return answer, failure
	}}
	for _, address := range []string{"10.0.0.8", "10.0.0.8:9090", "peer.example:8080", "[::1]:x"} {
		if peers.Contains(t.Context(), address) {
			t.Fatal("accepted", address)
		}
	}
	if len(lookups) != 0 {
		t.Fatal("looked up an invalid address", lookups)
	}
	if !peers.Contains(t.Context(), "10.0.0.8:8080") || lookups[0] != "peers.tools.svc." {
		t.Fatal("confirmed peer rejected", lookups)
	}
	if peers.Contains(t.Context(), "10.0.0.9:8080") {
		t.Fatal("unknown address accepted")
	}
	failure = errors.New("dns")
	if peers.Contains(t.Context(), "10.0.0.8:8080") {
		t.Fatal("lookup error accepted")
	}
	failure, answer = nil, make([]string, 257)
	for i := range answer {
		answer[i] = fmt.Sprintf("10.0.%d.%d", i/250, i%250)
	}
	if peers.Contains(t.Context(), "10.0.0.1:8080") {
		t.Fatal("oversized lookup answer accepted")
	}
}
