package egress

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestOptionalProxyRoutesAndCallerDeadlinesRemainEffective(t *testing.T) {
	if _, e := New(Config{Direct: true, ProxyURL: "https://proxy.example"}); e == nil {
		t.Fatal("ambiguous outbound mode")
	}
	directOverride, e := New((Config{Direct: true}).Or(Config{ProxyURL: "https://proxy.example"}))
	if e != nil || directOverride.proxy != nil {
		t.Fatal("direct override lost", e)
	}
	direct, e := New(Config{BypassHosts: []string{".internal"}})
	if e != nil {
		t.Fatal(e)
	}
	transport := &http.Transport{}
	direct.Apply(transport)
	if transport.Proxy != nil {
		t.Fatal("proxy enabled without URL")
	}
	proxy, e := New(Config{ProxyURL: "https://proxy.example"})
	if e != nil {
		t.Fatal(e)
	}
	address := ""
	proxy.dial = func(_ context.Context, _, destination string) (net.Conn, error) {
		address = destination
		return nil, errors.New("offline fixture")
	}
	if _, e = proxy.Tunnel(t.Context(), "tcp", "8.8.8.8:443"); e == nil || address != "proxy.example:443" {
		t.Fatal(address, e)
	}
	proxy, e = New(Config{ProxyURL: "http://proxy.example", AllowPlaintextProxy: true})
	if e != nil {
		t.Fatal(e)
	}
	connection, done := proxyPipe(t, "HTTP/1.1 200 OK\r\n\r\n")
	proxy.dial = func(context.Context, string, string) (net.Conn, error) { return connection, nil }
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	tunnel, e := proxy.Tunnel(ctx, "tcp", "8.8.8.8:443")
	if e != nil {
		t.Fatal(e)
	}
	_ = tunnel.Close()
	<-done
}
