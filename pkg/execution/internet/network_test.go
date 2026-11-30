package internet

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"testing"
)

func TestPublicNetworkRejectsPrivateReservedAndMetadataDestinations(t *testing.T) {
	for _, raw := range []string{"", "0.0.0.0", "10.0.0.1", "127.0.0.1", "169.254.169.254", "100.100.100.200", "168.63.129.16", "192.0.2.1", "198.18.0.1", "198.51.100.1", "203.0.113.1", "224.0.0.1", "255.255.255.255", "::", "::1", "::ffff:127.0.0.1", "fd00:ec2::254", "fe80::1", "ff02::1", "2001:db8::1", "2001:2::1", "2002:7f00:1::", "3fff::1", "5f00::1", "64:ff9b::a00:1", "100:0:0:1::1", "fec0::1", "4000::1", "2606:4700::1%eth0"} {
		address, _ := netip.ParseAddr(raw)
		if PublicAddress(address) {
			t.Fatal("nonpublic destination accepted", raw)
		}
	}
	for _, raw := range []string{"8.8.8.8", "1.1.1.1", "2606:4700:4700::1111", "2001:4860:4860::8888", "::ffff:8.8.8.8"} {
		if !PublicAddress(netip.MustParseAddr(raw)) {
			t.Fatal("public address rejected", raw)
		}
	}
}

func TestPublicURLRejectsCredentialAndSchemeConfusion(t *testing.T) {
	for _, raw := range []string{"", "http://example.com", "file:///etc/passwd", "gopher://example.com", "https://user:pass@example.com", "https://example.com:8443", "https://127.0.0.1", "https://[::1]", "https://metadata.google.internal", "https://kubernetes.default.svc", "https://localhost", "https://x.local", "https://singlelabel", "https://exämple.com", "https://-bad.example", "https://bad-.example", "https://bad..example", "https://example.com/?token=secret", "https://example.com/?X-Amz-Signature=signed", "https://example.com/?bad=%ZZ", "https://example.com\\@localhost/", "https://example.com/\r\nheader", "https://" + strings.Repeat("a", 64) + ".example.com", "https://example.com/" + strings.Repeat("x", MaxURLBytes)} {
		if _, e := PublicURL(raw); e == nil {
			t.Fatal("unsafe URL accepted", raw)
		}
	}
	url, e := PublicURL("https://Example.COM.:443/path?z=last&a=first#fragment")
	if e != nil || url.String() != "https://example.com/path?a=first&z=last" {
		t.Fatal(url, e)
	}
}

func TestDNSRebindingCannotReplaceValidatedDialAddress(t *testing.T) {
	public := netip.MustParseAddr("8.8.8.8")
	lookups, dialed := 0, ""
	left, right := net.Pipe()
	defer func() { _ = left.Close() }()
	defer func() { _ = right.Close() }()
	network := publicTransport{slots: make(chan struct{}, 32), lookup: func(context.Context, string, string) ([]netip.Addr, error) {
		lookups++
		if lookups > 1 {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		}
		return []netip.Addr{public}, nil
	}, dial: func(_ context.Context, _, address string) (net.Conn, error) { dialed = address; return left, nil }}
	connection, e := network.connect(t.Context(), "tcp", "example.com:443")
	if e != nil || connection.(*boundedConnection).Conn != left || dialed != "8.8.8.8:443" || lookups != 1 {
		t.Fatal("destination was resolved again or not pinned", e, dialed, lookups)
	}
	if _, e = network.connect(t.Context(), "tcp", "example.com:443"); e == nil {
		t.Fatal("rebinding to loopback was accepted")
	}
	_ = connection.Close()
	_ = connection.Close()
	if len(network.slots) != 0 {
		t.Fatal("connection reservation leaked")
	}
}

func TestPublicTransportBoundsDNSAndConnectionFailure(t *testing.T) {
	client, network := newPublicClient()
	defer client.CloseIdleConnections()
	if e := client.CheckRedirect(nil, nil); e != http.ErrUseLastResponse {
		t.Fatal("redirect policy weakened")
	}
	if _, e := network.connect(t.Context(), "unix", "example.com:443"); e == nil {
		t.Fatal("non-TCP transport accepted")
	}
	for _, destination := range []string{"not-a-host", "example.com:80", "localhost:443"} {
		if _, e := network.connect(t.Context(), "tcp", destination); e == nil {
			t.Fatal("invalid destination accepted")
		}
	}
	for _, addresses := range [][]netip.Addr{nil, make([]netip.Addr, MaxDNSAddresses+1), {netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("10.0.0.1")}} {
		network.lookup = func(context.Context, string, string) ([]netip.Addr, error) { return addresses, nil }
		if _, e := network.connect(t.Context(), "tcp", "example.com:443"); e == nil {
			t.Fatal("unsafe DNS answer accepted")
		}
	}
	network.lookup = func(context.Context, string, string) ([]netip.Addr, error) {
		return nil, errors.New("private resolver information")
	}
	if _, e := network.connect(t.Context(), "tcp", "example.com:443"); e == nil || strings.Contains(e.Error(), "private") {
		t.Fatal(e)
	}
	network.lookup = func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("1.1.1.1")}, nil
	}
	for _, failure := range []error{errors.New("connection refused"), context.DeadlineExceeded} {
		network.dial = func(context.Context, string, string) (net.Conn, error) { return nil, failure }
		if _, e := network.connect(t.Context(), "tcp", "example.com:443"); e == nil {
			t.Fatal("connection error ignored")
		}
	}
}

func TestPublicLookupUsesRootedNameWithoutSearchDomains(t *testing.T) {
	queried := ""
	network := publicTransport{slots: make(chan struct{}, 1), lookup: func(_ context.Context, _, host string) ([]netip.Addr, error) {
		queried = host
		return nil, errors.New("stop")
	}}
	if _, e := network.connect(t.Context(), "tcp", "example.com:443"); e == nil || queried != "example.com." {
		t.Fatal("resolver search-domain expansion remains possible", queried, e)
	}
}
