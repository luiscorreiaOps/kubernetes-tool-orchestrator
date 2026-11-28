package adapters

import (
	"context"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"time"
)

var peerServicePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$`)

// ServicePeers confirms replica addresses through a headless Kubernetes Service:
// an address is a peer only when the Service currently resolves to its IP.
type ServicePeers struct {
	Service string
	Port    int
	Lookup  func(ctx context.Context, host string) ([]string, error)
}

func NewServicePeers(service string, port int) (*ServicePeers, error) {
	if len(service) > 253 || !peerServicePattern.MatchString(service) || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid peer service")
	}
	return &ServicePeers{Service: service, Port: port, Lookup: net.DefaultResolver.LookupHost}, nil
}

func (p *ServicePeers) Contains(ctx context.Context, address string) bool {
	host, port, e := net.SplitHostPort(address)
	if e != nil || port != strconv.Itoa(p.Port) || net.ParseIP(host) == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	addresses, e := p.Lookup(ctx, p.Service+".")
	if e != nil || len(addresses) > 256 {
		return false
	}
	for _, candidate := range addresses {
		if ip := net.ParseIP(candidate); ip != nil && ip.Equal(net.ParseIP(host)) {
			return true
		}
	}
	return false
}

// Addresses returns the ip:port of every replica the Service currently
// resolves to, at most 256. Lookup failures return no addresses.
func (p *ServicePeers) Addresses(ctx context.Context) []string {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	addresses, e := p.Lookup(ctx, p.Service+".")
	if e != nil || len(addresses) > 256 {
		return nil
	}
	out := make([]string, 0, len(addresses))
	for _, candidate := range addresses {
		if net.ParseIP(candidate) != nil {
			out = append(out, net.JoinHostPort(candidate, strconv.Itoa(p.Port)))
		}
	}
	return out
}
