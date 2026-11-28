package orchestrator

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

type queuedListener struct{ connections []net.Conn }

func (l *queuedListener) Accept() (net.Conn, error) {
	if len(l.connections) == 0 {
		return nil, net.ErrClosed
	}
	c := l.connections[0]
	l.connections = l.connections[1:]
	return c, nil
}
func (*queuedListener) Close() error   { return nil }
func (*queuedListener) Addr() net.Addr { return nil }

func TestTCPConnectionCeilingAndSlotRelease(t *testing.T) {
	source := &queuedListener{}
	peers := []net.Conn{}
	for i := 0; i < MaxConnections+1; i++ {
		a, b := net.Pipe()
		source.connections = append(source.connections, a)
		peers = append(peers, b)
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	}
	l := BoundListener(source)
	accepted := []net.Conn{}
	for i := 0; i < MaxConnections; i++ {
		c, e := l.Accept()
		if e != nil {
			t.Fatal(e)
		}
		accepted = append(accepted, c)
	}
	if _, e := l.Accept(); !errors.Is(e, net.ErrClosed) {
		t.Fatal(e)
	}
	last := peers[len(peers)-1]
	_ = last.SetReadDeadline(time.Now().Add(time.Second))
	if _, e := last.Read(make([]byte, 1)); !errors.Is(e, io.EOF) {
		t.Fatal("excess connection remained open", e)
	}
	for _, c := range accepted {
		if e := c.Close(); e != nil {
			t.Fatal(e)
		}
		_ = c.Close()
	}
	if len(l.(*connectionListener).slots) != 0 {
		t.Fatal("slots leaked")
	}
	if e := l.Close(); e != nil {
		t.Fatal(e)
	}
	_ = l.Addr()
}
