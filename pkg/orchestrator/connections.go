package orchestrator

import (
	"net"
	"sync"
)

type connectionListener struct {
	net.Listener
	slots chan struct{}
}

type boundedConnection struct {
	net.Conn
	once    sync.Once
	release func()
}

// BoundListener refuses excess TCP connections before HTTP allocates per-client
// buffers. Socket deadlines and upstream abuse controls remain necessary.
func BoundListener(listener net.Listener) net.Listener {
	return &connectionListener{Listener: listener, slots: make(chan struct{}, MaxConnections)}
}

func (l *connectionListener) Accept() (net.Conn, error) {
	for {
		conn, e := l.Listener.Accept()
		if e != nil {
			return nil, e
		}
		select {
		case l.slots <- struct{}{}:
			return &boundedConnection{Conn: conn, release: func() { <-l.slots }}, nil
		default:
			_ = conn.Close()
		}
	}
}

func (c *boundedConnection) Close() error {
	e := c.Conn.Close()
	c.once.Do(c.release)
	return e
}
