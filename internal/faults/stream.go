package faults

import (
	"errors"
	"net"
	"time"

	"github.com/hashicorp/raft"
)

var errIsolated = errors.New("fault: broker isolated")

// StreamLayer is a TCP raft.StreamLayer that honours simulated isolation, so a
// broker can be cut off from the controller quorum without touching the OS
// network configuration.
type StreamLayer struct {
	ln        net.Listener
	advertise net.Addr
}

// NewStreamLayer listens on bind and advertises advertise (defaults to the
// listener address).
func NewStreamLayer(bind, advertise string) (*StreamLayer, error) {
	ln, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, err
	}
	var adv net.Addr = ln.Addr()
	if advertise != "" {
		a, err := net.ResolveTCPAddr("tcp", advertise)
		if err != nil {
			ln.Close()
			return nil, err
		}
		adv = a
	}
	return &StreamLayer{ln: ln, advertise: adv}, nil
}

// Accept implements net.Listener. Connections that arrive while isolated are
// dropped.
func (s *StreamLayer) Accept() (net.Conn, error) {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return nil, err
		}
		if Isolated() {
			c.Close()
			continue
		}
		return &faultConn{Conn: c}, nil
	}
}

// Close implements net.Listener.
func (s *StreamLayer) Close() error { return s.ln.Close() }

// Addr implements net.Listener and returns the advertised address.
func (s *StreamLayer) Addr() net.Addr { return s.advertise }

// Dial implements raft.StreamLayer.
func (s *StreamLayer) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	if Isolated() {
		return nil, errIsolated
	}
	c, err := net.DialTimeout("tcp", string(addr), timeout)
	if err != nil {
		return nil, err
	}
	return &faultConn{Conn: c}, nil
}

// faultConn fails reads and writes while the process is isolated, which also
// breaks Raft connections that were open before the isolation began.
type faultConn struct{ net.Conn }

func (c *faultConn) Read(b []byte) (int, error) {
	if Isolated() {
		c.Conn.Close()
		return 0, errIsolated
	}
	return c.Conn.Read(b)
}

func (c *faultConn) Write(b []byte) (int, error) {
	if Isolated() {
		c.Conn.Close()
		return 0, errIsolated
	}
	return c.Conn.Write(b)
}
