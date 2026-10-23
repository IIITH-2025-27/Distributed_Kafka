// Package rpc holds a gRPC connection pool and error helpers shared by
// brokers and clients.
package rpc

import (
	"fmt"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/faults"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// MaxMessageSize bounds gRPC messages in both directions.
const MaxMessageSize = 32 << 20

// Pool caches one client connection per address.
type Pool struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// NewPool returns an empty pool.
func NewPool() *Pool { return &Pool{conns: map[string]*grpc.ClientConn{}} }

// Conn returns the connection for addr, creating it if needed. Connections
// are lazy, so this does not block on the network.
func (p *Pool) Conn(addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.conns[addr]; ok {
		return c, nil
	}
	c, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(faults.UnaryClientInterceptor()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(MaxMessageSize),
			grpc.MaxCallSendMsgSize(MaxMessageSize),
		),
	)
	if err != nil {
		return nil, err
	}
	p.conns[addr] = c
	return c, nil
}

// Broker returns a Broker client for addr.
func (p *Pool) Broker(addr string) (pb.BrokerClient, error) {
	c, err := p.Conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewBrokerClient(c), nil
}

// Controller returns a Controller client for addr.
func (p *Pool) Controller(addr string) (pb.ControllerClient, error) {
	c, err := p.Conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewControllerClient(c), nil
}

// Coordinator returns a GroupCoordinator client for addr.
func (p *Pool) Coordinator(addr string) (pb.GroupCoordinatorClient, error) {
	c, err := p.Conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewGroupCoordinatorClient(c), nil
}

// Admin returns an Admin client for addr.
func (p *Pool) Admin(addr string) (pb.AdminClient, error) {
	c, err := p.Conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewAdminClient(c), nil
}

// Close closes every connection.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for k, c := range p.conns {
		c.Close()
		delete(p.conns, k)
	}
}

// CodeError wraps a non-OK protocol error code.
type CodeError struct {
	Code pb.ErrorCode
	Msg  string
}

func (e *CodeError) Error() string {
	if e.Msg != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Msg)
	}
	return e.Code.String()
}

// Errorf builds a CodeError.
func Errorf(code pb.ErrorCode, format string, args ...interface{}) error {
	return &CodeError{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// CodeOf extracts the protocol code from err (INTERNAL_ERROR for other errors).
func CodeOf(err error) pb.ErrorCode {
	if err == nil {
		return pb.ErrorCode_OK
	}
	if ce, ok := err.(*CodeError); ok {
		return ce.Code
	}
	return pb.ErrorCode_INTERNAL_ERROR
}
