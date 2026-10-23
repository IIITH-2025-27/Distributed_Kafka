// Package faults provides software fault injection: simulated network
// isolation, RPC delay and RPC loss for brokers, and crash points for
// consumers. Everything is off by default.
package faults

import (
	"context"
	"math"
	"math/rand"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	isolated atomic.Bool
	delayMs  atomic.Int64
	dropBits atomic.Uint64 // float64 bits of the drop rate
)

// adminPrefix is the gRPC method prefix that is never faulted, so a test
// harness can always heal an isolated broker.
const adminPrefix = "/kafka.v1.Admin/"

// Set replaces all network faults at once.
func Set(isolate bool, delay time.Duration, dropRate float64) {
	isolated.Store(isolate)
	delayMs.Store(delay.Milliseconds())
	if dropRate < 0 {
		dropRate = 0
	}
	if dropRate > 1 {
		dropRate = 1
	}
	dropBits.Store(math.Float64bits(dropRate))
}

// Isolated reports whether this process simulates a network partition.
func Isolated() bool { return isolated.Load() }

// Delay is the injected per-RPC latency.
func Delay() time.Duration { return time.Duration(delayMs.Load()) * time.Millisecond }

// DropRate is the fraction of RPCs that fail.
func DropRate() float64 { return math.Float64frombits(dropBits.Load()) }

func shouldDrop() bool {
	r := DropRate()
	return r > 0 && rand.Float64() < r
}

func inject(ctx context.Context, method string) error {
	if strings.HasPrefix(method, adminPrefix) {
		return nil
	}
	if Isolated() {
		return status.Error(codes.Unavailable, "fault: broker isolated")
	}
	if d := Delay(); d > 0 {
		t := time.NewTimer(d)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
	}
	if shouldDrop() {
		return status.Error(codes.Unavailable, "fault: rpc dropped")
	}
	return nil
}

// UnaryServerInterceptor applies faults to incoming RPCs.
func UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if err := inject(ctx, info.FullMethod); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// UnaryClientInterceptor applies faults to outgoing RPCs.
func UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := inject(ctx, method); err != nil {
			return err
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}
