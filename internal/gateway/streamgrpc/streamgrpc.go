// Package streamgrpc implements the GoTron native streaming and admin
// gRPC gateway (pb/gotron/v1 StreamService and AdminService) as thin
// adapters over backend.Backend: block / pending-transaction / contract-log
// subscriptions over the eventbus, a bidirectional broadcast stream, and
// the devnet/fork admin controls. All domain semantics live behind
// Backend; this package only translates wire formats and maps backend
// errors via backend.GRPCError.
package streamgrpc

import (
	"context"
	"errors"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	v1 "github.com/kslamph/gotron/pb/gotron/v1"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Register registers both the StreamService and AdminService servers on s.
func Register(s *grpc.Server, b backend.Backend) {
	v1.RegisterStreamServiceServer(s, NewStreamServiceServer(b))
	v1.RegisterAdminServiceServer(s, NewAdminServiceServer(b))
}

// parseStreamAddress parses a stream filter address: a 21-byte TRON
// address (0x41-prefixed) or a 20-byte EVM address converted via
// tron.FromEVM. Anything else is ErrInvalidArgument.
func parseStreamAddress(b []byte) (tron.Address, error) {
	switch len(b) {
	case tron.AddressLen:
		addr, err := tron.AddressFromBytes(b)
		if err != nil {
			return tron.Address{}, backend.Errorf(backend.ErrInvalidArgument, "address: %v", err)
		}
		return addr, nil
	case tron.EVMAddressLen:
		var evm tron.EVMAddress
		copy(evm[:], b)
		return tron.FromEVM(evm), nil
	default:
		return tron.Address{}, backend.Errorf(backend.ErrInvalidArgument, "address must be %d or %d bytes, got %d", tron.AddressLen, tron.EVMAddressLen, len(b))
	}
}

// streamErr maps a streaming error to the gRPC return value: a clean
// client cancellation (context.Canceled / DeadlineExceeded) is a nil
// (clean exit), everything else goes through backend.GRPCError (e.g.
// eventbus.ErrSlowSubscriber -> codes.ResourceExhausted).
func streamErr(err error) error {
	// ErrBusClosed is a clean shutdown (P1-1): the bus was closed during
	// Node teardown, so idle streams end here instead of surfacing
	// Unavailable to clients already going away.
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, eventbus.ErrBusClosed) {
		return nil
	}
	// A Send/Recv failure surfaces as a status error (usually codes.Canceled
	// once the client is gone); a cancelled stream is also a clean exit,
	// not an internal error.
	if st, ok := status.FromError(err); ok && st.Code() == codes.Canceled {
		return nil
	}
	return backend.GRPCError(err)
}
