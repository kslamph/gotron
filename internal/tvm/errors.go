package tvm

import (
	"errors"
	"fmt"
)

// Execution failures. Unless noted they consume all of the frame's energy.
var (
	// ErrRevert is the REVERT opcode: unused energy is returned.
	ErrRevert         = errors.New("tvm: execution reverted")
	ErrOutOfEnergy    = errors.New("tvm: out of energy")
	ErrInvalidOpcode  = errors.New("tvm: invalid opcode")
	ErrStackUnderflow = errors.New("tvm: stack underflow")
	ErrStackOverflow  = errors.New("tvm: stack overflow")
	ErrInvalidJump    = errors.New("tvm: invalid jump destination")
	ErrMemoryOverflow = errors.New("tvm: out of memory")
	ErrStaticWrite    = errors.New("tvm: state modification in static call")
	ErrReturnData     = errors.New("tvm: return data out of bounds")
	ErrInvalidCode    = errors.New("tvm: invalid code: must not begin with 0xef")
	ErrAddressTaken   = errors.New("tvm: contract address already exists")
	ErrValueRange     = errors.New("tvm: value out of int64 range")
	ErrTransfer       = errors.New("tvm: internal transfer failed")
	ErrTokenID        = errors.New("tvm: invalid token id")
	ErrVoteArray      = errors.New("tvm: vote array length mismatch")
	ErrPrecompile     = errors.New("tvm: precompile failed")

	// ErrOutOfTime mirrors java's OutOfTimeException quirks. It aborts the
	// whole transaction, not just the frame.
	ErrOutOfTime = errors.New("tvm: cpu timeout")
)

// TransferError is java's TransferException: the frame halts but keeps its
// unused energy. A parent frame still forfeits the energy it forwarded, so
// only the top-level sender benefits.
type TransferError struct{ Err error }

func (e *TransferError) Error() string { return e.Err.Error() }
func (e *TransferError) Unwrap() error { return e.Err }

func transferErr(err error, format string, args ...any) error {
	return &TransferError{fmt.Errorf("%w: "+format, append([]any{err}, args...)...)}
}

// keepsEnergy reports whether a frame ending in err retains unused energy.
func keepsEnergy(err error) bool {
	var t *TransferError
	return err == nil || errors.Is(err, ErrRevert) || errors.As(err, &t)
}
