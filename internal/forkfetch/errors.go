package forkfetch

import (
	"errors"
	"fmt"
)

var (
	// ErrNotFound means the upstream answered and the object does not exist.
	ErrNotFound = errors.New("forkfetch: not found")
	// ErrStorageFetchUnavailable means contract storage cannot be read at all.
	ErrStorageFetchUnavailable = errors.New("forkfetch: contract storage unavailable: " +
		"TRON's Wallet API has no GetStorageAt, set --fork-jsonrpc to a java-tron JSON-RPC endpoint")
	// ErrHistoricalStateUnavailable means a past fork height was requested.
	ErrHistoricalStateUnavailable = errors.New("forkfetch: historical state unavailable: " +
		"java-tron serves only latest state")
	// ErrChainMismatch means the two upstreams are on different networks.
	ErrChainMismatch = errors.New("forkfetch: JSON-RPC and /wallet upstreams have different genesis blocks")
)

// UpstreamError is a failed upstream call. It never carries URLs or headers,
// which may hold API keys. It is not cached: the next read retries.
type UpstreamError struct {
	Op      string // endpoint or JSON-RPC method
	Status  int    // HTTP status, 0 if no response
	Code    int    // JSON-RPC error code
	Message string
	Err     error
}

func (e *UpstreamError) Error() string {
	s := "forkfetch: " + e.Op
	if e.Status != 0 {
		s += fmt.Sprintf(": HTTP %d", e.Status)
	}
	if e.Code != 0 {
		s += fmt.Sprintf(": rpc %d", e.Code)
	}
	if e.Message != "" {
		s += ": " + e.Message
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}
	return s
}

func (e *UpstreamError) Unwrap() error { return e.Err }
