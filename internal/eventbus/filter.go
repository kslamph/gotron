package eventbus

import (
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// BackpressurePolicy decides what happens when a subscriber's channel
// buffer is full at delivery time. Delivery is always non-blocking for the
// publisher; the policy only chooses the victim.
type BackpressurePolicy int

const (
	// BackpressureDropOldest drops the oldest buffered event for the slow
	// subscriber to make room for the new one. The subscription stays
	// alive. This is the zero-value default.
	BackpressureDropOldest BackpressurePolicy = iota
	// BackpressureDisconnectSlow closes the subscription (its channel is
	// closed and Err() returns ErrSlowSubscriber) instead of buffering
	// without bound. Gateways map this to codes.ResourceExhausted.
	BackpressureDisconnectSlow
)

// bufferSize resolves a filter's requested channel buffer: values <= 0
// select the per-stream default.
func bufferSize(requested, def int) int {
	if requested > 0 {
		return requested
	}
	return def
}

// BlockFilter selects a block subscription.
type BlockFilter struct {
	// StartBlock is the first height to deliver. 0 means live tail only
	// (no replay). >0 replays matching events with Height >= StartBlock
	// from the ring buffer, then transitions seamlessly to live events:
	// no gaps and no duplicates at the replay-to-live boundary. If
	// StartBlock is older than the ring's oldest retained event, replay
	// begins at that oldest retained event.
	StartBlock int64
	// IncludeTransactions controls whether delivered blocks carry their
	// transactions (true) or are header-only copies (false). The shared
	// block held by the bus is never mutated either way.
	IncludeTransactions bool
	// EventTypes restricts delivery to the listed types. Empty = all.
	EventTypes []BlockEventType
	// BufferSize is the subscription channel capacity; <=0 uses the
	// default. Size it at least as large as the expected replay window
	// under BackpressureDisconnectSlow.
	BufferSize int
	// Backpressure is the slow-subscriber policy for this subscription.
	Backpressure BackpressurePolicy
}

// MatchesType reports whether event type t passes the filter's EventTypes.
func (f BlockFilter) MatchesType(t BlockEventType) bool {
	if len(f.EventTypes) == 0 {
		return true
	}
	for _, want := range f.EventTypes {
		if want == t {
			return true
		}
	}
	return false
}

// PendingTxFilter selects a pending-transaction subscription. Both
// constraints must pass (logical AND); each is vacuous when empty.
type PendingTxFilter struct {
	// ContractTypes restricts delivery to transactions containing at
	// least one contract of a listed type. Empty = all.
	ContractTypes []core.Transaction_Contract_ContractType
	// Addresses restricts delivery to transactions touching at least one
	// listed address (any entry of PendingTxEvent.TouchedAddresses).
	// Empty = all.
	Addresses []tron.Address
	// BufferSize is the subscription channel capacity; <=0 uses the
	// default.
	BufferSize int
	// Backpressure is the slow-subscriber policy for this subscription.
	Backpressure BackpressurePolicy
}

// Matches reports whether ev passes the filter. An event with no extracted
// metadata matches only a filter that is empty on the constrained axis.
func (f PendingTxFilter) Matches(ev PendingTxEvent) bool {
	if len(f.ContractTypes) > 0 {
		ok := false
		for _, have := range ev.ContractTypes {
			for _, want := range f.ContractTypes {
				if have == want {
					ok = true
					break
				}
			}
			if ok {
				break
			}
		}
		if !ok {
			return false
		}
	}
	if len(f.Addresses) > 0 {
		ok := false
		for _, have := range ev.TouchedAddresses {
			for _, want := range f.Addresses {
				if have == want {
					ok = true
					break
				}
			}
			if ok {
				break
			}
		}
		if !ok {
			return false
		}
	}
	return true
}

// LogFilter selects a contract-log subscription.
type LogFilter struct {
	// StartBlock is the first height to deliver logs for. 0 means live
	// tail only. >0 replays matching logs with Height >= StartBlock from
	// the recent-log ring buffer, then transitions seamlessly to live
	// logs. If StartBlock is older than the ring's oldest retained log,
	// replay begins at that oldest retained log.
	StartBlock int64
	// ContractAddresses restricts delivery to logs emitted by one of the
	// listed contracts. Empty = wildcard (all contracts).
	ContractAddresses []tron.Address
	// Topics constrains log topics position-wise, mirroring
	// gotron.v1.TopicFilter: Topics[i] holds the acceptable values at
	// position i (logical OR within a position, AND across positions).
	// An empty (or nil) entry is a wildcard at that position. A log with
	// fewer topics than a constrained/filter position never matches. An
	// empty Topics slice disables topic filtering entirely. Positions
	// beyond len(Topics) are unconstrained.
	Topics [][]tron.Hash
	// BufferSize is the subscription channel capacity; <=0 uses the
	// default.
	BufferSize int
	// Backpressure is the slow-subscriber policy for this subscription.
	Backpressure BackpressurePolicy
}

// Matches reports whether ev passes the filter.
func (f LogFilter) Matches(ev ContractLogEvent) bool {
	if len(f.ContractAddresses) > 0 {
		ok := false
		for _, want := range f.ContractAddresses {
			if ev.ContractAddress == want {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	for i, pos := range f.Topics {
		if len(pos) == 0 {
			continue // wildcard at this position
		}
		if i >= len(ev.Topics) {
			return false
		}
		got := tron.Hash(ev.Topics[i])
		ok := false
		for _, want := range pos {
			if got == want {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	return true
}
