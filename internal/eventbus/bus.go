package eventbus

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"time"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// Errors returned by subscriptions via Subscription.Err.
var (
	// ErrSlowSubscriber reports that a subscription was disconnected
	// because its buffer was full under BackpressureDisconnectSlow.
	// Gateways should map it to codes.ResourceExhausted.
	ErrSlowSubscriber = errors.New("eventbus: slow subscriber disconnected")
	// ErrBusClosed reports that a subscription (or a subscribe attempt)
	// was terminated because the Bus was closed.
	ErrBusClosed = errors.New("eventbus: bus closed")
	// ErrLogsInterrupted reports that a log subscription was terminated
	// because its source could not deliver some block's logs. The consumer
	// should backfill with GetLogs and subscribe again.
	ErrLogsInterrupted = errors.New("eventbus: log stream interrupted, backfill with GetLogs")
)

// Default configuration values.
const (
	DefaultRecentBlocksCap = 256
	DefaultRecentLogsCap   = 4096
	defaultPendingTxBuffer = 1024
)

// defaultBufferFor derives a stream's default subscription buffer from
// its ring capacity: large enough to hold a full replay in one go, plus
// headroom so live events arriving while the consumer starts reading do
// not immediately trigger the backpressure policy against replayed
// events. Explicit BufferSize values in filters always win.
func defaultBufferFor(ringCap int) int {
	headroom := ringCap / 4
	if headroom < 64 {
		headroom = 64
	}
	return ringCap + headroom
}

// Config configures a Bus. Zero fields select the defaults above.
type Config struct {
	// RecentBlocksCap bounds the block replay ring buffer.
	RecentBlocksCap int
	// RecentLogsCap bounds the log replay ring buffer. There is no
	// pending-tx ring: pending subscriptions are live-only.
	RecentLogsCap int
}

// Bus is a thread-safe, non-blocking multi-subscriber event bus.
//
// Synchronization invariant (the replay-to-live guarantee): every send on
// a subscriber channel and every close of one happens while holding
// Bus.mu, and Subscribe* registers the subscriber, snapshots the ring and
// enqueues the replay under that same lock. A publish therefore either
// lands in the ring before a subscription's snapshot (and is replayed) or
// is delivered live after registration (and cannot be in the snapshot) —
// never both, never neither, and always in publish order. Publishers only
// ever perform non-blocking sends, so a slow subscriber can never stall
// the P2P receive loop or block production; the per-subscription
// backpressure policy decides between dropping the oldest buffered event
// and disconnecting the slow subscriber.
type Bus struct {
	mu          sync.Mutex
	closed      bool
	blocks      *ring[BlockEvent]
	logs        *ring[ContractLogEvent]
	blockBuffer int // derived from the block ring capacity (see New)
	logBuffer   int // derived from the log ring capacity (see New)
	blockSubs   map[*Subscription[BlockEvent]]*blockSub
	txSubs      map[*Subscription[PendingTxEvent]]*pendingTxSub
	logSubs     map[*Subscription[ContractLogEvent]]*logSub
	logHook     func(startBlock int64) // see SetLogSubscribeHook
}

// blockSub carries a block subscription's filter state.
type blockSub struct {
	filter BlockFilter
}

// pendingTxSub carries a pending-tx subscription's filter state.
type pendingTxSub struct {
	filter PendingTxFilter
}

// logSub carries a log subscription's filter state.
type logSub struct {
	filter LogFilter
}

// New creates a Bus with the given configuration (zero values = defaults).
func New(cfg Config) *Bus {
	blocksCap := cfg.RecentBlocksCap
	if blocksCap <= 0 {
		blocksCap = DefaultRecentBlocksCap
	}
	logsCap := cfg.RecentLogsCap
	if logsCap <= 0 {
		logsCap = DefaultRecentLogsCap
	}
	return &Bus{
		blocks:      newRing[BlockEvent](blocksCap),
		logs:        newRing[ContractLogEvent](logsCap),
		blockBuffer: defaultBufferFor(blocksCap),
		logBuffer:   defaultBufferFor(logsCap),
		blockSubs:   make(map[*Subscription[BlockEvent]]*blockSub),
		txSubs:      make(map[*Subscription[PendingTxEvent]]*pendingTxSub),
		logSubs:     make(map[*Subscription[ContractLogEvent]]*logSub),
	}
}

// RecentBlocksCap is the capacity of the block replay ring.
func (b *Bus) RecentBlocksCap() int { return len(b.blocks.buf) }

// ---------------------------------------------------------------------------
// Subscription
// ---------------------------------------------------------------------------

// Subscription is one subscriber's handle. Events arrive on C(); the
// channel is closed when the subscription ends (voluntary Close, context
// cancellation, slow-subscriber disconnect, or Bus.Close). Buffered events
// remain readable after the channel is closed. Err reports why the
// subscription ended, if the bus ended it.
type Subscription[T any] struct {
	ch     chan T
	done   chan struct{}
	policy BackpressurePolicy

	bus        *Bus
	unregister func(*Bus)

	// closed is guarded by bus.mu; it makes channel close exactly-once
	// because every close happens under that lock.
	closed bool

	errMu sync.RWMutex
	err   error
}

// Type aliases for the three concrete subscription kinds.
type (
	BlockSubscription     = Subscription[BlockEvent]
	PendingTxSubscription = Subscription[PendingTxEvent]
	LogSubscription       = Subscription[ContractLogEvent]
)

// C returns the event channel.
func (s *Subscription[T]) C() <-chan T { return s.ch }

// Done is closed when the subscription ends.
func (s *Subscription[T]) Done() <-chan struct{} { return s.done }

// Err returns why the subscription ended: ErrSlowSubscriber if it was
// disconnected for slowness, ErrBusClosed if the bus was closed, or the
// subscription context's error if that context was cancelled. It is nil
// while the subscription is active and after a voluntary Close.
func (s *Subscription[T]) Err() error {
	s.errMu.RLock()
	defer s.errMu.RUnlock()
	return s.err
}

// Close unsubscribes. It is idempotent and safe to call concurrently with
// publishing and with Bus.Close.
func (s *Subscription[T]) Close() { s.closeWith(nil) }

// closeWith ends the subscription with cause err (nil = voluntary). The
// error is recorded before the channels are closed so a receiver that
// observes the closure can immediately read Err.
func (s *Subscription[T]) closeWith(err error) {
	s.bus.mu.Lock()
	s.closeLocked(err)
	s.bus.mu.Unlock()
}

// closeLocked ends the subscription; bus.mu must be held.
func (s *Subscription[T]) closeLocked(err error) {
	if s.closed {
		return
	}
	s.closed = true
	if err != nil {
		s.errMu.Lock()
		s.err = err
		s.errMu.Unlock()
	}
	s.unregister(s.bus)
	close(s.ch)
	close(s.done)
}

// deliverLocked performs a non-blocking send of ev to this subscription;
// bus.mu must be held (which serializes all sends and closes on s.ch, so a
// send can never race a close). It reports whether the subscription is
// still alive afterwards.
func (s *Subscription[T]) deliverLocked(ev T) bool {
	if s.closed {
		return false
	}
	select {
	case s.ch <- ev:
		return true
	default:
	}
	if s.policy == BackpressureDisconnectSlow {
		s.closeLocked(ErrSlowSubscriber)
		return false
	}
	// DropOldest: discard the oldest buffered event (racing external
	// receivers is fine — either we or they take it; one slot frees)
	// and retry the send. All sends are serialized under bus.mu, so the
	// send after freeing a slot succeeds; if it somehow still cannot
	// proceed, drop the incoming event rather than block the publisher.
	select {
	case <-s.ch:
	default:
	}
	select {
	case s.ch <- ev:
	default:
	}
	return true
}

// watchContext closes the subscription when ctx is done. The goroutine
// exits when the subscription ends by any other means (<-done), so it
// cannot leak past the subscription's lifetime.
func (s *Subscription[T]) watchContext(ctx context.Context) {
	if ctx == nil || ctx.Done() == nil {
		return
	}
	go func() {
		select {
		case <-ctx.Done():
			s.closeWith(ctx.Err())
		case <-s.done:
		}
	}()
}

// newSubscription builds a subscription; caller registers it in the bus map.
func newSubscription[T any](bus *Bus, buffer int, policy BackpressurePolicy, unregister func(*Bus)) *Subscription[T] {
	return &Subscription[T]{
		ch:         make(chan T, buffer),
		done:       make(chan struct{}),
		policy:     policy,
		bus:        bus,
		unregister: unregister,
	}
}

// ---------------------------------------------------------------------------
// Subscribe
// ---------------------------------------------------------------------------

// SubscribeBlocks registers a block subscription. With filter.StartBlock
// > 0, retained ring events at or after that height are replayed first,
// then live events follow with no gap or duplicate at the boundary (see
// Bus docs). Delivery is header-only unless filter.IncludeTransactions.
func (b *Bus) SubscribeBlocks(ctx context.Context, filter BlockFilter) (*Subscription[BlockEvent], error) {
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrBusClosed
	}
	var sub *Subscription[BlockEvent]
	sub = newSubscription[BlockEvent](b, bufferSize(filter.BufferSize, b.blockBuffer), filter.Backpressure,
		func(bus *Bus) { delete(bus.blockSubs, sub) })
	b.blockSubs[sub] = &blockSub{filter: filter}

	if filter.StartBlock > 0 {
		for _, ev := range b.blocks.snapshot() {
			if ev.Height < filter.StartBlock || !filter.MatchesType(ev.Type) {
				continue
			}
			if !sub.deliverLocked(ev.Project(filter.IncludeTransactions)) {
				// Replay alone overflowed the buffer under
				// BackpressureDisconnectSlow; the subscription has
				// already been closed and unregistered.
				return nil, ErrSlowSubscriber
			}
		}
	}
	sub.watchContext(ctx)
	return sub, nil
}

// SubscribePendingTxs registers a live-only pending-transaction
// subscription filtered by filter. Metadata (contract types, touched
// addresses, tx ID) is extracted at publish time when the publisher did
// not supply it.
func (b *Bus) SubscribePendingTxs(ctx context.Context, filter PendingTxFilter) (*Subscription[PendingTxEvent], error) {
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrBusClosed
	}
	var sub *Subscription[PendingTxEvent]
	sub = newSubscription[PendingTxEvent](b, bufferSize(filter.BufferSize, defaultPendingTxBuffer), filter.Backpressure,
		func(bus *Bus) { delete(bus.txSubs, sub) })
	b.txSubs[sub] = &pendingTxSub{filter: filter}
	sub.watchContext(ctx)
	return sub, nil
}

// SubscribeLogs registers a contract-log subscription. With
// filter.StartBlock > 0, retained ring logs at or after that height are
// replayed first, then live logs follow seamlessly. Logs since reported
// Removed are not replayed, nor are the Removed events themselves.
func (b *Bus) SubscribeLogs(ctx context.Context, filter LogFilter) (*Subscription[ContractLogEvent], error) {
	sub, hook, err := b.subscribeLogs(ctx, filter)
	if err == nil && hook != nil {
		hook(filter.StartBlock)
	}
	return sub, err
}

// SetLogSubscribeHook makes hook run after every successful SubscribeLogs,
// with that filter's StartBlock, so that a log source can start on demand.
// SubscribeLogs does not return before hook does. If log subscriptions are
// already active, hook also runs now, with their lowest positive StartBlock
// (0 if none). The bus holds no lock while calling hook; nil removes it.
func (b *Bus) SetLogSubscribeHook(hook func(startBlock int64)) {
	b.mu.Lock()
	b.logHook = hook
	active := len(b.logSubs) > 0
	var start int64
	for _, st := range b.logSubs {
		if s := st.filter.StartBlock; s > 0 && (start == 0 || s < start) {
			start = s
		}
	}
	b.mu.Unlock()
	if active && hook != nil {
		hook(start)
	}
}

// FailLogs atomically ends every log subscription with err and empties the
// log replay ring, so that no later replay spans a gap.
func (b *Bus) FailLogs(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for sub := range b.logSubs {
		sub.closeLocked(err)
	}
	b.logs = newRing[ContractLogEvent](len(b.logs.buf))
}

func (b *Bus) subscribeLogs(ctx context.Context, filter LogFilter) (*Subscription[ContractLogEvent], func(int64), error) {
	if err := ctxErr(ctx); err != nil {
		return nil, nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, nil, ErrBusClosed
	}
	var sub *Subscription[ContractLogEvent]
	sub = newSubscription[ContractLogEvent](b, bufferSize(filter.BufferSize, b.logBuffer), filter.Backpressure,
		func(bus *Bus) { delete(bus.logSubs, sub) })
	b.logSubs[sub] = &logSub{filter: filter}

	if filter.StartBlock > 0 {
		for _, ev := range b.logs.snapshot() {
			if ev.Height < filter.StartBlock || !filter.Matches(ev) {
				continue
			}
			if !sub.deliverLocked(ev) {
				return nil, nil, ErrSlowSubscriber
			}
		}
	}
	sub.watchContext(ctx)
	return sub, b.logHook, nil
}

func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

// ---------------------------------------------------------------------------
// Publish (never blocks)
// ---------------------------------------------------------------------------

// PublishBlock records ev in the replay ring and delivers it to matching
// block subscribers. It never blocks on a slow subscriber, and is a no-op
// after Close. Missing Height/BlockID/TimestampMs are derived from the
// block header when possible.
func (b *Bus) PublishBlock(ev BlockEvent) {
	ev = normalizeBlockEvent(ev)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.blocks.push(ev)
	for sub, st := range b.blockSubs {
		if st.filter.StartBlock > 0 && ev.Height < st.filter.StartBlock {
			continue
		}
		if !st.filter.MatchesType(ev.Type) {
			continue
		}
		sub.deliverLocked(ev.Project(st.filter.IncludeTransactions))
	}
}

// PublishPendingTx delivers ev to matching pending-tx subscribers. Tx
// metadata (contract types, touched addresses) and the TxID are extracted
// from ev.Tx when the publisher left them unset. It never blocks, and is
// a no-op after Close.
func (b *Bus) PublishPendingTx(ev PendingTxEvent) {
	if ev.Tx != nil {
		if len(ev.ContractTypes) == 0 || len(ev.TouchedAddresses) == 0 {
			md := ExtractTxMetadata(ev.Tx)
			if len(ev.ContractTypes) == 0 {
				ev.ContractTypes = md.ContractTypes
			}
			if len(ev.TouchedAddresses) == 0 {
				ev.TouchedAddresses = md.TouchedAddresses
			}
		}
		if ev.TxID.IsZero() {
			ev.TxID = TxIDFor(ev.Tx)
		}
	}
	if ev.ReceivedAtMs == 0 {
		ev.ReceivedAtMs = time.Now().UnixMilli()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	for sub, st := range b.txSubs {
		if st.filter.Matches(ev) {
			sub.deliverLocked(ev)
		}
	}
}

// PublishLogs records each log in the replay ring and delivers it to
// matching log subscribers. A Removed log is delivered but not recorded: it
// deletes the log it revokes (same BlockID, TxID and LogIndex) from the ring,
// so a replay yields only canonical logs. It never blocks, and is a no-op
// after Close.
func (b *Bus) PublishLogs(logs ...ContractLogEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	var revoked map[logKey]bool
	for i := range logs {
		ev := normalizeLogEvent(logs[i])
		if ev.Removed {
			if revoked == nil {
				revoked = make(map[logKey]bool)
			}
			revoked[keyOf(ev)] = true
		} else {
			b.revokeLocked(revoked)
			revoked = nil
			b.logs.push(ev)
		}
		for sub, st := range b.logSubs {
			if st.filter.StartBlock > 0 && ev.Height < st.filter.StartBlock {
				continue
			}
			if st.filter.Matches(ev) {
				sub.deliverLocked(ev)
			}
		}
	}
	b.revokeLocked(revoked)
}

// logKey identifies one log of one block.
type logKey struct {
	block tron.BlockID
	tx    tron.TxID
	index int64
}

func keyOf(ev ContractLogEvent) logKey { return logKey{ev.BlockID, ev.TxID, ev.LogIndex} }

// revokeLocked drops the keyed logs from the replay ring; b.mu must be held.
func (b *Bus) revokeLocked(keys map[logKey]bool) {
	if len(keys) == 0 {
		return
	}
	kept := newRing[ContractLogEvent](len(b.logs.buf))
	for _, ev := range b.logs.snapshot() {
		if !keys[keyOf(ev)] {
			kept.push(ev)
		}
	}
	b.logs = kept
}

// PublishLog is PublishLogs for a single log.
func (b *Bus) PublishLog(ev ContractLogEvent) { b.PublishLogs(ev) }

// Close ends every active subscription (Err() = ErrBusClosed) and makes
// all Publish* calls no-ops and all Subscribe* calls fail with
// ErrBusClosed. It is idempotent. Once Close returns, no bus goroutine
// outlives its subscription: context watchers exit via the subscriptions'
// done channels.
func (b *Bus) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	for sub := range b.blockSubs {
		sub.closeLocked(ErrBusClosed)
	}
	for sub := range b.txSubs {
		sub.closeLocked(ErrBusClosed)
	}
	for sub := range b.logSubs {
		sub.closeLocked(ErrBusClosed)
	}
}

// normalizeBlockEvent fills Height, BlockID and TimestampMs from the block
// header when the publisher left them zero.
func normalizeBlockEvent(ev BlockEvent) BlockEvent {
	var raw *core.BlockHeaderRaw
	if ev.Block != nil && ev.Block.BlockHeader != nil {
		raw = ev.Block.BlockHeader.RawData
	}
	if raw != nil {
		if ev.Height == 0 {
			ev.Height = raw.Number
		}
		if ev.TimestampMs == 0 {
			ev.TimestampMs = raw.Timestamp
		}
	}
	if ev.BlockID.IsZero() && raw != nil && ev.Height != 0 {
		if bts, err := proto.Marshal(raw); err == nil {
			ev.BlockID = tron.NewBlockID(uint64(ev.Height), sha256.Sum256(bts))
		}
	}
	if ev.TimestampMs == 0 {
		ev.TimestampMs = time.Now().UnixMilli()
	}
	return ev
}

// normalizeLogEvent fills missing address/topics/data from RawLog.
func normalizeLogEvent(ev ContractLogEvent) ContractLogEvent {
	raw := ev.RawLog
	if raw == nil {
		return ev
	}
	if ev.ContractAddress.IsZero() {
		if a, err := tron.AddressFromBytes(raw.Address); err == nil {
			ev.ContractAddress = a
		}
	}
	if len(ev.Topics) == 0 && len(raw.Topics) > 0 {
		ev.Topics = make([][32]byte, len(raw.Topics))
		for i, t := range raw.Topics {
			copy(ev.Topics[i][:], t)
		}
	}
	if len(ev.Data) == 0 && len(raw.Data) > 0 {
		ev.Data = append(ev.Data, raw.Data...)
	}
	return ev
}

// ---------------------------------------------------------------------------
// Ring buffer
// ---------------------------------------------------------------------------

// ring is a fixed-capacity overwrite-oldest buffer. It is not safe for
// concurrent use on its own; Bus guards it with Bus.mu.
type ring[T any] struct {
	buf   []T
	start int // index of the oldest element
	count int
}

func newRing[T any](capacity int) *ring[T] {
	if capacity < 0 {
		capacity = 0
	}
	return &ring[T]{buf: make([]T, capacity)}
}

func (r *ring[T]) push(v T) {
	if len(r.buf) == 0 {
		return
	}
	if r.count < len(r.buf) {
		r.buf[(r.start+r.count)%len(r.buf)] = v
		r.count++
		return
	}
	r.buf[r.start] = v
	r.start = (r.start + 1) % len(r.buf)
}

// snapshot returns the retained elements oldest-first.
func (r *ring[T]) snapshot() []T {
	if r.count == 0 {
		return nil
	}
	out := make([]T, r.count)
	for i := 0; i < r.count; i++ {
		out[i] = r.buf[(r.start+i)%len(r.buf)]
	}
	return out
}
