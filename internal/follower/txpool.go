package follower

import (
	"container/list"
	"crypto/sha256"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
	gcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

type txState uint8

const (
	txSeen txState = iota // queued or verified; never re-emit
	txMined
)

// TxPoolStats is a point-in-time copy of pool counters.
type TxPoolStats struct {
	Verified     int64
	Invalid      int64
	Duplicates   int64
	MinedDropped int64
	QueueDropped int64
	Seen         int
	QueueLength  int
}

// lruEntry is one deduplication record.
type lruEntry struct {
	id    tron.TxID
	state txState
}

// TxPool verifies pending transactions on a worker pool and publishes
// verified ones to an EventBus. Submit never blocks: a full queue drops
// the transaction (counted). Deduplication is a bounded LRU keyed by
// TxID, so gossip repeats — including repeats of invalid transactions
// and of transactions already mined in a block — are dropped without
// re-verification.
type TxPool struct {
	cfg Config
	bus *eventbus.Bus
	// onVerified, when set, replaces bus publication (test/manual sink).
	onVerified func(eventbus.PendingTxEvent)

	queue chan *core.Transaction

	submitMu sync.RWMutex // guards closed vs. sends on queue
	closed   bool
	started  atomic.Bool
	stopOnce sync.Once
	wg       sync.WaitGroup

	mu    sync.Mutex
	lru   *list.List // front = oldest, values are *lruEntry
	index map[tron.TxID]*list.Element

	verifiedCounter  atomic.Int64
	invalidCounter   atomic.Int64
	duplicateCounter atomic.Int64
	minedDropCounter atomic.Int64
	queueDropCounter atomic.Int64
}

// NewTxPool creates a pool publishing to bus (nil bus is allowed; the
// verified counter still advances). Workers start on Start.
func NewTxPool(cfg Config, bus *eventbus.Bus) *TxPool {
	return newTxPool(cfg, bus, nil)
}

func newTxPool(cfg Config, bus *eventbus.Bus, onVerified func(eventbus.PendingTxEvent)) *TxPool {
	cfg = normalizeConfig(cfg)
	return &TxPool{
		cfg:        cfg,
		bus:        bus,
		onVerified: onVerified,
		queue:      make(chan *core.Transaction, cfg.TxQueueCapacity),
		lru:        list.New(),
		index:      make(map[tron.TxID]*list.Element),
	}
}

// Start launches the verification workers. Idempotent.
func (p *TxPool) Start() {
	if !p.started.CompareAndSwap(false, true) {
		return
	}
	for i := 0; i < p.cfg.Workers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
}

func (p *TxPool) worker() {
	defer p.wg.Done()
	for tx := range p.queue {
		p.verifyAndPublish(tx)
	}
}

// Stop closes the queue and waits for workers to drain queued work.
// Idempotent. Submissions after Stop are dropped.
func (p *TxPool) Stop() {
	p.stopOnce.Do(func() {
		p.submitMu.Lock()
		p.closed = true
		close(p.queue)
		p.submitMu.Unlock()
	})
	p.wg.Wait()
}

// Submit checks tx cheaply (shape, signature lengths, TxID dedup) and
// queues it for cryptographic verification. It returns the TxID and
// whether the transaction was queued. Malformed transactions count as
// invalid synchronously; duplicates and mined transactions are counted
// and dropped. It never blocks.
func (p *TxPool) Submit(tx *core.Transaction) (tron.TxID, bool) {
	id, err := validateTxShape(tx)
	if err != nil {
		p.invalidCounter.Add(1)
		return tron.TxID{}, false
	}
	p.mu.Lock()
	if el, ok := p.index[id]; ok {
		entry := el.Value.(*lruEntry)
		p.lru.MoveToBack(el)
		state := entry.state
		p.mu.Unlock()
		if state == txMined {
			p.minedDropCounter.Add(1)
		} else {
			p.duplicateCounter.Add(1)
		}
		return id, false
	}
	p.insertLocked(id, txSeen)
	p.mu.Unlock()

	p.submitMu.RLock()
	defer p.submitMu.RUnlock()
	if p.closed {
		p.queueDropCounter.Add(1)
		p.forget(id)
		return id, false
	}
	select {
	case p.queue <- tx:
		return id, true
	default:
		// Queue full: forget the dedup entry so later gossip can
		// retry instead of being dropped as a duplicate forever.
		p.queueDropCounter.Add(1)
		p.forget(id)
		return id, false
	}
}

// SubmitTransaction is an alias for Submit.
func (p *TxPool) SubmitTransaction(tx *core.Transaction) (tron.TxID, bool) {
	return p.Submit(tx)
}

// MarkSeen records id in the dedup set without queueing (used for
// locally broadcast transactions already published synchronously).
func (p *TxPool) MarkSeen(id tron.TxID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if el, ok := p.index[id]; ok {
		p.lru.MoveToBack(el)
		return
	}
	p.insertLocked(id, txSeen)
}

// MarkMined records id as mined (inserting a tombstone when absent), so
// later gossip of the same transaction is dropped as mined.
func (p *TxPool) MarkMined(id tron.TxID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if el, ok := p.index[id]; ok {
		el.Value.(*lruEntry).state = txMined
		p.lru.MoveToBack(el)
		return
	}
	p.insertLocked(id, txMined)
}

// MarkUnmined forgets a mined tombstone (reorg: the transaction is
// pending again), so the next gossip of it is verified and emitted
// afresh instead of being dropped as a duplicate. Unknown ids are a
// no-op.
func (p *TxPool) MarkUnmined(id tron.TxID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if el, ok := p.index[id]; ok {
		delete(p.index, id)
		p.lru.Remove(el)
	}
}

// forget removes id from the dedup set (queue-drop retry path).
func (p *TxPool) forget(id tron.TxID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if el, ok := p.index[id]; ok {
		delete(p.index, id)
		p.lru.Remove(el)
	}
}

// forgetUnmined is forget, keeping a tombstone a block may have set meanwhile.
func (p *TxPool) forgetUnmined(id tron.TxID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if el, ok := p.index[id]; ok && el.Value.(*lruEntry).state != txMined {
		delete(p.index, id)
		p.lru.Remove(el)
	}
}

// insertLocked adds id at the MRU end and evicts from the LRU end
// while over capacity. Caller holds p.mu.
func (p *TxPool) insertLocked(id tron.TxID, state txState) {
	el := p.lru.PushBack(&lruEntry{id: id, state: state})
	p.index[id] = el
	for p.lru.Len() > p.cfg.TxSeenCapacity {
		front := p.lru.Front()
		if front == nil {
			break
		}
		entry := front.Value.(*lruEntry)
		delete(p.index, entry.id)
		p.lru.Remove(front)
	}
}

// Stats returns a consistent snapshot.
func (p *TxPool) Stats() TxPoolStats {
	p.mu.Lock()
	seen := len(p.index)
	p.mu.Unlock()
	return TxPoolStats{
		Verified:     p.verifiedCounter.Load(),
		Invalid:      p.invalidCounter.Load(),
		Duplicates:   p.duplicateCounter.Load(),
		MinedDropped: p.minedDropCounter.Load(),
		QueueDropped: p.queueDropCounter.Load(),
		Seen:         seen,
		QueueLength:  len(p.queue),
	}
}

// validateTxShape performs the synchronous checks shared by the pool
// and by BroadcastTransaction, returning the TxID on success:
// raw_data present, >= 1 contract, >= 1 signature, every signature
// 65..68 bytes.
func validateTxShape(tx *core.Transaction) (tron.TxID, error) {
	if tx == nil || tx.GetRawData() == nil {
		return tron.TxID{}, fmt.Errorf("%w: missing raw_data", ErrInvalidTransaction)
	}
	if len(tx.GetRawData().GetContract()) < 1 {
		return tron.TxID{}, fmt.Errorf("%w: no contract in raw_data", ErrInvalidTransaction)
	}
	if len(tx.GetSignature()) < 1 {
		return tron.TxID{}, fmt.Errorf("%w: no signature", ErrInvalidTransaction)
	}
	for i, sig := range tx.GetSignature() {
		if len(sig) < MinSignatureLength || len(sig) > MaxSignatureLength {
			return tron.TxID{}, fmt.Errorf("%w: signature %d length %d, want %d..%d",
				ErrInvalidTransaction, i, len(sig), MinSignatureLength, MaxSignatureLength)
		}
	}
	return TxIDOf(tx)
}

// verifyTx checks tx's shape and that its primary signature recovers. Only
// sig[0] is recovered; whether that signer may sign is not known here. The id is
// returned even when recovery fails.
func verifyTx(tx *core.Transaction) (tron.TxID, error) {
	id, err := validateTxShape(tx)
	if err != nil {
		return id, err
	}
	if _, err := gcrypto.RecoverAddress(tron.Hash(id), tx.GetSignature()[0][:65]); err != nil {
		return id, fmt.Errorf("%w: primary signer recovery: %v", ErrInvalidTransaction, err)
	}
	return id, nil
}

// TxIDOf computes TxID = SHA256(marshaled raw_data).
func TxIDOf(tx *core.Transaction) (tron.TxID, error) {
	if tx == nil || tx.GetRawData() == nil {
		return tron.TxID{}, fmt.Errorf("%w: missing raw_data", ErrInvalidTransaction)
	}
	b, err := proto.Marshal(tx.GetRawData())
	if err != nil {
		return tron.TxID{}, fmt.Errorf("%w: marshal raw_data: %v", ErrInvalidTransaction, err)
	}
	sum := sha256.Sum256(b)
	return tron.TxID(sum), nil
}

// isMined reports whether id is recorded as mined.
func (p *TxPool) isMined(id tron.TxID) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	el, ok := p.index[id]
	return ok && el.Value.(*lruEntry).state == txMined
}

// verifyAndPublish recovers the primary signer and publishes on success.
// Only sig[0] is recovered (spec: "at least the primary signer");
// remaining signatures are length-checked at Submit time.
func (p *TxPool) verifyAndPublish(tx *core.Transaction) {
	id, err := verifyTx(tx)
	if err != nil {
		p.invalidCounter.Add(1)
		// The id does not cover the signature: a genuine copy may follow.
		p.forgetUnmined(id)
		return
	}
	ev := eventbus.PendingTxEvent{
		TxID:         id,
		Tx:           tx,
		ReceivedAtMs: time.Now().UnixMilli(),
	}
	if p.onVerified != nil {
		if p.isMined(id) {
			p.minedDropCounter.Add(1)
			return
		}
		p.verifiedCounter.Add(1)
		p.onVerified(ev)
		return
	}
	// Re-check mined state under the dedup lock and hold it across the
	// bus publish (a non-blocking channel send), so a block that mines
	// this tx cannot win the race and still see it emitted as pending.
	p.mu.Lock()
	if el, ok := p.index[id]; ok && el.Value.(*lruEntry).state == txMined {
		p.mu.Unlock()
		p.minedDropCounter.Add(1)
		return
	}
	p.verifiedCounter.Add(1)
	if p.bus != nil {
		p.bus.PublishPendingTx(ev)
	}
	p.mu.Unlock()
}
