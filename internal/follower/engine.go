// Package follower is gotron's Mode B (stateless follower) engine: it
// consumes blocks and pending transactions from the TRON P2P layer,
// verifies them (exact java-tron txTrieRoot, witness-signature
// recovery, worker-pool transaction signature recovery), tracks the
// canonical chain through out-of-order arrivals and fork reorgs,
// advances solidity by distinct-witness confirmation, and republishes
// everything on the EventBus. It can also broadcast locally signed
// transactions back through P2P.
//
// The package depends only on gotron's own pb/, internal/p2p,
// internal/eventbus and pkg/ primitives — no external TRON SDK.
package follower

import (
	"context"
	"fmt"
	"sync"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/pb/core"
	gcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

// P2PTransport is the subset of *p2p.Manager the Engine needs for
// outbound broadcast and peer counting. *p2p.Manager satisfies it;
// tests inject fakes.
type P2PTransport interface {
	BroadcastTransaction(tx *core.Transaction) (int, error)
	Peers() []*p2p.Peer
}

// Stats is a point-in-time snapshot across tracker, tx pool and peers.
type Stats struct {
	ConnectedPeers int
	HeadHeight     int64
	HasHead        bool
	SolidHeight    int64
	HasSolid       bool

	BlocksProcessed   int64
	DuplicateBlocks   int64
	InvalidBlocks     int64
	ImplausibleBlocks int64
	Reorgs            int64
	ForkDropped       int64
	BufferedBlocks    int
	BufferedDropped   int64
	CanonicalRetained int

	PendingVerified     int64
	PendingInvalid      int64
	PendingDuplicates   int64
	PendingMinedDropped int64
	PendingQueueDropped int64
	TxsSeen             int

	HighestSeen      int64 // highest validated block height seen
	HeadLag          int64 // HighestSeen - HeadHeight
	Stalled          bool  // gap repair cannot currently advance the head
	BackfilledBlocks int64 // blocks connected by gap repair
	BackfillAttempts int64
	BackfillFailures int64 // attempts that ended with the head still behind
	LastBlockAtMs    int64 // when the head last advanced, 0 before the first block
	LastRepairError  string
}

// Engine wires a block Tracker, a TxPool, an optional P2P transport and
// an EventBus together. Inbound p2p callbacks are OnBlock and
// OnTransactions (bound to a real Manager by NewWithManager, or by the
// caller when constructing their own Manager). Engine methods are safe
// for concurrent use.
type Engine struct {
	cfg       Config
	bus       *eventbus.Bus
	tracker   *Tracker
	pool      *TxPool
	transport P2PTransport

	manager   *p2p.Manager // owned manager (NewWithManager), else nil
	runCancel context.CancelFunc

	mu        sync.Mutex
	publishMu sync.Mutex // serializes tracker insertion + bus publication order
	started   bool
	stopped   bool
	cbWg      sync.WaitGroup // in-flight inbound callbacks
	stopOnce  sync.Once
	startWg   sync.WaitGroup

	repair repairState
}

// NewEngine creates an Engine around transport (may be nil: inbound
// handling and local validation still work; BroadcastTransaction then
// returns ErrNoPeers). When the caller owns the transport they must
// wire its callbacks to eng.OnBlock / eng.OnTransactions themselves.
// A nil bus creates a fresh eventbus.Bus (see Bus()).
func NewEngine(cfg Config, bus *eventbus.Bus, transport P2PTransport) *Engine {
	cfg = normalizeConfig(cfg)
	if bus == nil {
		bus = eventbus.New(eventbus.Config{})
	}
	e := &Engine{
		cfg:       cfg,
		bus:       bus,
		tracker:   NewTracker(cfg),
		transport: transport,
	}
	e.repair.wake = make(chan struct{}, 1)
	e.pool = NewTxPool(cfg, bus)
	e.tracker.onAncestorBlock = func(b *core.Block) { e.markBlockTxs(b, true) }
	return e
}

// NewWithManager creates an Engine owning a real *p2p.Manager for
// network, with OnBlock/OnTransactions already wired to the engine.
// Start then bootstraps discovery and runs the peer loop; Stop closes
// the manager. Constructing it performs no network I/O.
func NewWithManager(cfg Config, bus *eventbus.Bus, network p2p.Network) (*Engine, error) {
	cfg = normalizeConfig(cfg)
	e := NewEngine(cfg, bus, nil)
	m, err := p2p.NewManager(p2p.Config{
		Network:          network,
		MaxPeers:         cfg.P2PMaxPeers,
		OnBlock:          func(ev p2p.BlockEvent) { e.OnBlock(ev) },
		OnTransactions:   func(ev p2p.TxEvent) { e.OnTransactions(ev) },
		CheckBlock:       e.CheckBlock,
		CheckTransaction: e.CheckTransaction,
		Logf:             cfg.Logf,
	})
	if err != nil {
		return nil, err
	}
	e.transport = m
	e.manager = m
	return e, nil
}

// Bus returns the engine's event bus.
func (e *Engine) Bus() *eventbus.Bus { return e.bus }

// Tracker returns the block tracker (Backend-facing queries).
func (e *Engine) Tracker() *Tracker { return e.tracker }

// TxPool returns the pending-transaction pool.
func (e *Engine) TxPool() *TxPool { return e.pool }

// Manager returns the owned *p2p.Manager, or nil when a transport was
// injected (or none was given).
func (e *Engine) Manager() *p2p.Manager { return e.manager }

// Transport returns the outbound transport (may be nil).
func (e *Engine) Transport() P2PTransport { return e.transport }

// Start launches tx-verification workers, the gap-repair goroutine and, for an owned manager,
// bootstrap discovery (repeated periodically) plus the peer-maintenance loop under ctx.
// Starting twice is a no-op. The ctx is only used for the owned
// manager's Run loop; Stop is the primary shutdown path.
func (e *Engine) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.mu.Lock()
	if e.stopped {
		e.mu.Unlock()
		return ErrStopped
	}
	if e.started {
		e.mu.Unlock()
		return nil
	}
	e.started = true
	// Not derived from ctx: a short-lived one must not disable repair.
	repairCtx, repairCancel := context.WithCancel(context.Background())
	e.repair.cancel = repairCancel
	e.repair.wg.Add(1)
	go func() {
		defer e.repair.wg.Done()
		e.repairLoop(repairCtx)
	}()
	var runCtx context.Context
	if e.manager != nil {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithCancel(ctx)
		e.runCancel = cancel
		// Add before unlocking so a concurrent Stop's Wait cannot
		// observe a zero counter while Start is still bootstrapping.
		e.startWg.Add(1)
	}
	e.mu.Unlock()

	e.pool.Start()
	if e.manager != nil {
		e.manager.Bootstrap(runCtx)
		e.mu.Lock()
		stopped := e.stopped
		e.mu.Unlock()
		if stopped {
			e.startWg.Done()
			return nil
		}
		e.startWg.Add(1)
		go func() {
			defer e.startWg.Done()
			e.manager.Rediscover(runCtx, p2p.DiscoveryInterval)
		}()
		go func() {
			defer e.startWg.Done()
			if err := e.manager.Run(runCtx); err != nil && runCtx.Err() == nil {
				e.cfg.logf("follower: p2p run ended: %v", err)
			}
		}()
	}
	return nil
}

// Stop shuts the engine down: inbound callbacks are dropped henceforth,
// gap repair is cancelled, in-flight callbacks finish, the owned manager (if any) is closed,
// queued transactions drain through the workers, and workers exit.
// Idempotent. The EventBus is caller-owned and is not closed.
func (e *Engine) Stop() {
	e.stopOnce.Do(func() {
		e.mu.Lock()
		e.stopped = true
		cancelRepair := e.repair.cancel
		e.mu.Unlock()
		if cancelRepair != nil {
			cancelRepair()
		}
		e.repair.wg.Wait()
		e.cbWg.Wait()
		if e.manager != nil {
			if e.runCancel != nil {
				e.runCancel()
			}
			e.manager.Close()
			e.startWg.Wait()
		}
		e.pool.Stop()
	})
}

// enter registers an inbound callback unless stopped.
func (e *Engine) enter() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopped {
		return false
	}
	e.cbWg.Add(1)
	return true
}

func (e *Engine) leave() { e.cbWg.Done() }

// OnBlock is the p2p inbound block callback.
func (e *Engine) OnBlock(ev p2p.BlockEvent) {
	_ = e.AddBlock(ev.Block, ev.ID)
}

// CheckBlock is p2p.Config.CheckBlock: the checks of AddBlock that depend on
// the block alone. A failure counts as an invalid block.
func (e *Engine) CheckBlock(block *core.Block, id tron.BlockID) error {
	_, err := validateBlock(block, id, e.cfg)
	if err != nil {
		e.tracker.countInvalid()
	}
	return err
}

// CheckTransaction is p2p.Config.CheckTransaction: the checks of the tx pool.
// A failure counts as an invalid pending transaction.
func (e *Engine) CheckTransaction(tx *core.Transaction) error {
	_, err := verifyTx(tx)
	if err != nil {
		e.pool.invalidCounter.Add(1)
	}
	return err
}

// OnTransactions is the p2p inbound pending-transaction callback.
func (e *Engine) OnTransactions(ev p2p.TxEvent) {
	if !e.enter() {
		return
	}
	defer e.leave()
	for _, tx := range ev.Txs {
		e.pool.Submit(tx)
	}
}

// AddBlock validates and tracks one block, publishing the resulting
// events (BlockReorg before the replacement branch's BlockNews, then
// BlockSolids) to the bus in order, and marking the transactions of
// newly canonical blocks as mined (un-marking orphaned ones).
func (e *Engine) AddBlock(block *core.Block, expectedID tron.BlockID) error {
	_, err := e.addBlock(block, expectedID, e.cfg)
	return err
}

// addBlock is AddBlock, also reporting whether the block newly joined the
// tracker's tree.
func (e *Engine) addBlock(block *core.Block, expectedID tron.BlockID, validation Config) (bool, error) {
	if !e.enter() {
		return false, ErrStopped
	}
	defer e.leave()
	e.publishMu.Lock()
	defer e.publishMu.Unlock()
	before := e.tracker.headState()
	events, connected, err := e.tracker.addBlock(block, expectedID, validation)
	if e.tracker.headState().head > before.head {
		e.repair.mu.Lock()
		e.repair.stalled = false
		e.repair.mu.Unlock()
	}
	defer e.pokeRepair()
	for _, ev := range events {
		switch ev.Type {
		case eventbus.BlockReorg:
			for _, removed := range ev.RemovedBlocks {
				e.markBlockTxs(removed, false)
			}
		case eventbus.BlockNew:
			e.markBlockTxs(ev.Block, true)
		}
		e.bus.PublishBlock(ev)
	}
	return connected, err
}

// HandleBlock is AddBlock with a computed (no expected) BlockID.
func (e *Engine) HandleBlock(block *core.Block) error {
	return e.AddBlock(block, tron.BlockID{})
}

func (e *Engine) markBlockTxs(block *core.Block, mined bool) {
	for _, tx := range block.GetTransactions() {
		// Best effort: txs in a valid block have raw_data; skip others.
		id, err := TxIDOf(tx)
		if err != nil {
			continue
		}
		if mined {
			e.pool.MarkMined(id)
		} else {
			e.pool.MarkUnmined(id)
		}
	}
}

// SubmitTransaction queues a pending transaction for verification.
func (e *Engine) SubmitTransaction(tx *core.Transaction) (tron.TxID, bool) {
	return e.pool.Submit(tx)
}

// BroadcastTransaction validates tx (raw_data with >= 1 contract,
// signatures each 65..68 bytes, primary signer recoverable over the
// TxID) and announces it through the transport. It returns
// ErrNoPeers when no transport is configured or no peer was notified;
// in that case nothing is published locally. On success the
// transaction is also published on the local EventBus (unless
// Config.SuppressLocalPublish) and recorded in the dedup set so later
// gossip of it is not re-emitted.
func (e *Engine) BroadcastTransaction(ctx context.Context, tx *core.Transaction) (tron.TxID, int, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return tron.TxID{}, 0, err
		}
	}
	id, err := validateTxShape(tx)
	if err != nil {
		return tron.TxID{}, 0, err
	}
	if _, err := gcrypto.RecoverAddress(tron.Hash(id), tx.GetSignature()[0][:65]); err != nil {
		return id, 0, fmt.Errorf("%w: primary signer recovery: %v", ErrInvalidTransaction, err)
	}
	if e.transport == nil {
		return id, 0, ErrNoPeers
	}
	n, err := e.transport.BroadcastTransaction(tx)
	if err != nil {
		return id, n, err
	}
	if n == 0 {
		return id, 0, ErrNoPeers
	}
	if !e.cfg.SuppressLocalPublish {
		e.pool.MarkSeen(id)
		e.bus.PublishPendingTx(eventbus.PendingTxEvent{TxID: id, Tx: tx})
	}
	return id, n, nil
}

// Head returns the canonical head block.
func (e *Engine) Head() (*core.Block, bool) { return e.tracker.Head() }

// Solid returns the canonical solid block.
func (e *Engine) Solid() (*core.Block, bool) { return e.tracker.Solid() }

// BlockByNum returns the retained canonical block at height.
func (e *Engine) BlockByNum(height int64) (*core.Block, bool) {
	return e.tracker.BlockByNum(height)
}

// BlockByID returns the retained canonical block with id.
func (e *Engine) BlockByID(id tron.BlockID) (*core.Block, bool) {
	return e.tracker.BlockByID(id)
}

// Stats returns a combined snapshot.
func (e *Engine) Stats() Stats {
	ts := e.tracker.Stats()
	ps := e.pool.Stats()
	peers := 0
	if e.transport != nil {
		peers = len(e.transport.Peers())
	}
	hs := e.tracker.headState()
	var lag, lastBlockAt int64
	if hs.hasHead {
		lag = hs.highest - hs.head
		lastBlockAt = hs.lastAdvance.UnixMilli()
	}
	e.repair.mu.Lock()
	defer e.repair.mu.Unlock()
	return Stats{
		HighestSeen:         hs.highest,
		HeadLag:             lag,
		Stalled:             e.repair.stalled,
		BackfilledBlocks:    e.repair.backfilled,
		BackfillAttempts:    e.repair.attempts,
		BackfillFailures:    e.repair.failures,
		LastBlockAtMs:       lastBlockAt,
		LastRepairError:     e.repair.lastErr,
		ConnectedPeers:      peers,
		HeadHeight:          ts.HeadHeight,
		HasHead:             ts.HasHead,
		SolidHeight:         ts.SolidHeight,
		HasSolid:            ts.HasSolid,
		BlocksProcessed:     ts.BlocksProcessed,
		DuplicateBlocks:     ts.DuplicateBlocks,
		InvalidBlocks:       ts.InvalidBlocks,
		ImplausibleBlocks:   ts.ImplausibleBlocks,
		Reorgs:              ts.Reorgs,
		ForkDropped:         ts.ForkDropped,
		BufferedBlocks:      ts.BufferedBlocks,
		BufferedDropped:     ts.BufferedDropped,
		CanonicalRetained:   ts.CanonicalRetained,
		PendingVerified:     ps.Verified,
		PendingInvalid:      ps.Invalid,
		PendingDuplicates:   ps.Duplicates,
		PendingMinedDropped: ps.MinedDropped,
		PendingQueueDropped: ps.QueueDropped,
		TxsSeen:             ps.Seen,
	}
}
