package gotron

import (
	"context"
	"errors"
	"sync"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// Lifecycle errors.
var (
	ErrNotStarted = errors.New("gotron: node not started")
	ErrStarted    = errors.New("gotron: node already started")
	ErrStopped    = errors.New("gotron: node stopped")
)

// Node is an embedded gotron node. Its methods are safe for concurrent use.
// It runs once: after Stop, make a new Node.
type Node struct {
	cfg Config
	o   options
	bus *eventbus.Bus
	gw  *gateways

	// lifecycle serializes Start and Stop, and guards the stop lists.
	lifecycle    sync.Mutex
	started      bool
	serviceStops []StopFunc
	closers      []func() error

	mu      sync.RWMutex // guards backend, stopped and followerStats
	backend Backend
	stopped bool

	followerStats func() FollowerStats // follower mode only

	stopOnce sync.Once
	done     chan struct{}
	stopErr  error
}

// New validates cfg and returns a Node. It does no I/O; subscriptions may be
// made before Start.
func New(cfg Config, opts ...Option) (*Node, error) {
	n := &Node{cfg: cfg, done: make(chan struct{}), gw: newGateways()}
	for _, opt := range opts {
		opt(&n.o)
	}
	if err := cfg.validate(n.o.fetcher != nil || n.o.native != nil, n.o.transport != nil, n.o.full != nil); err != nil {
		return nil, err
	}
	n.bus = eventbus.New(eventbus.Config{
		RecentBlocksCap: cfg.Events.RecentBlocks, RecentLogsCap: cfg.Events.RecentLogs,
	})
	return n, nil
}

// Start brings the node up. ctx bounds startup only; the node runs until
// Stop. A failed Start leaves the node stopped.
func (n *Node) Start(ctx context.Context) error {
	n.lifecycle.Lock()
	defer n.lifecycle.Unlock()
	if n.isStopped() {
		return ErrStopped
	}
	if n.started {
		return ErrStarted
	}
	n.started = true
	err := n.start(ctx)
	if err != nil {
		n.markStopped()
		return errors.Join(err, n.teardown(context.WithoutCancel(ctx)))
	}
	return nil
}

func (n *Node) start(ctx context.Context) error {
	var be Backend
	var run func()
	var err error
	if n.cfg.Mode == ModeFollower {
		be, run, err = n.startFollower(ctx)
	} else {
		be, run, err = n.startDev(ctx)
	}
	if err != nil {
		return err
	}
	for _, start := range n.o.services {
		stop, err := start(ctx, be)
		if err != nil {
			return err
		}
		if stop != nil {
			n.serviceStops = append(n.serviceStops, stop)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.startGateways(be); err != nil {
		return err
	}
	n.mu.Lock()
	n.backend = be
	n.mu.Unlock()
	run()
	return nil
}

func (n *Node) teardown(ctx context.Context) error {
	// Close the bus FIRST (P1-1): stream handlers loop on subscription
	// channels that only close with the bus, so closing it here lets idle
	// streams exit immediately instead of stalling the gateways'
	// GracefulStop until its timeout.
	n.bus.Close()
	var errs []error
	for i := len(n.serviceStops) - 1; i >= 0; i-- {
		errs = append(errs, n.serviceStops[i](ctx))
	}
	for i := len(n.closers) - 1; i >= 0; i-- {
		errs = append(errs, n.closers[i]())
	}
	n.serviceStops, n.closers = nil, nil
	return errors.Join(errs...)
}

func (n *Node) isStopped() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.stopped
}

func (n *Node) markStopped() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopped = true
}

// Stop shuts down services, networking, mining, storage, upstream
// connections and subscriptions. It is idempotent. If ctx ends first, Stop
// returns its error and shutdown continues.
func (n *Node) Stop(ctx context.Context) error {
	n.stopOnce.Do(func() {
		go func() {
			defer close(n.done)
			n.lifecycle.Lock()
			defer n.lifecycle.Unlock()
			n.markStopped()
			n.stopErr = n.teardown(ctx)
		}()
	})
	select {
	case <-n.done:
		return n.stopErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Backend returns the node's service contract, for gateways.
func (n *Node) Backend() (Backend, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	switch {
	case n.stopped:
		return nil, ErrStopped
	case n.backend == nil:
		return nil, ErrNotStarted
	}
	return n.backend, nil
}

// Mode returns the configured mode.
func (n *Node) Mode() Mode { return n.cfg.Mode }

// ChainID returns the chain ID, or 0 unless the node is running.
func (n *Node) ChainID() uint64 {
	b, err := n.Backend()
	if err != nil {
		return 0
	}
	return b.ChainID()
}

// GenesisBlockID returns block 0's ID, or zero unless the node is running.
func (n *Node) GenesisBlockID() BlockID {
	b, err := n.Backend()
	if err != nil {
		return BlockID{}
	}
	return b.GenesisBlockID()
}

// SubscribeBlocks streams block events until ctx ends.
func (n *Node) SubscribeBlocks(ctx context.Context, opts BlockSubOpts) (*BlockSubscription, error) {
	if n.isStopped() {
		return nil, ErrStopped
	}
	return n.bus.SubscribeBlocks(ctx, opts)
}

// SubscribePendingTxs streams unconfirmed transactions until ctx ends: those
// gossiped to a follower, or queued in the mempool under interval or manual
// mining. Automine has no pending state.
func (n *Node) SubscribePendingTxs(ctx context.Context, opts TxSubOpts) (*PendingTxSubscription, error) {
	if n.isStopped() {
		return nil, ErrStopped
	}
	return n.bus.SubscribePendingTxs(ctx, opts)
}

// SubscribeLogs streams contract logs until ctx ends. P2P carries no
// receipts, so a follower takes logs from its fallback full node and returns
// ErrUnsupportedInFollowerMode without one. A log revoked by a reorg is sent
// again with Removed set. A follower's stream that cannot get some block's
// logs ends with ErrLogsInterrupted: backfill with GetLogs and resubscribe.
func (n *Node) SubscribeLogs(ctx context.Context, filter LogFilter) (*LogSubscription, error) {
	if n.isStopped() {
		return nil, ErrStopped
	}
	if n.cfg.Mode == ModeFollower && n.o.full == nil && n.cfg.Fallback.GRPC == "" {
		return nil, ErrUnsupportedInFollowerMode
	}
	return n.bus.SubscribeLogs(ctx, filter)
}

// Broadcast submits a signed transaction. A rejection is a receipt with
// Accepted false; see its Err method.
func (n *Node) Broadcast(ctx context.Context, tx *core.Transaction) (*BroadcastReceipt, error) {
	b, err := n.Backend()
	if err != nil {
		return nil, err
	}
	return b.BroadcastTransaction(ctx, tx)
}

// CreateTransaction builds an unsigned transaction; zero opts are filled from
// the chain.
func (n *Node) CreateTransaction(ctx context.Context, t core.Transaction_Contract_ContractType, contract proto.Message, opts TxOptions) (*core.Transaction, TxID, error) {
	b, err := n.Backend()
	if err != nil {
		return nil, TxID{}, err
	}
	return b.CreateTransaction(ctx, t, contract, opts)
}

// SimulateCall runs a call without changing state; an empty ContractAddress
// simulates a deployment. A call that ran and failed is reported by
// SimResult.Err.
func (n *Node) SimulateCall(ctx context.Context, call *core.TriggerSmartContract, opts CallOpts) (*SimResult, error) {
	b, err := n.Backend()
	if err != nil {
		return nil, err
	}
	return b.TriggerConstantContract(ctx, call, opts)
}

// NowBlock returns the head block.
func (n *Node) NowBlock(ctx context.Context) (*core.Block, error) {
	b, err := n.Backend()
	if err != nil {
		return nil, err
	}
	return b.NowBlock(ctx, false)
}

// SolidBlock returns the latest solidified block.
func (n *Node) SolidBlock(ctx context.Context) (*core.Block, error) {
	b, err := n.Backend()
	if err != nil {
		return nil, err
	}
	return b.NowBlock(ctx, true)
}

// GetAccount returns an account at the head.
func (n *Node) GetAccount(ctx context.Context, addr tron.Address) (*core.Account, error) {
	b, err := n.Backend()
	if err != nil {
		return nil, err
	}
	return b.GetAccount(ctx, addr, false)
}

// TransactionInfo returns the receipt of an included transaction.
func (n *Node) TransactionInfo(ctx context.Context, id tron.TxID) (*core.TransactionInfo, error) {
	b, err := n.Backend()
	if err != nil {
		return nil, err
	}
	return b.TransactionInfoByID(ctx, id, false)
}

// GetLogs returns historical contract logs.
func (n *Node) GetLogs(ctx context.Context, q LogQuery) ([]ContractLogEvent, error) {
	b, err := n.Backend()
	if err != nil {
		return nil, err
	}
	return b.GetLogs(ctx, q)
}

// Admin returns the dev-chain controls, or (nil, false) in follower mode,
// when admin is disabled (RPCConfig.DisableAdmin), or when the node is not
// running.
func (n *Node) Admin() (AdminController, bool) {
	b, err := n.Backend()
	if err != nil {
		return nil, false
	}
	return b.Admin()
}
