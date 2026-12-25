package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/devchain"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// DevConfig configures a DevBackend. Fork mode is selected by Fetcher.
type DevConfig struct {
	Strategy          devchain.MiningStrategy // "" = automine
	BlockInterval     time.Duration           // 0 = 3s
	SolidLag          uint64
	Premine           map[tron.Address]tron.SUN
	WitnessKey        *crypto.PrivateKey // nil = deterministic dev key
	SkipRefBlockCheck bool
	GenesisTimestamp  int64 // ms, devnet only; 0 = now
	EnergyFee         int64 // 0 = 100 in devnet, upstream parameters in fork
	ChainParameters   map[string]int64
	// UnlockedAccounts may send transactions through
	// AdminBackend.SendTransaction (eth_sendTransaction) without a key.
	UnlockedAccounts []tron.Address
	// Fetcher selects fork mode.
	Fetcher *forkfetch.Fetcher
	// DataDir persists the devnet chain and state in Pebble; a restart
	// continues the stored chain. The premine applies only when the chain
	// is created, a GenesisTimestamp differing from the stored one is an
	// error and a different WitnessKey signs from then on. Configured
	// ChainParameters and a non-zero EnergyFee override the stored values
	// of the same name; other stored parameters are kept. The mempool is
	// lost. Snapshots are refused. A directory holding state but no chain
	// (written by an older version) is refused untouched.
	DataDir string
	// ZkSnark overrides the shielded-precompile verifier.
	ZkSnark tvm.ZkSnarkVerifier
	Bus     *eventbus.Bus // nil = owned bus
	// DisableAdmin makes Admin() report unavailable, which disables the
	// gRPC AdminService and the evm_*/anvil_* JSON-RPC dev methods
	// (ErrAdminDisabled).
	DisableAdmin bool
}

// DevBackend serves devnet and fork mode.
type DevBackend struct {
	backend.BusStreams

	mode     backend.Mode
	chain    *devchain.Chain
	genesis  tron.BlockID
	chainID  uint64
	first    int64 // lowest block held: 0, or the fork anchor
	witness  tron.Address
	interval time.Duration // ticker period; 0 unless interval mining
	ownBus   bool
	persist  bool
	adminOff bool // Admin() gate (DevConfig.DisableAdmin)

	// mu serializes every use of db and proc, which are not safe for
	// concurrent use (reads fill caches), and every block production.
	mu           sync.Mutex
	db           *state.StateDB
	proc         *actuator.Processor
	unlocked     []tron.Address // immutable
	impersonated map[tron.Address]bool
	intervalOff  bool  // SetAutomine replaced interval mining
	offset       int64 // IncreaseTime total
	offsets      map[uint64]int64
	closed       atomic.Bool // set under mu; read by the lock-free chain reads

	stop     chan struct{}
	ticker   sync.WaitGroup
	start    sync.Once
	shutdown sync.Once
}

var (
	_ backend.Backend      = (*DevBackend)(nil)
	_ backend.AdminBackend = (*DevBackend)(nil)
)

// NewDev builds a devnet or fork chain. Call Start to begin interval mining
// and Close to release it.
func NewDev(cfg DevConfig) (*DevBackend, error) {
	d := &DevBackend{mode: backend.ModeDevNet, offsets: map[uint64]int64{}, stop: make(chan struct{}), adminOff: cfg.DisableAdmin,
		unlocked: slices.Clone(cfg.UnlockedAccounts), impersonated: map[tron.Address]bool{}}
	strategy := cfg.Strategy
	if strategy == "" {
		strategy = devchain.StrategyAutomine
	}
	// The chain's own interval ticker would run outside mu, so this adapter
	// mines a manual chain itself.
	if strategy == devchain.StrategyInterval {
		strategy = devchain.StrategyManual
		d.interval = cfg.BlockInterval
		if d.interval <= 0 {
			d.interval = 3 * time.Second
		}
	}

	bus := cfg.Bus
	if bus == nil {
		bus = eventbus.New(eventbus.Config{})
		d.ownBus = true
	}
	d.Bus = bus

	chainCfg := devchain.Config{
		Mode: devchain.ModeDevnet, MiningStrategy: strategy, BlockInterval: cfg.BlockInterval,
		SolidLag: cfg.SolidLag, Premine: cfg.Premine, WitnessKey: cfg.WitnessKey,
		SkipRefBlockCheck: cfg.SkipRefBlockCheck, GenesisTimestampMs: cfg.GenesisTimestamp,
		ChainParameters: cfg.ChainParameters, Bus: bus,
	}
	now := cfg.GenesisTimestamp
	if now == 0 {
		now = time.Now().UnixMilli()
	}
	switch {
	case cfg.Fetcher != nil:
		d.mode = backend.ModeFork
		chainCfg.Mode, chainCfg.Fetcher = devchain.ModeFork, cfg.Fetcher
		d.first = int64(cfg.Fetcher.ForkBlock().Number)
		d.genesis = tron.BlockID(cfg.Fetcher.Genesis().ID)
		d.db = state.NewForkDB(cfg.Fetcher, state.Options{
			ChainParameters: cfg.ChainParameters, EnergyFee: cfg.EnergyFee,
		})
	default:
		fee := cfg.EnergyFee
		if fee <= 0 {
			fee = 100
		}
		opts := state.Options{
			ChainParameters: cfg.ChainParameters, BlockTimestampMs: now,
			GenesisTimestampMs: now, EnergyFee: fee,
		}
		if cfg.DataDir == "" {
			d.db = state.NewMem(opts)
			break
		}
		stored, err := devchain.InspectDataDir(cfg.DataDir)
		if err != nil {
			return nil, fmt.Errorf("engine: data dir: %w", err)
		}
		if stored {
			// Options would replace the stored values; the devchain applies
			// the configured parameters over the stored ones, key by key.
			opts = state.Options{EnergyFee: max(cfg.EnergyFee, 0)}
			if _, ok := cfg.ChainParameters["energyFee"]; !ok && cfg.EnergyFee > 0 {
				// A stored energyFee parameter would outrank the option.
				params := map[string]int64{"energyFee": cfg.EnergyFee}
				maps.Copy(params, cfg.ChainParameters)
				chainCfg.ChainParameters = params
			}
		}
		db, err := state.NewPebble(cfg.DataDir, opts)
		if err != nil {
			return nil, fmt.Errorf("engine: open state: %w", err)
		}
		d.db, d.persist = db, true
	}
	if d.db == nil {
		return nil, errors.New("engine: cannot create state")
	}

	// The clock is late-bound: the processor must exist before the chain.
	var chain *devchain.Chain
	d.proc = actuator.NewProcessor(d.db, actuator.Config{
		SkipRefBlockCheck: cfg.SkipRefBlockCheck,
		ZkSnark:           cfg.ZkSnark,
		NowMs: func() int64 {
			if chain == nil {
				return now
			}
			return chain.ClockMs()
		},
	})
	chainCfg.State, chainCfg.Processor = d.db, d.proc
	c, err := devchain.New(chainCfg)
	if err != nil {
		d.db.Close()
		return nil, err
	}
	chain, d.chain = c, c
	d.offset = c.TimeOffsetMs()
	d.witness = c.WitnessAddress()
	if d.mode == backend.ModeDevNet {
		d.genesis = c.GenesisID()
		// CHAINID is the tail of the genesis ID, as in java-tron.
		d.db.SetGenesisID(state.Hash(d.genesis))
	}
	d.chainID = d.db.ChainID()
	if err := d.db.Error(); err != nil {
		d.Close()
		return nil, fmt.Errorf("engine: initialise state: %w", err)
	}
	return d, nil
}

// Start begins interval mining, if configured.
func (d *DevBackend) Start() {
	if d.interval <= 0 {
		return
	}
	d.start.Do(func() {
		d.ticker.Add(1)
		go func() {
			defer d.ticker.Done()
			t := time.NewTicker(d.interval)
			defer t.Stop()
			for {
				select {
				case <-d.stop:
					return
				case <-t.C:
					d.mu.Lock()
					if !d.closed.Load() && !d.intervalOff && d.chain.MempoolSize() > 0 {
						// A failed block leaves the mempool for the next tick.
						_, _ = d.chain.Mine(1, 0)
					}
					d.mu.Unlock()
				}
			}
		}()
	})
}

// Close stops mining and closes the state and any owned bus. Idempotent.
func (d *DevBackend) Close() error {
	var err error
	d.shutdown.Do(func() {
		close(d.stop)
		d.ticker.Wait()
		d.mu.Lock()
		defer d.mu.Unlock()
		d.closed.Store(true)
		if d.chain != nil {
			d.chain.Close()
		}
		err = d.db.Close()
		if d.ownBus {
			d.Bus.Close()
		}
	})
	return err
}

var errClosed = backend.Errorf(backend.ErrRejected, "node is stopped")

// alive guards the reads that only need the chain's own lock.
func (d *DevBackend) alive(ctx context.Context) error {
	if d.closed.Load() {
		return errClosed
	}
	return ctx.Err()
}

// locked runs fn with exclusive access to the state. A failed state read
// (a fork fetch, a disk error) overrides fn's result, so it is never
// reported as a missing object.
func (d *DevBackend) locked(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed.Load() {
		return errClosed
	}
	d.db.ClearError()
	err := fn()
	if serr := d.db.Error(); serr != nil {
		d.db.ClearError()
		return d.stateError(serr)
	}
	return err
}

func (d *DevBackend) stateError(err error) error {
	if d.mode == backend.ModeFork {
		// The upstream's text may carry its URL or key.
		return backend.Errorf(backend.ErrUpstream, "fork state fetch failed")
	}
	return fmt.Errorf("engine: state: %w", err)
}

// localOnly fails a listing that a fork cannot answer completely.
func (d *DevBackend) localOnly(what string) error {
	if d.mode == backend.ModeFork {
		return backend.Errorf(backend.ErrRejected, "fork mode cannot read remote %s", what)
	}
	return nil
}

// Mode returns devnet or fork.
func (d *DevBackend) Mode() backend.Mode { return d.mode }

// ChainID is the last four bytes of the genesis ID.
func (d *DevBackend) ChainID() uint64 { return d.chainID }

// GenesisBlockID returns block 0's ID (the upstream's in fork mode).
func (d *DevBackend) GenesisBlockID() tron.BlockID { return d.genesis }

// Admin succeeds for devnet and fork unless admin was disabled
// (DevConfig.DisableAdmin), in which case it reports unavailable and
// every admin surface answers ErrAdminDisabled.
func (d *DevBackend) Admin() (backend.AdminBackend, bool) {
	if d.adminOff {
		return nil, false
	}
	return d, true
}

// NodeInfo reports the head and solid heights.
func (d *DevBackend) NodeInfo(ctx context.Context) (*core.NodeInfo, error) {
	if err := d.alive(ctx); err != nil {
		return nil, err
	}
	head, id := d.chain.Head()
	return &core.NodeInfo{
		BeginSyncNum:  d.first,
		Block:         fmt.Sprintf("Num:%d,ID:%s", head, id.Hex()),
		SolidityBlock: fmt.Sprintf("Num:%d", d.chain.SolidHeight()),
	}, nil
}

// ListNodes is empty: a dev chain has no peers.
func (d *DevBackend) ListNodes(ctx context.Context) ([]*api.Node, error) { return nil, ctx.Err() }

// --- admin ---

// Snapshot captures chain and state. Unavailable with a DataDir, where
// committed blocks cannot be undone: the store holds no undo history.
func (d *DevBackend) Snapshot(ctx context.Context) (uint64, error) {
	if d.persist {
		return 0, backend.Errorf(backend.ErrRejected, "snapshots are not supported with a data dir")
	}
	var id uint64
	err := d.locked(ctx, func() error {
		id = d.chain.Snapshot()
		d.offsets[id] = d.offset
		return nil
	})
	return id, err
}

// Revert restores a snapshot, consuming it and later ones. Events already
// published for dropped blocks are not retracted.
func (d *DevBackend) Revert(ctx context.Context, id uint64) error {
	return d.locked(ctx, func() error {
		if err := d.chain.Revert(id); err != nil {
			if errors.Is(err, devchain.ErrSnapshotNotFound) {
				return backend.Errorf(backend.ErrNotFound, "snapshot %d", id)
			}
			return err
		}
		d.offset = d.offsets[id]
		for k := range d.offsets {
			if k >= id {
				delete(d.offsets, k)
			}
		}
		return nil
	})
}

// Mine produces blocks (at least one) and returns the last.
func (d *DevBackend) Mine(ctx context.Context, blocks uint64, timestampDeltaMs int64) (*core.Block, error) {
	var b *core.Block
	err := d.locked(ctx, func() (err error) {
		b, err = d.chain.Mine(blocks, timestampDeltaMs)
		return err
	})
	if err != nil {
		return nil, err
	}
	return b, nil
}

// SetAccountBalance sets a TRX balance, creating the account if needed.
func (d *DevBackend) SetAccountBalance(ctx context.Context, addr tron.Address, balance tron.SUN) error {
	if balance < 0 || addr.IsZero() {
		return backend.Errorf(backend.ErrInvalidArgument, "address and non-negative balance required")
	}
	return d.locked(ctx, func() error { return d.chain.SetAccountBalance(addr, balance) })
}

// IncreaseTime advances chain time and returns the total offset.
func (d *DevBackend) IncreaseTime(ctx context.Context, deltaMs int64) (int64, error) {
	if deltaMs < 0 {
		return 0, backend.Errorf(backend.ErrInvalidArgument, "time cannot go back")
	}
	var total int64
	err := d.locked(ctx, func() error {
		if _, err := d.chain.TryIncreaseTime(deltaMs); err != nil {
			return err
		}
		d.offset += deltaMs
		total = d.offset
		return nil
	})
	return total, err
}

// SetChainParameter sets one chain parameter.
func (d *DevBackend) SetChainParameter(ctx context.Context, key string, value int64) error {
	return d.locked(ctx, func() error {
		if err := d.chain.SetChainParameter(key, value); err != nil {
			if errors.Is(err, devchain.ErrNotPersisted) {
				return err
			}
			return backend.Errorf(backend.ErrInvalidArgument, "%v", err)
		}
		return nil
	})
}

// --- broadcast ---

const defaultMaxTxSize = 500 * 1024

// BroadcastTransaction admits tx: it is mined at once under automine, else
// queued in the mempool.
func (d *DevBackend) BroadcastTransaction(ctx context.Context, tx *core.Transaction) (*backend.BroadcastResult, error) {
	if tx.GetRawData() == nil {
		return backend.Rejected(tron.TxID{}, backend.Errorf(backend.ErrInvalidTransaction, "missing raw_data")), nil
	}
	id := actuator.TxIDOf(tx)
	// The chain keeps the pointer it is given.
	own := proto.Clone(tx).(*core.Transaction)
	var result *backend.BroadcastResult
	err := d.locked(ctx, func() (err error) {
		result, err = d.submit(ctx, id, own, proto.Size(own), d.chain.Broadcast)
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// submit admits tx through send and classifies the outcome. size is the size
// the limit applies to. Call with d.mu held.
func (d *DevBackend) submit(ctx context.Context, id tron.TxID, tx *core.Transaction, size int,
	send func(context.Context, *core.Transaction) (tron.TxID, error)) (*backend.BroadcastResult, error) {
	// The actuator's keys for this parameter.
	limit := d.param(defaultMaxTxSize, "MAX_TX_SIZE", "maxTxSize", "getMaxTransactionSize")
	if int64(size) > limit {
		return backend.Rejected(id, backend.Errorf(backend.ErrTooBig, "size %d > %d", size, limit)), nil
	}
	_, err := send(ctx, tx)
	if err == nil {
		return backend.Accepted(id, 0), nil
	}
	kind := backend.ErrContractValidate
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, devchain.ErrNotPersisted):
		return nil, err
	case errors.Is(err, actuator.ErrStateError):
		return nil, d.stateError(err)
	case errors.Is(err, devchain.ErrDuplicateTransaction):
		kind = backend.ErrDupTransaction
	case errors.Is(err, actuator.ErrBadSignature), errors.Is(err, actuator.ErrPermission):
		kind = backend.ErrSigFormat
	case errors.Is(err, actuator.ErrBadRefBlock):
		kind = backend.ErrTapos
	case errors.Is(err, actuator.ErrExpiredTx):
		kind = backend.ErrExpired
	}
	return backend.Rejected(id, backend.Errorf(kind, "%v", err)), nil
}
