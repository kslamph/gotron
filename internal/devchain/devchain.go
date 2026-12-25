// Package devchain is the devnet/fork block-producer engine: genesis
// (devnet) or fork-anchor (fork mode over forkfetch) initialization, a
// mempool with Automine/Interval/Manual mining strategies, unsigned
// transaction building, EventBus notifications, and Admin controls
// (Snapshot/Revert/Mine/SetAccountBalance/IncreaseTime/
// SetChainParameter) on top of internal/state + internal/actuator.
//
// Persistence: a devnet over a persistent StateDB stores its history with the
// state (store.go), and building a Chain over the same store continues it: the
// stored genesis, head and clock win over the Config, and the premine is not
// reapplied.
//
// Concurrency: every state transition (Broadcast admission that mines,
// Mine, Admin mutations, SimulateCall) runs under the chain write
// mutex; queries run under the read lock and return proto clones, so
// concurrent RPC-style reads never race Automine execution. The raw
// State() accessor deliberately breaks that contract (documented) for
// embedders that manage their own locking.
package devchain

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pb/core"
	pkgcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// Mode selects chain initialization.
type Mode string

const (
	ModeDevnet Mode = "devnet"
	ModeFork   Mode = "fork"
)

// MiningStrategy selects when mempool transactions enter blocks.
type MiningStrategy string

const (
	StrategyAutomine MiningStrategy = "automine"
	StrategyInterval MiningStrategy = "interval"
	StrategyManual   MiningStrategy = "manual"
)

var (
	ErrBlockNotFound        = errors.New("devchain: block not found")
	ErrDuplicateTransaction = errors.New("devchain: duplicate transaction")
	ErrSnapshotNotFound     = errors.New("devchain: snapshot not found")
	ErrInvalidConfig        = errors.New("devchain: invalid config")
)

// Config configures a Chain.
type Config struct {
	Mode           Mode
	MiningStrategy MiningStrategy
	// BlockInterval is the producer cadence (default 3s): the minimum
	// timestamp step between blocks and the Interval ticker period.
	BlockInterval time.Duration
	// SolidLag is how many blocks solidity trails the head (default 0
	// so WaitForSolid resolves immediately after mining).
	SolidLag uint64
	// Premine funds accounts at genesis (devnet) or as admin grants on
	// the fork overlay (fork mode, only when non-empty).
	Premine map[tron.Address]tron.SUN
	// WitnessKey signs produced blocks. Nil installs a deterministic
	// dev witness key so every block carries a valid witness_signature.
	WitnessKey *pkgcrypto.PrivateKey
	// SkipRefBlockCheck disables TAPOS validation in the actuator
	// (default false: real ref_block_bytes/hash enforced).
	SkipRefBlockCheck bool
	// GenesisTimestampMs seeds devnet genesis time (0 = now).
	GenesisTimestampMs int64
	// EnergyFee seeds SUN/energy when creating the StateDB (0 = 100 in
	// devnet; fork mode leaves it to upstream chain parameters).
	EnergyFee int64
	// ChainParameters seeds state chain parameters.
	ChainParameters map[string]int64
	// Fetcher is required in fork mode.
	Fetcher *forkfetch.Fetcher
	// State optionally injects a pre-built StateDB (devnet injection
	// still gets a genesis block; fork injection still anchors at the
	// fetcher head).
	State *state.StateDB
	// Processor optionally injects a pre-built actuator processor
	// bound to State (its ref registry/clock are then the caller's).
	Processor *actuator.Processor
	// Bus optionally injects the event bus (default: new bus). The
	// chain never closes an injected bus.
	Bus *eventbus.Bus
}

type chainSnapshot struct {
	stateID   int
	headNum   uint64
	headID    tron.BlockID
	headTs    int64
	solidNum  uint64
	byNum     map[uint64]*core.Block
	byID      map[tron.BlockID]uint64
	txs       map[tron.TxID]*core.Transaction
	infos     map[tron.TxID]*core.TransactionInfo
	mempool   []*core.Transaction
	local     map[*core.Transaction]struct{}
	baseMs    int64
	offsetMs  int64
	proposals actuator.ProposalsState
}

// Chain is a devnet/fork chain engine.
type Chain struct {
	cfg   Mode
	strat MiningStrategy

	mu sync.RWMutex

	db     *state.StateDB
	proc   *actuator.Processor
	bus    *eventbus.Bus
	busOwn bool

	witnessKey *pkgcrypto.PrivateKey
	witness    tron.Address

	byNum   map[uint64]*core.Block
	byID    map[tron.BlockID]uint64
	headNum uint64
	headID  tron.BlockID
	headTs  int64
	solid   uint64

	txs   map[tron.TxID]*core.Transaction
	infos map[tron.TxID]*core.TransactionInfo

	mempool   []*core.Transaction
	mempoolID map[tron.TxID]struct{}
	// local marks the pending transactions this process built itself, which
	// carry no signature (BroadcastLocal). The mark is the object's identity,
	// so a copy submitted by a client is never covered.
	local map[*core.Transaction]struct{}
	// nextTs is the timestamp the next block must have (0 = none).
	nextTs int64

	// Chain clock: baseMs + (realNow-startRealMs) + offsetMs. The start is
	// immutable after construction; base (moved by SetNextBlockTimestamp)
	// and offset (IncreaseTime) are atomic so the actuator clock callback is
	// race-free.
	baseMs      atomic.Int64
	startRealMs int64
	offsetMs    atomic.Int64

	blockIntervalMs int64
	solidLag        uint64

	genesisID tron.BlockID // devnet block 0
	persist   bool         // history is stored with the state
	fatal     error        // a commit failed (persist only)

	snaps           map[uint64]*chainSnapshot
	nextSnap        uint64
	nextStateSnapID int

	stopCh   chan struct{}
	stopOnce sync.Once
	closed   atomic.Bool
}

func toTronAddr(a tron.Address) state.TronAddr { return state.TronAddr(a) }
func toPubAddr(a state.TronAddr) tron.Address  { return tron.Address(a) }

func (c *Chain) clockMs() int64 {
	return c.baseMs.Load() + (time.Now().UnixMilli() - c.startRealMs) + c.offsetMs.Load()
}

// deterministicWitnessKey derives the default dev witness key.
func deterministicWitnessKey() (*pkgcrypto.PrivateKey, error) {
	sum := sha256.Sum256([]byte("gotron-devchain-witness-key-v1"))
	k, err := pkgcrypto.PrivateKeyFromBytes(sum[:])
	if err != nil {
		// Fallback: small deterministic scalar (never reached in practice).
		raw := make([]byte, 32)
		raw[31] = 1
		return pkgcrypto.PrivateKeyFromBytes(raw)
	}
	return k, nil
}

// New builds a chain from cfg (Mode "" defaults to devnet).
func New(cfg Config) (*Chain, error) {
	mode := cfg.Mode
	if mode == "" {
		mode = ModeDevnet
	}
	switch mode {
	case ModeDevnet:
		return newDevnet(cfg)
	case ModeFork:
		return newFork(cfg)
	}
	return nil, fmt.Errorf("%w: mode %q", ErrInvalidConfig, mode)
}

// NewDevnet builds a devnet chain (genesis block 0 + premine).
func NewDevnet(cfg Config) (*Chain, error) { cfg.Mode = ModeDevnet; return New(cfg) }

// NewFork builds a fork chain anchored at fetcher.ForkBlock().
func NewFork(cfg Config) (*Chain, error) { cfg.Mode = ModeFork; return New(cfg) }

func (c *Chain) resolveCommon(cfg Config) error {
	strat := cfg.MiningStrategy
	if strat == "" {
		strat = StrategyAutomine
	}
	switch strat {
	case StrategyAutomine, StrategyInterval, StrategyManual:
	default:
		return fmt.Errorf("%w: mining strategy %q", ErrInvalidConfig, strat)
	}
	c.strat = strat
	interval := cfg.BlockInterval
	if interval <= 0 {
		interval = 3 * time.Second
	}
	c.blockIntervalMs = interval.Milliseconds()
	if c.blockIntervalMs <= 0 {
		c.blockIntervalMs = 3000
	}
	c.solidLag = cfg.SolidLag
	if cfg.WitnessKey != nil {
		c.witnessKey = cfg.WitnessKey
	} else {
		k, err := deterministicWitnessKey()
		if err != nil {
			return err
		}
		c.witnessKey = k
	}
	c.witness = c.witnessKey.Address()
	if cfg.Bus != nil {
		c.bus = cfg.Bus
	} else {
		c.bus = eventbus.New(eventbus.Config{})
		c.busOwn = true
	}
	c.byNum = map[uint64]*core.Block{}
	c.byID = map[tron.BlockID]uint64{}
	c.txs = map[tron.TxID]*core.Transaction{}
	c.infos = map[tron.TxID]*core.TransactionInfo{}
	c.mempoolID = map[tron.TxID]struct{}{}
	c.local = map[*core.Transaction]struct{}{}
	c.snaps = map[uint64]*chainSnapshot{}
	c.nextSnap = 1
	c.stopCh = make(chan struct{})
	c.startRealMs = time.Now().UnixMilli()
	return nil
}

func (c *Chain) newProcessor(cfg Config) {
	if cfg.Processor != nil {
		c.proc = cfg.Processor
		return
	}
	c.proc = actuator.NewProcessor(c.db, actuator.Config{
		SkipRefBlockCheck: cfg.SkipRefBlockCheck,
		NowMs:             c.clockMs,
	})
}

func (c *Chain) energyFeeSeed(cfg Config, def int64) int64 {
	if cfg.EnergyFee > 0 {
		return cfg.EnergyFee
	}
	return def
}

func (c *Chain) applyPremine(premine map[tron.Address]tron.SUN) {
	for addr, amt := range premine {
		if !c.db.Exist(toTronAddr(addr)) {
			c.db.CreateAccount(toTronAddr(addr))
		}
		c.db.SetBalance(toTronAddr(addr), int64(amt))
	}
}

func (c *Chain) signHeader(raw *core.BlockHeaderRaw) ([]byte, tron.BlockID, error) {
	bts, err := proto.Marshal(raw)
	if err != nil {
		return nil, tron.BlockID{}, err
	}
	h := sha256.Sum256(bts)
	sig, err := pkgcrypto.Sign(tron.Hash(h), c.witnessKey)
	if err != nil {
		return nil, tron.BlockID{}, err
	}
	return sig[:], tron.NewBlockID(uint64(raw.Number), h), nil
}

func newDevnet(cfg Config) (*Chain, error) {
	c := &Chain{cfg: ModeDevnet}
	if err := c.resolveCommon(cfg); err != nil {
		return nil, err
	}
	genesisTs := cfg.GenesisTimestampMs
	if genesisTs == 0 {
		genesisTs = c.startRealMs
	}
	if cfg.State != nil {
		c.db = cfg.State
		if ts := c.db.BlockTimestamp(); ts != 0 {
			genesisTs = ts
		}
	} else {
		c.db = state.NewMem(state.Options{
			ChainParameters:    cfg.ChainParameters,
			BlockTimestampMs:   genesisTs,
			GenesisTimestampMs: genesisTs,
			BlockNumber:        0,
			Coinbase:           toTronAddr(c.witness),
			EnergyFee:          c.energyFeeSeed(cfg, 100),
		})
	}
	if c.db == nil {
		return nil, fmt.Errorf("%w: nil state", ErrInvalidConfig)
	}
	c.baseMs.Store(genesisTs)
	c.persist = c.db.Persistent()
	c.newProcessor(cfg)
	stored, err := c.load(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.State != nil {
		for k, v := range cfg.ChainParameters {
			c.db.SetChainParameter(k, v)
		}
	}
	if !stored {
		c.applyPremine(cfg.Premine)
	}
	// On a stored chain a new witness key signs from here on; registering
	// it is committed with its first block.
	if !c.db.Exist(toTronAddr(c.witness)) {
		c.db.CreateAccount(toTronAddr(c.witness))
	}
	c.db.RegisterWitness(toTronAddr(c.witness), 0)
	if stored {
		c.maybeStartTicker(cfg)
		return c, nil
	}

	// java-tron's calcMerkleRoot returns the zero hash for an empty
	// transaction list; genesis has none.
	root, err := follower.TxTrieRoot(nil)
	if err != nil {
		return nil, err
	}
	raw := &core.BlockHeaderRaw{
		Timestamp:      genesisTs,
		TxTrieRoot:     root[:],
		ParentHash:     make([]byte, 32),
		Number:         0,
		WitnessId:      0,
		WitnessAddress: c.witness.Bytes(),
		Version:        1,
	}
	sig, id, err := c.signHeader(raw)
	if err != nil {
		return nil, err
	}
	block := &core.Block{
		Transactions: nil,
		BlockHeader:  &core.BlockHeader{RawData: raw, WitnessSignature: sig},
	}
	c.byNum[0] = block
	c.byID[id] = 0
	c.genesisID = id
	c.headNum = 0
	c.headID = id
	c.headTs = genesisTs
	c.solid = 0
	c.db.SetBlockContext(0, genesisTs, toTronAddr(c.witness), state.Hash(id))
	records, err := c.blockRecords(0, block, nil)
	if err != nil {
		return nil, err
	}
	records = append(records, state.Record{Key: keyVersion, Value: u64(formatVersion)})
	if err := c.commitLocked(0, 0, id, records...); err != nil {
		return nil, err
	}
	c.proc.RegisterRefBlock(id)
	c.maybeStartTicker(cfg)
	return c, nil
}

func newFork(cfg Config) (*Chain, error) {
	if cfg.Fetcher == nil {
		return nil, fmt.Errorf("%w: fork mode requires Config.Fetcher", ErrInvalidConfig)
	}
	c := &Chain{cfg: ModeFork}
	if err := c.resolveCommon(cfg); err != nil {
		return nil, err
	}
	fb := cfg.Fetcher.ForkBlock()
	gen := cfg.Fetcher.Genesis()
	if cfg.State != nil {
		c.db = cfg.State
	} else {
		c.db = state.NewForkDB(cfg.Fetcher, state.Options{
			ChainParameters:    cfg.ChainParameters,
			BlockNumber:        fb.Number,
			BlockTimestampMs:   fb.Timestamp,
			GenesisTimestampMs: gen.Timestamp,
			Coinbase:           state.TronAddr(fb.WitnessAddress),
			BlockID:            state.Hash(fb.ID),
			GenesisID:          state.Hash(gen.ID),
			EnergyFee:          c.energyFeeSeed(cfg, 0),
		})
	}
	if c.db == nil {
		return nil, fmt.Errorf("%w: nil state", ErrInvalidConfig)
	}
	c.baseMs.Store(fb.Timestamp)
	c.newProcessor(cfg)
	if cfg.State != nil {
		for k, v := range cfg.ChainParameters {
			c.db.SetChainParameter(k, v)
		}
	}
	if len(cfg.Premine) > 0 {
		c.applyPremine(cfg.Premine)
	}
	// Anchor block: header fields from the pinned upstream header; the
	// remote witness signature is not exposed by forkfetch, so it stays
	// empty, but the stored BlockID is exactly the upstream ID (the
	// TAPOS anchor for transactions built against the forked node).
	raw := &core.BlockHeaderRaw{
		Timestamp:      fb.Timestamp,
		TxTrieRoot:     append([]byte(nil), fb.TxTrieRoot[:]...),
		ParentHash:     append([]byte(nil), fb.ParentID[:]...),
		Number:         int64(fb.Number),
		WitnessId:      0,
		WitnessAddress: append([]byte(nil), fb.WitnessAddress[:]...),
		Version:        fb.Version,
	}
	block := &core.Block{BlockHeader: &core.BlockHeader{RawData: raw}}
	anchorID := tron.BlockID(fb.ID)
	c.byNum[fb.Number] = block
	c.byID[anchorID] = fb.Number
	c.headNum = fb.Number
	c.headID = anchorID
	c.headTs = fb.Timestamp
	c.solid = fb.Number
	c.proc.RegisterRefBlock(anchorID)
	c.maybeStartTicker(cfg)
	return c, nil
}

func (c *Chain) maybeStartTicker(cfg Config) {
	if c.strat != StrategyInterval {
		return
	}
	interval := cfg.BlockInterval
	if interval <= 0 {
		interval = 3 * time.Second
	}
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-c.stopCh:
				return
			case <-t.C:
				c.mu.Lock()
				if len(c.mempool) > 0 && !c.closed.Load() {
					_, _, _ = c.mineBlockLocked(c.tsForNextLocked(0), nil, false)
				}
				c.mu.Unlock()
			}
		}
	}()
}

// Close stops the interval miner goroutine. It does not close an
// externally injected StateDB or EventBus. Idempotent.
func (c *Chain) Close() {
	c.stopOnce.Do(func() {
		c.closed.Store(true)
		close(c.stopCh)
	})
}

// Stop is an alias for Close.
func (c *Chain) Stop() { c.Close() }

// --- accessors ---

func (c *Chain) Mode() Mode                     { return c.cfg }
func (c *Chain) Bus() *eventbus.Bus             { return c.bus }
func (c *Chain) Processor() *actuator.Processor { return c.proc }
func (c *Chain) WitnessAddress() tron.Address   { return c.witness }
func (c *Chain) ClockMs() int64                 { return c.clockMs() }

// GenesisID is devnet block 0's ID (zero in fork mode).
func (c *Chain) GenesisID() tron.BlockID { return c.genesisID }

// MiningStrategy returns the current strategy (SetAutomine changes it).
func (c *Chain) MiningStrategy() MiningStrategy {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.strat
}

// TimeOffsetMs is the total added by IncreaseTime.
func (c *Chain) TimeOffsetMs() int64 { return c.offsetMs.Load() }
func (c *Chain) MempoolSize() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.mempool)
}

// State returns the raw StateDB. WARNING: the StateDB is not safe for
// concurrent use; callers must synchronize with mining themselves or
// use the chain's locked SimulateCall/queries instead.
func (c *Chain) State() *state.StateDB { return c.db }

func (c *Chain) Head() (uint64, tron.BlockID) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.headNumLocked(), c.headID
}

func (c *Chain) headNumLocked() uint64 { return c.headNum }

// --- queries (read lock; proto clones) ---

func cloneBlock(b *core.Block) *core.Block {
	if b == nil {
		return nil
	}
	if v, ok := proto.Clone(b).(*core.Block); ok {
		return v
	}
	return b
}

func (c *Chain) NowBlock() *core.Block {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneBlock(c.byNum[c.headNumLocked()])
}

func (c *Chain) SolidBlock() *core.Block {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneBlock(c.byNum[c.solid])
}

func (c *Chain) SolidHeight() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.solid
}

func (c *Chain) BlockByNum(num uint64) (*core.Block, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	b, ok := c.byNum[num]
	if !ok {
		return nil, fmt.Errorf("%w: %d", ErrBlockNotFound, num)
	}
	return cloneBlock(b), nil
}

func (c *Chain) BlockByID(id tron.BlockID) (*core.Block, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	n, ok := c.byID[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrBlockNotFound, id.Hex())
	}
	return cloneBlock(c.byNum[n]), nil
}

func (c *Chain) TransactionByID(id tron.TxID) (*core.Transaction, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	tx, ok := c.txs[id]
	if !ok {
		return nil, false
	}
	if v, ok2 := proto.Clone(tx).(*core.Transaction); ok2 {
		return v, true
	}
	return tx, true
}

func (c *Chain) TransactionInfoByID(id tron.TxID) (*core.TransactionInfo, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	info, ok := c.infos[id]
	if !ok {
		return nil, false
	}
	if v, ok2 := proto.Clone(info).(*core.TransactionInfo); ok2 {
		return v, true
	}
	return info, true
}

// WaitForSolid blocks until the solid height reaches the head (with
// SolidLag 0 that is immediately after any mine) or ctx is done.
func (c *Chain) WaitForSolid(ctx context.Context) error {
	for {
		c.mu.RLock()
		done := c.solid >= c.headNumLocked()
		c.mu.RUnlock()
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// --- transaction building ---

// TxBuildOpts controls BuildUnsignedTx.
type TxBuildOpts struct {
	Owner        tron.Address // zero => extracted from the contract message
	PermissionID int32
	FeeLimit     int64
	Memo         string
	Data         []byte // overrides Memo when non-nil
	ExpirationMs int64  // 0 => clock + 60s
	TimestampMs  int64  // 0 => clock
}

// BuildUnsignedTx packs a contract into an unsigned transaction with
// TAPOS reference to the current head, expiration (default +60s),
// fee_limit, permission_id and memo set. Sign it with crypto.Sign
// over the returned TxID.
func (c *Chain) BuildUnsignedTx(contractType core.Transaction_Contract_ContractType, msg proto.Message, opts TxBuildOpts) (*core.Transaction, tron.TxID, error) {
	owner := opts.Owner
	if owner.IsZero() {
		o, err := actuator.OwnerOfMessage(msg)
		if err != nil {
			return nil, tron.TxID{}, err
		}
		owner = o
	}
	_ = owner
	anyMsg, err := anypb.New(msg)
	if err != nil {
		return nil, tron.TxID{}, err
	}
	c.mu.RLock()
	headID := c.headID
	nowMs := c.clockMs()
	c.mu.RUnlock()
	exp := opts.ExpirationMs
	if exp == 0 {
		exp = nowMs + 60_000
	}
	ts := opts.TimestampMs
	if ts == 0 {
		ts = nowMs
	}
	data := opts.Data
	if data == nil && opts.Memo != "" {
		data = []byte(opts.Memo)
	}
	raw := &core.TransactionRaw{
		Contract: []*core.Transaction_Contract{{
			Type: contractType, Parameter: anyMsg, PermissionId: opts.PermissionID,
		}},
		FeeLimit:   opts.FeeLimit,
		Expiration: exp,
		Timestamp:  ts,
		Data:       data,
	}
	tx := &core.Transaction{RawData: raw}
	actuator.SetReference(tx, headID)
	return tx, actuator.TxIDOf(tx), nil
}

// --- simulate (write lock: execution mutates then reverts) ---

func (c *Chain) SimulateCall(req actuator.CallRequest) ([]byte, int64, []*core.TransactionInfo_Log, error, core.Transaction_ResultContractResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.proc.SimulateCall(req)
}

func (c *Chain) EstimateEnergy(req actuator.CallRequest) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.proc.EstimateEnergy(req)
}

// --- admin ---

// Snapshot captures StateDB + chain history (blocks, txs, infos,
// mempool, time offset, proposals). The returned id is consumed by
// Revert (reverting drops that snapshot and later ones, mirroring
// StateDB checkpoints). A persistent chain cannot be reverted.
func (c *Chain) Snapshot() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	id := c.nextSnap
	c.nextSnap++
	stateID := c.db.AdminSnapshot()
	c.snaps[id] = &chainSnapshot{
		stateID:   stateID,
		headNum:   c.headNumLocked(),
		headID:    c.headID,
		headTs:    c.headTs,
		solidNum:  c.solid,
		byNum:     copyBlocks(c.byNum),
		byID:      copyByID(c.byID),
		txs:       copyTxs(c.txs),
		infos:     copyInfos(c.infos),
		mempool:   append([]*core.Transaction(nil), c.mempool...),
		local:     maps.Clone(c.local),
		baseMs:    c.baseMs.Load(),
		offsetMs:  c.offsetMs.Load(),
		proposals: c.proc.SnapshotProposals(),
	}
	return id
}

func copyBlocks(m map[uint64]*core.Block) map[uint64]*core.Block {
	out := make(map[uint64]*core.Block, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
func copyByID(m map[tron.BlockID]uint64) map[tron.BlockID]uint64 {
	out := make(map[tron.BlockID]uint64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
func copyTxs(m map[tron.TxID]*core.Transaction) map[tron.TxID]*core.Transaction {
	out := make(map[tron.TxID]*core.Transaction, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
func copyInfos(m map[tron.TxID]*core.TransactionInfo) map[tron.TxID]*core.TransactionInfo {
	out := make(map[tron.TxID]*core.TransactionInfo, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// Revert rolls back state and chain to a Snapshot.
func (c *Chain) Revert(id uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.persist {
		return fmt.Errorf("%w: committed blocks cannot be reverted", ErrInvalidConfig)
	}
	snap, ok := c.snaps[id]
	if !ok {
		return fmt.Errorf("%w: %d", ErrSnapshotNotFound, id)
	}
	c.db.AdminRevert(snap.stateID)
	c.db.ClearError()
	c.byNum = snap.byNum
	c.byID = snap.byID
	c.headNum = snap.headNum
	c.headID = snap.headID
	c.headTs = snap.headTs
	c.solid = snap.solidNum
	c.txs = snap.txs
	c.infos = snap.infos
	c.mempool = snap.mempool
	c.mempoolID = map[tron.TxID]struct{}{}
	for _, tx := range c.mempool {
		c.mempoolID[actuator.TxIDOf(tx)] = struct{}{}
	}
	c.local = snap.local
	// As anvil does, a revert drops a pending timestamp.
	c.nextTs = 0
	c.baseMs.Store(snap.baseMs)
	c.offsetMs.Store(snap.offsetMs)
	c.proc.RestoreProposals(snap.proposals)
	ids := make([]tron.BlockID, 0, len(c.byID))
	for bid := range c.byID {
		ids = append(ids, bid)
	}
	c.proc.ResetRefBlocks(ids)
	for sid := range c.snaps {
		if sid >= id {
			delete(c.snaps, sid)
		}
	}
	return nil
}

// Mine produces n blocks (empty mempool tails included), each at
// headTs+step where step is timestampDeltaMs (or BlockInterval when
// <=0), never behind the chain clock. Returns the last block.
func (c *Chain) Mine(blocks uint64, timestampDeltaMs int64) (*core.Block, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if blocks == 0 {
		blocks = 1
	}
	var last *core.Block
	for i := uint64(0); i < blocks; i++ {
		b, _, err := c.mineBlockLocked(c.tsForNextLocked(timestampDeltaMs), nil, false)
		if err != nil {
			return nil, err
		}
		last = b
	}
	return cloneBlock(last), nil
}

// SetAccountBalance sets an account's TRX balance (creating the
// account with default permissions when absent).
func (c *Chain) SetAccountBalance(addr tron.Address, sun tron.SUN) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if sun < 0 {
		return fmt.Errorf("%w: negative balance %d", ErrInvalidConfig, int64(sun))
	}
	if c.fatal != nil {
		return c.fatal
	}
	if !c.db.Exist(toTronAddr(addr)) {
		c.db.CreateAccount(toTronAddr(addr))
	}
	c.db.SetBalance(toTronAddr(addr), int64(sun))
	if err := c.db.Error(); err != nil {
		c.db.ClearError()
		return err
	}
	return c.commitAdminLocked()
}

// IncreaseTime advances the chain clock offset and returns the new
// clock time in ms. Subsequent blocks (and their BeginTx timestamps)
// jump forward, maturing time-based rules (e.g. 14-day Stake 2.0
// unfreeze) without waiting in real time. On a persistent chain use
// TryIncreaseTime to learn whether the offset was stored.
func (c *Chain) IncreaseTime(deltaMs int64) int64 {
	now, _ := c.TryIncreaseTime(deltaMs)
	return now
}

// TryIncreaseTime is IncreaseTime reporting a failure to persist.
func (c *Chain) TryIncreaseTime(deltaMs int64) (int64, error) {
	if !c.persist {
		c.offsetMs.Add(deltaMs)
		return c.clockMs(), nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fatal != nil {
		return c.clockMs(), c.fatal
	}
	c.offsetMs.Add(deltaMs)
	err := c.commitAdminLocked()
	return c.clockMs(), err
}

// SetChainParameter sets one chain parameter (actuator fee params,
// energyFee, proposal-applied params, ...). Negative values are rejected
// (P2-1): a negative fee parameter would mint SUN on later transactions.
func (c *Chain) SetChainParameter(key string, val int64) error {
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("%w: empty parameter key", ErrInvalidConfig)
	}
	if val < 0 {
		return fmt.Errorf("%w: negative parameter %q=%d", ErrInvalidConfig, key, val)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fatal != nil {
		return c.fatal
	}
	c.db.SetChainParameter(key, val)
	if key == "energyFee" || key == "ENERGY_FEE" {
		c.db.SetEnergyFee(val)
	}
	return c.commitAdminLocked()
}

func (c *Chain) tsForNextLocked(deltaMs int64) int64 {
	if c.nextTs != 0 {
		return c.nextTs
	}
	step := deltaMs
	if step <= 0 {
		step = c.blockIntervalMs
	}
	ts := c.headTs + step
	if clock := c.clockMs(); ts < clock {
		ts = clock
	}
	if ts <= c.headTs {
		ts = c.headTs + step
	}
	return ts
}
