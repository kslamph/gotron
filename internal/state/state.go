// Package state implements tvm.StateDB over a journaled overlay with
// pluggable backing stores: MemBackend (devnet/tests), PebbleBackend
// (persistent devnet) and ForkBackend (read-through forkfetch).
//
// All mutations go through one undo journal: Snapshot records the journal
// length, RevertToSnapshot runs undo closures in reverse. Undo entries are
// only recorded while a snapshot is open, so ordinary execution does not grow
// the journal without bound. Reads materialise backend values into the
// overlay without journaling; reverting a write therefore restores the
// materialised base value (for the fork backend that is the remote value
// frozen by forkfetch's cache, never a re-fetch with different data).
//
// A StateDB is not safe for concurrent use, matching tvm.EVM: one transaction
// (and one snapshot stack) at a time.
//
// All amounts and resource math are integer-only.
package state

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"

	"github.com/kslamph/gotron/internal/tvm"
)

// TronAddr and Hash are the tvm boundary types.
type TronAddr = tvm.TronAddr

// Hash is a 32-byte word (storage key/value, tx id, block id).
type Hash = tvm.Hash

// TRXPrecision is SUN per TRX.
const TRXPrecision = 1_000_000

const (
	// UnfreezeMaxTimes is java UnfreezeBalanceV2Actuator.UNFREEZE_MAX_TIMES.
	UnfreezeMaxTimes = 32
	// MaxVotes is java MAX_VOTE_NUMBER.
	MaxVotes = 30
	// factorDecimal is the dynamic-energy fixed-point base (10000 = 100%).
	factorDecimal = 10_000
	// decreaseDivision is java DYNAMIC_ENERGY_DECREASE_DIVISION.
	decreaseDivision = 4
	// windowSizeSlots is WINDOW_SIZE_MS/BLOCK_PRODUCED_INTERVAL (24h in slots).
	windowSizeSlots = 28_800
	// blockIntervalMs is java BLOCK_PRODUCED_INTERVAL.
	blockIntervalMs = 3_000
	// frozenPeriodMs is java FROZEN_PERIOD (one day in ms).
	frozenPeriodMs = 86_400_000
)

// BlackHoleAddress is the burn address used by SELFDESTRUCT with
// beneficiary == owner (java getBlackHoleAddress account T9yD14...Wwb,
// i.e. 0x41 || 20 zero bytes).
var BlackHoleAddress = TronAddr{0: 0x41}

var (
	ErrAccountNotFound    = errors.New("state: account not found")
	ErrInvalidAmount      = errors.New("state: invalid amount")
	ErrInvalidResource    = errors.New("state: invalid resource type")
	ErrInsufficient       = errors.New("state: insufficient balance")
	ErrNoFrozen           = errors.New("state: no frozen balance")
	ErrUnfreezeLimit      = errors.New("state: unfreeze times over limit")
	ErrReceiverNotFound   = errors.New("state: receiver not found")
	ErrReceiverIsContract = errors.New("state: receiver is a contract")
	ErrDelegationNotFound = errors.New("state: delegation not found")
	ErrWitnessNotFound    = errors.New("state: witness not found")
	ErrInsufficientPower  = errors.New("state: insufficient tron power")
	ErrOverflow           = errors.New("state: arithmetic overflow")
	ErrClosed             = errors.New("state: closed")
	ErrInvalidSnapshot    = errors.New("state: invalid snapshot")
)

// ---------- records (gob-friendly: exported fields) ----------

type frozenRecord struct {
	Balance    int64
	ExpireTime int64
}

type unfreezeV2Record struct {
	Type       int32 // 0 bandwidth, 1 energy, 2 tron power
	Amount     int64
	ExpireTime int64
}

type voteRecord struct {
	Witness TronAddr
	Count   int64
}

type permKeyRecord struct {
	Address TronAddr
	Weight  int64
}

type permissionRecord struct {
	Type       int32
	ID         int32
	Name       string
	Threshold  int64
	ParentID   int32
	Operations []byte
	Keys       []permKeyRecord
}

func (p *permissionRecord) clone() *permissionRecord {
	if p == nil {
		return nil
	}
	c := *p
	c.Operations = append([]byte(nil), p.Operations...)
	c.Keys = append([]permKeyRecord(nil), p.Keys...)
	return &c
}

type accountRecord struct {
	Deleted           bool
	Type              int32 // pb core.AccountType
	Name              []byte
	AccountID         []byte
	Balance           int64
	TokenBalances     map[int64]int64
	AssetV1           map[string]int64
	FrozenV1BW        []frozenRecord
	FrozenV1Energy    frozenRecord
	DelegatedV1BW     int64
	DelegatedV1Energy int64
	AcquiredV1BW      int64
	AcquiredV1Energy  int64
	FrozenV2          [3]int64
	DelegatedV2BW     int64
	DelegatedV2Energy int64
	AcquiredV2BW      int64
	AcquiredV2Energy  int64
	UnfrozenV2        []unfreezeV2Record
	TronPowerV1       frozenRecord
	OldTronPower      int64
	Votes             []voteRecord
	Allowance         int64
	LatestWithdraw    int64
	CreateTime        int64
	LatestOperation   int64
	IsWitness         bool
	IsCommittee       bool
	AssetIssuedName   []byte
	AssetIssuedID     []byte
	FrozenSupply      []frozenRecord // unreleased TRC-10 issuer tranches
	FreeNetUsage      int64
	// Latest consume times are stored as slot numbers, as in the proto.
	NetUsage              int64
	LatestConsumeSlot     int64
	LatestFreeSlot        int64
	NetWindowSize         int64
	NetWindowOptimized    bool
	EnergyUsage           int64
	LatestConsumeEnergy   int64
	EnergyWindowSize      int64
	EnergyWindowOptimized bool
	OwnerPermission       *permissionRecord
	WitnessPermission     *permissionRecord
	ActivePermissions     []permissionRecord
}

func (a *accountRecord) clone() *accountRecord {
	if a == nil {
		return nil
	}
	c := *a
	c.Name = append([]byte(nil), a.Name...)
	c.AccountID = append([]byte(nil), a.AccountID...)
	c.AssetIssuedName = append([]byte(nil), a.AssetIssuedName...)
	c.AssetIssuedID = append([]byte(nil), a.AssetIssuedID...)
	if a.TokenBalances != nil {
		c.TokenBalances = make(map[int64]int64, len(a.TokenBalances))
		for k, v := range a.TokenBalances {
			c.TokenBalances[k] = v
		}
	}
	if a.AssetV1 != nil {
		c.AssetV1 = make(map[string]int64, len(a.AssetV1))
		for k, v := range a.AssetV1 {
			c.AssetV1[k] = v
		}
	}
	c.FrozenV1BW = append([]frozenRecord(nil), a.FrozenV1BW...)
	c.FrozenSupply = append([]frozenRecord(nil), a.FrozenSupply...)
	c.UnfrozenV2 = append([]unfreezeV2Record(nil), a.UnfrozenV2...)
	c.Votes = append([]voteRecord(nil), a.Votes...)
	c.OwnerPermission = a.OwnerPermission.clone()
	c.WitnessPermission = a.WitnessPermission.clone()
	if a.ActivePermissions != nil {
		c.ActivePermissions = make([]permissionRecord, len(a.ActivePermissions))
		for i := range a.ActivePermissions {
			c.ActivePermissions[i] = *a.ActivePermissions[i].clone()
		}
	}
	return &c
}

type contractRecord struct {
	Deleted                    bool
	Origin                     TronAddr
	HasOrigin                  bool
	TrxHash                    Hash
	HasTrxHash                 bool
	Version                    int
	ConsumeUserResourcePercent int64
	OriginEnergyLimit          int64
	CallValue                  int64
	Name                       string
	CreationCode               []byte
	Code                       []byte
	CodeHash                   Hash
	HasCodeHash                bool
	ABIRaw                     []byte
	ABICleared                 bool // ClearABIContract ran: the contract has an empty ABI
	EnergyUsage                int64
	EnergyFactorPenalty        int64
	UpdateCycle                int64
	CreatedLocally             bool
}

func (c *contractRecord) clone() *contractRecord {
	if c == nil {
		return nil
	}
	x := *c
	x.CreationCode = append([]byte(nil), c.CreationCode...)
	x.Code = append([]byte(nil), c.Code...)
	x.ABIRaw = append([]byte(nil), c.ABIRaw...)
	return &x
}

// AssetIssue is a TRC-10 definition (mirrors pb AssetIssueContract).
type AssetIssue struct {
	ID                      int64
	Owner                   TronAddr
	Name                    []byte
	Abbr                    []byte
	TotalSupply             int64
	FrozenSupply            []FrozenSupply
	TrxNum                  int32
	Precision               int32
	Num                     int32
	StartTime               int64
	EndTime                 int64
	Order                   int64
	VoteScore               int32
	Description             []byte
	Url                     []byte
	FreeAssetNetLimit       int64
	PublicFreeAssetNetLimit int64
	PublicFreeNetUsage      int64
	PublicLatestFreeNetTime int64
}

// FrozenSupply is one AssetIssueContract_FrozenSupply entry.
type FrozenSupply struct {
	FrozenAmount int64
	FrozenDays   int64
}

func (a *AssetIssue) clone() AssetIssue {
	c := *a
	c.Name = append([]byte(nil), a.Name...)
	c.Abbr = append([]byte(nil), a.Abbr...)
	c.Description = append([]byte(nil), a.Description...)
	c.Url = append([]byte(nil), a.Url...)
	c.FrozenSupply = append([]FrozenSupply(nil), a.FrozenSupply...)
	return c
}

// delegationRecord is one from->to delegation. For V2, Bandwidth/Energy are
// the unlocked part (java-tron's 0x01 key) and Locked*/Expire* the locked
// part (its 0x02 key). For V1, Bandwidth/Energy expire at Expire* and
// Locked* are unused. Records persisted without Locked* decode as unlocked.
type delegationRecord struct {
	From            TronAddr
	To              TronAddr
	Bandwidth       int64
	Energy          int64
	ExpireBandwidth int64 // ms: V1 freeze expiry, V2 lock expiry
	ExpireEnergy    int64 // ms: V1 freeze expiry, V2 lock expiry
	LockedBandwidth int64 // V2 only
	LockedEnergy    int64 // V2 only
}

type witnessRecord struct {
	IsCandidate bool
	IsCommittee bool
	VoteCount   int64
	URL         []byte
}

// WitnessRecord is the exported record for PutWitnessRecord helpers.
type WitnessRecord struct {
	Address     TronAddr
	IsCandidate bool
	IsCommittee bool
	VoteCount   int64
	URL         []byte
}

type delKey struct {
	from TronAddr
	to   TronAddr
}

type slotKey struct {
	addr TronAddr
	slot Hash
}

type storageEntry struct {
	val     Hash
	exists  bool
	deleted bool // tombstone (row removed by self-destruct in this overlay)
}

type assetEntry struct {
	issue   AssetIssue
	deleted bool
}

type globalsRecord struct {
	TotalNetWeight     int64
	TotalEnergyWeight  int64
	TotalTronPowerWgt  int64
	BlockNumber        uint64
	BlockTimestampMs   int64
	GenesisTimestampMs int64
	CurrentCycle       int64
	CycleSet           bool
	Coinbase           TronAddr
	BlockID            Hash
	GenesisID          Hash
	ChainID            uint64
	EnergyFee          int64
}

// ---------- backend ----------

// Backend is the read-through base under the journaled overlay. Implementations
// in this package: MemBackend, PebbleBackend, ForkBackend. Load methods return
// found=false (and nil error) for absent objects; any other error is recorded
// as the StateDB sticky error by the caller.
type Backend interface {
	loadAccount(TronAddr) (accountRecord, bool, error)
	loadContract(TronAddr) (contractRecord, bool, error)
	loadStorage(TronAddr, Hash) (Hash, bool, error)
	loadAsset(int64) (AssetIssue, bool, error)
	loadAccountID(key string) (TronAddr, bool, error)
	loadDelegation(from, to TronAddr, v2 bool) (delegationRecord, bool, error)
	loadWitness(TronAddr) (witnessRecord, bool, error)
	loadChainParams() (map[string]int64, error)
	loadGlobals() (globalsRecord, bool, error)
	persist(*commitPayload, uint64) error
	close() error
}

type commitPayload struct {
	accounts   map[TronAddr]*accountRecord
	contracts  map[TronAddr]*contractRecord
	storage    map[slotKey]storageEntry
	assets     map[int64]*assetEntry
	delegV1    map[delKey]delegationRecord
	delegV2    map[delKey]delegationRecord
	witnesses  map[TronAddr]*witnessRecord
	accountIDs map[string]TronAddr
	params     map[string]int64
	paramsLoad bool
	globals    globalsRecord
	records    []Record
}

// Options seeds block/chain context and chain parameters. Provided
// ChainParameters replace (not merge with) backend-loaded parameters.
type Options struct {
	ChainParameters    map[string]int64
	BlockNumber        uint64
	BlockTimestampMs   int64
	GenesisTimestampMs int64
	CurrentCycle       int64
	Coinbase           TronAddr
	BlockID            Hash
	GenesisID          Hash
	ChainID            uint64
	EnergyFee          int64
	TotalNetWeight     int64
	TotalEnergyWeight  int64
	TotalTronPowerWgt  int64
}

// ---------- StateDB ----------

type snapshot struct {
	id         int
	journalLen int
}

// StateDB is a full tvm.StateDB.
type StateDB struct {
	backend Backend
	closed  bool

	accounts   map[TronAddr]*accountRecord
	contracts  map[TronAddr]*contractRecord
	storage    map[slotKey]storageEntry
	transient  map[slotKey]Hash
	assets     map[int64]*assetEntry
	delegV1    map[delKey]delegationRecord
	delegV2    map[delKey]delegationRecord
	witnesses  map[TronAddr]*witnessRecord
	accountIDs map[string]TronAddr // lower-cased account id -> address
	params     map[string]int64
	paramsLoad bool
	globals    globalsRecord

	logs           []tvm.Log
	createdInTx    map[TronAddr]bool
	selfDestructed map[TronAddr]bool
	txID           Hash

	err      error
	journal  []func()
	snaps    []snapshot
	nextSnap int
	// txSnapKeep/txJournalKeep record the snapshot-stack depth at BeginTx.
	// The TVM only reverts snapshots on failure, so successful calls leak
	// snapshot ids; EndTx commits (drops) every snapshot taken inside the
	// transaction while retaining older snapshots (and their journal).
	txSnapKeep    int
	txJournalKeep int
	checkpoints   map[int]*checkpoint
	cpOrder       []int
	nextCP        int
}

type checkpoint struct {
	accounts       map[TronAddr]*accountRecord
	contracts      map[TronAddr]*contractRecord
	storage        map[slotKey]storageEntry
	transient      map[slotKey]Hash
	assets         map[int64]*assetEntry
	delegV1        map[delKey]delegationRecord
	delegV2        map[delKey]delegationRecord
	witnesses      map[TronAddr]*witnessRecord
	accountIDs     map[string]TronAddr
	params         map[string]int64
	paramsLoad     bool
	globals        globalsRecord
	logs           []tvm.Log
	createdInTx    map[TronAddr]bool
	selfDestructed map[TronAddr]bool
}

var _ tvm.StateDB = (*StateDB)(nil)
var _ tvm.ChainContext = (*StateDB)(nil)

// NewStateDB builds a StateDB over backend b.
func NewStateDB(b Backend, opts Options) (*StateDB, error) {
	if b == nil {
		return nil, errors.New("state: nil backend")
	}
	s := &StateDB{
		backend:        b,
		accounts:       map[TronAddr]*accountRecord{},
		contracts:      map[TronAddr]*contractRecord{},
		storage:        map[slotKey]storageEntry{},
		transient:      map[slotKey]Hash{},
		assets:         map[int64]*assetEntry{},
		delegV1:        map[delKey]delegationRecord{},
		delegV2:        map[delKey]delegationRecord{},
		witnesses:      map[TronAddr]*witnessRecord{},
		accountIDs:     map[string]TronAddr{},
		createdInTx:    map[TronAddr]bool{},
		selfDestructed: map[TronAddr]bool{},
		nextSnap:       1,
	}
	g := globalsRecord{
		BlockNumber:        opts.BlockNumber,
		BlockTimestampMs:   opts.BlockTimestampMs,
		GenesisTimestampMs: opts.GenesisTimestampMs,
		Coinbase:           opts.Coinbase,
		BlockID:            opts.BlockID,
		GenesisID:          opts.GenesisID,
		ChainID:            opts.ChainID,
		EnergyFee:          opts.EnergyFee,
		TotalNetWeight:     opts.TotalNetWeight,
		TotalEnergyWeight:  opts.TotalEnergyWeight,
		TotalTronPowerWgt:  opts.TotalTronPowerWgt,
	}
	if opts.CurrentCycle != 0 {
		g.CurrentCycle = opts.CurrentCycle
		g.CycleSet = true
	}
	// A persisted base (Pebble reopen) supplies globals/params when the
	// caller did not seed them.
	pg, ok, err := b.loadGlobals()
	if err != nil {
		return nil, err
	}
	if ok {
		s.globals = pg
		applyOpts(&s.globals, g, opts)
	} else {
		s.globals = g
	}
	if opts.ChainParameters != nil {
		s.params = cloneParams(opts.ChainParameters)
		s.paramsLoad = true
	}
	return s, nil
}

func applyOpts(dst *globalsRecord, o globalsRecord, raw Options) {
	if raw.BlockNumber != 0 {
		dst.BlockNumber = o.BlockNumber
	}
	if raw.BlockTimestampMs != 0 {
		dst.BlockTimestampMs = o.BlockTimestampMs
	}
	if raw.GenesisTimestampMs != 0 {
		dst.GenesisTimestampMs = o.GenesisTimestampMs
	}
	if raw.CurrentCycle != 0 {
		dst.CurrentCycle = o.CurrentCycle
		dst.CycleSet = true
	}
	if raw.Coinbase != (TronAddr{}) {
		dst.Coinbase = o.Coinbase
	}
	if raw.BlockID != (Hash{}) {
		dst.BlockID = o.BlockID
	}
	if raw.GenesisID != (Hash{}) {
		dst.GenesisID = o.GenesisID
	}
	if raw.ChainID != 0 {
		dst.ChainID = o.ChainID
	}
	if raw.EnergyFee != 0 {
		dst.EnergyFee = o.EnergyFee
	}
	if raw.TotalNetWeight != 0 {
		dst.TotalNetWeight = o.TotalNetWeight
	}
	if raw.TotalEnergyWeight != 0 {
		dst.TotalEnergyWeight = o.TotalEnergyWeight
	}
	if raw.TotalTronPowerWgt != 0 {
		dst.TotalTronPowerWgt = o.TotalTronPowerWgt
	}
}

func cloneParams(m map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (s *StateDB) setErr(err error) {
	if s.err == nil && err != nil {
		s.err = err
	}
}

// Error returns the first sticky backend failure, if any.
func (s *StateDB) Error() error { return s.err }

// ClearError resets the sticky error (also done by BeginTx/EndTx).
func (s *StateDB) ClearError() { s.err = nil }

// Close closes the backend. It is idempotent.
func (s *StateDB) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	if s.backend == nil {
		return nil
	}
	return s.backend.close()
}

// ---------- journal ----------

func (s *StateDB) pushUndo(fn func()) {
	if len(s.snaps) == 0 {
		return
	}
	s.journal = append(s.journal, fn)
}

// Snapshot returns an id for RevertToSnapshot.
func (s *StateDB) Snapshot() int {
	id := s.nextSnap
	s.nextSnap++
	s.snaps = append(s.snaps, snapshot{id: id, journalLen: len(s.journal)})
	return id
}

// RevertToSnapshot undoes every journaled mutation since the snapshot and
// discards that snapshot (and any taken after it). Reverting an unknown id
// records a sticky error and otherwise does nothing.
func (s *StateDB) RevertToSnapshot(id int) {
	idx := -1
	for i := range s.snaps {
		if s.snaps[i].id == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		s.setErr(fmt.Errorf("%w: %d", ErrInvalidSnapshot, id))
		return
	}
	target := s.snaps[idx].journalLen
	for i := len(s.journal) - 1; i >= target; i-- {
		s.journal[i]()
	}
	s.journal = s.journal[:target]
	s.snaps = s.snaps[:idx]
}

// ---------- tx lifecycle ----------

// BeginTx starts a transaction: transient storage, created-in-tx marks,
// self-destruct marks, per-tx logs and the sticky error are reset. Logs of
// the previous transaction must be harvested (Logs) before BeginTx.
func (s *StateDB) BeginTx(txID Hash, blockTimestampMs int64) {
	s.txID = txID
	if blockTimestampMs != 0 {
		s.globals.BlockTimestampMs = blockTimestampMs
	}
	s.transient = map[slotKey]Hash{}
	s.createdInTx = map[TronAddr]bool{}
	s.selfDestructed = map[TronAddr]bool{}
	s.logs = nil
	s.err = nil
	s.txSnapKeep = len(s.snaps)
	s.txJournalKeep = len(s.journal)
}

// EndTx ends a transaction: transient storage and per-tx marks are reset
// and the sticky error cleared. Logs are retained for receipt harvesting
// until the next BeginTx. Snapshots taken inside the transaction (including
// the TVM's successful-call snapshots, which are never reverted) are
// committed/dropped; snapshots that predate BeginTx are retained together
// with their journal so a later RevertToSnapshot still works. Taking a plain
// Snapshot inside a transaction and reverting it after EndTx is therefore
// not supported — use AdminSnapshot for cross-transaction checkpoints.
func (s *StateDB) EndTx() {
	s.transient = map[slotKey]Hash{}
	s.createdInTx = map[TronAddr]bool{}
	s.selfDestructed = map[TronAddr]bool{}
	s.txID = Hash{}
	s.err = nil
	if len(s.snaps) > s.txSnapKeep {
		s.snaps = s.snaps[:s.txSnapKeep]
	}
	if s.txSnapKeep == 0 {
		s.journal = s.journal[:0]
		s.txJournalKeep = 0
	}
}

// AdminSnapshot captures a deep-copy checkpoint independent of the
// transaction journal (for evm_snapshot/evm_revert across blocks in
// devnet/fork mode). The returned id is in the checkpoint id space.
func (s *StateDB) AdminSnapshot() int {
	if s.checkpoints == nil {
		s.checkpoints = map[int]*checkpoint{}
	}
	s.nextCP++
	id := s.nextCP
	s.checkpoints[id] = s.captureCheckpoint()
	s.cpOrder = append(s.cpOrder, id)
	return id
}

func (s *StateDB) captureCheckpoint() *checkpoint {
	cp := &checkpoint{
		accounts:       map[TronAddr]*accountRecord{},
		contracts:      map[TronAddr]*contractRecord{},
		storage:        map[slotKey]storageEntry{},
		transient:      map[slotKey]Hash{},
		assets:         map[int64]*assetEntry{},
		delegV1:        map[delKey]delegationRecord{},
		delegV2:        map[delKey]delegationRecord{},
		witnesses:      map[TronAddr]*witnessRecord{},
		accountIDs:     maps.Clone(s.accountIDs),
		paramsLoad:     s.paramsLoad,
		globals:        s.globals,
		createdInTx:    map[TronAddr]bool{},
		selfDestructed: map[TronAddr]bool{},
	}
	for k, v := range s.accounts {
		cp.accounts[k] = v.clone()
	}
	for k, v := range s.contracts {
		cp.contracts[k] = v.clone()
	}
	for k, v := range s.storage {
		cp.storage[k] = v
	}
	for k, v := range s.transient {
		cp.transient[k] = v
	}
	for k, v := range s.assets {
		e := *v
		e.issue = v.issue.clone()
		cp.assets[k] = &e
	}
	for k, v := range s.delegV1 {
		cp.delegV1[k] = v
	}
	for k, v := range s.delegV2 {
		cp.delegV2[k] = v
	}
	for k, v := range s.witnesses {
		w := *v
		w.URL = append([]byte(nil), v.URL...)
		cp.witnesses[k] = &w
	}
	if s.paramsLoad {
		cp.params = cloneParams(s.params)
	}
	for i, l := range s.logs {
		cp.logs = append(cp.logs, tvm.Log{Address: l.Address, Topics: append([]Hash(nil), l.Topics...), Data: append([]byte(nil), l.Data...)})
		_ = i
	}
	for k, v := range s.createdInTx {
		cp.createdInTx[k] = v
	}
	for k, v := range s.selfDestructed {
		cp.selfDestructed[k] = v
	}
	return cp
}

func (s *StateDB) restoreCheckpoint(cp *checkpoint) {
	// Deep-clone again so the stored checkpoint stays pristine if reused.
	live := (&StateDB{accounts: cp.accounts, contracts: cp.contracts, storage: cp.storage, transient: cp.transient, assets: cp.assets, delegV1: cp.delegV1, delegV2: cp.delegV2, witnesses: cp.witnesses, accountIDs: cp.accountIDs, params: cp.params, paramsLoad: cp.paramsLoad, globals: cp.globals, logs: cp.logs, createdInTx: cp.createdInTx, selfDestructed: cp.selfDestructed}).captureCheckpoint()
	s.accounts = live.accounts
	s.contracts = live.contracts
	s.storage = live.storage
	s.transient = live.transient
	s.assets = live.assets
	s.delegV1 = live.delegV1
	s.delegV2 = live.delegV2
	s.witnesses = live.witnesses
	s.accountIDs = live.accountIDs
	s.params = live.params
	s.paramsLoad = live.paramsLoad
	s.globals = live.globals
	s.logs = live.logs
	s.createdInTx = live.createdInTx
	s.selfDestructed = live.selfDestructed
	s.journal = s.journal[:0]
	s.snaps = s.snaps[:0]
	s.txSnapKeep = 0
	s.txJournalKeep = 0
}

// AdminRevert restores a checkpoint and discards it and later checkpoints.
// Unknown ids record a sticky error.
func (s *StateDB) AdminRevert(id int) {
	cp, ok := s.checkpoints[id]
	if !ok {
		s.setErr(fmt.Errorf("%w: checkpoint %d", ErrInvalidSnapshot, id))
		return
	}
	s.restoreCheckpoint(cp)
	// drop this and later checkpoints
	keep := s.cpOrder[:0]
	for _, cid := range s.cpOrder {
		if cid < id {
			keep = append(keep, cid)
		} else {
			delete(s.checkpoints, cid)
		}
	}
	s.cpOrder = keep
}

// AdminRelease discards one checkpoint without restoring it.
func (s *StateDB) AdminRelease(id int) {
	if s.checkpoints == nil {
		return
	}
	delete(s.checkpoints, id)
	out := s.cpOrder[:0]
	for _, cid := range s.cpOrder {
		if cid != id {
			out = append(out, cid)
		}
	}
	s.cpOrder = out
}

// TxID returns the current transaction id set by BeginTx/Create.
func (s *StateDB) TxID() Hash { return s.txID }

// ---------- globals / chain context ----------

func (s *StateDB) mutateGlobals(fn func(*globalsRecord)) {
	old := s.globals
	work := old
	fn(&work)
	s.pushUndo(func() { s.globals = old })
	s.globals = work
}

// SetBlockContext sets height/timestamp/coinbase/block id (journaled).
func (s *StateDB) SetBlockContext(number uint64, timestampMs int64, coinbase TronAddr, blockID Hash) {
	s.mutateGlobals(func(g *globalsRecord) {
		g.BlockNumber = number
		g.BlockTimestampMs = timestampMs
		g.Coinbase = coinbase
		g.BlockID = blockID
	})
}

// SetBlockTimestamp sets the current block timestamp in ms (journaled).
func (s *StateDB) SetBlockTimestamp(ms int64) {
	s.mutateGlobals(func(g *globalsRecord) { g.BlockTimestampMs = ms })
}

// SetCurrentCycle pins the maintenance cycle used by dynamic energy.
func (s *StateDB) SetCurrentCycle(n int64) {
	s.mutateGlobals(func(g *globalsRecord) { g.CurrentCycle = n; g.CycleSet = true })
}

// SetGenesisTimestampMs sets the genesis timestamp used for slot math.
func (s *StateDB) SetGenesisTimestampMs(ms int64) {
	s.mutateGlobals(func(g *globalsRecord) { g.GenesisTimestampMs = ms })
}

// SetChainID sets the explicit CHAINID value (overrides genesis-derived).
func (s *StateDB) SetChainID(id uint64) {
	s.mutateGlobals(func(g *globalsRecord) { g.ChainID = id })
}

// SetGenesisID sets the genesis block id; CHAINID derives from its last 4 bytes.
func (s *StateDB) SetGenesisID(id Hash) {
	s.mutateGlobals(func(g *globalsRecord) { g.GenesisID = id })
}

// SetEnergyFee sets SUN per energy (BASEFEE).
func (s *StateDB) SetEnergyFee(v int64) {
	s.mutateGlobals(func(g *globalsRecord) { g.EnergyFee = v })
}

// SetTotalWeights sets the global frozen weights (SUN/TRX integer weights).
func (s *StateDB) SetTotalWeights(net, energy, tronPower int64) {
	s.mutateGlobals(func(g *globalsRecord) {
		g.TotalNetWeight = net
		g.TotalEnergyWeight = energy
		g.TotalTronPowerWgt = tronPower
	})
}

// TotalWeights returns the global weights.
func (s *StateDB) TotalWeights() (net, energy, tronPower int64) {
	return s.globals.TotalNetWeight, s.globals.TotalEnergyWeight, s.globals.TotalTronPowerWgt
}

func (s *StateDB) nowMs() int64 { return s.globals.BlockTimestampMs }

// headSlot converts block time to a slot number, tolerating zero genesis.
func (s *StateDB) headSlot() int64 {
	ts := s.globals.BlockTimestampMs
	gen := s.globals.GenesisTimestampMs
	if ts <= 0 {
		return 0
	}
	if gen > 0 && ts >= gen {
		return (ts - gen) / blockIntervalMs
	}
	if gen > 0 {
		return 0
	}
	return ts / blockIntervalMs
}

func (s *StateDB) currentCycle() int64 {
	if s.globals.CycleSet {
		return s.globals.CurrentCycle
	}
	ts := s.globals.BlockTimestampMs
	gen := s.globals.GenesisTimestampMs
	if ts <= 0 {
		return 0
	}
	if gen > 0 && ts >= gen {
		return (ts - gen) / frozenPeriodMs
	}
	if gen > 0 {
		return 0
	}
	return ts / frozenPeriodMs
}

// BlockNumber implements tvm.ChainContext.
func (s *StateDB) BlockNumber() uint64 { return s.globals.BlockNumber }

// BlockTimestamp implements tvm.ChainContext (milliseconds).
func (s *StateDB) BlockTimestamp() int64 { return s.globals.BlockTimestampMs }

// Coinbase implements tvm.ChainContext.
func (s *StateDB) Coinbase() TronAddr { return s.globals.Coinbase }

// BlockHash implements tvm.ChainContext: only the current block id is known.
func (s *StateDB) BlockHash(number uint64) Hash {
	if number == s.globals.BlockNumber {
		return s.globals.BlockID
	}
	return Hash{}
}

// ChainID implements tvm.ChainContext.
func (s *StateDB) ChainID() uint64 {
	if s.globals.ChainID != 0 {
		return s.globals.ChainID
	}
	g := s.globals.GenesisID
	return uint64(g[28])<<24 | uint64(g[29])<<16 | uint64(g[30])<<8 | uint64(g[31])
}

// EnergyFee implements tvm.ChainContext.
func (s *StateDB) EnergyFee() int64 {
	if s.globals.EnergyFee != 0 {
		return s.globals.EnergyFee
	}
	if v, ok := s.paramRaw("energyFee", "getEnergyFee"); ok {
		return v
	}
	return 210
}

// ---------- chain parameters ----------

func (s *StateDB) ensureParams() {
	if s.paramsLoad {
		return
	}
	s.paramsLoad = true
	if s.closed {
		s.setErr(ErrClosed)
		s.params = map[string]int64{}
		return
	}
	m, err := s.backend.loadChainParams()
	if err != nil {
		s.setErr(err)
		s.params = map[string]int64{}
		return
	}
	if m == nil {
		m = map[string]int64{}
	}
	s.params = m
}

func (s *StateDB) paramRaw(keys ...string) (int64, bool) {
	s.ensureParams()
	for _, k := range keys {
		if v, ok := s.params[k]; ok {
			return v, true
		}
	}
	return 0, false
}

// paramOr returns the first present key among keys, else def.
func (s *StateDB) paramOr(def int64, keys ...string) int64 {
	if v, ok := s.paramRaw(keys...); ok {
		return v
	}
	return def
}

func (s *StateDB) unfreezeDelayDays() int64 {
	return s.paramOr(14, "unfreezeDelayDays", "getUnfreezeDelayDays", "UNFREEZE_DELAY_DAYS")
}

// ChainParameters returns a copy of all chain parameters.
func (s *StateDB) ChainParameters() map[string]int64 {
	s.ensureParams()
	return cloneParams(s.params)
}

// SetChainParameter sets one parameter (journaled).
func (s *StateDB) SetChainParameter(key string, val int64) {
	s.ensureParams()
	if s.params == nil {
		s.params = map[string]int64{}
	}
	old, had := s.params[key]
	s.pushUndo(func() {
		if had {
			s.params[key] = old
		} else {
			delete(s.params, key)
		}
	})
	s.params[key] = val
}

// DeleteChainParameter removes one parameter (journaled).
func (s *StateDB) DeleteChainParameter(key string) {
	s.ensureParams()
	if s.params == nil {
		return
	}
	old, had := s.params[key]
	if !had {
		return
	}
	s.pushUndo(func() { s.params[key] = old })
	delete(s.params, key)
}

// ChainParameterCode implements the 0x100000b code mapping:
// 1 totalNetLimit, 2 totalNetWeight, 3 totalEnergyCurrentLimit,
// 4 totalEnergyWeight, 5 unfreezeDelayDays; unknown codes return 0.
func (s *StateDB) ChainParameterCode(code int64) int64 {
	switch code {
	case 1:
		return s.paramOr(0, "totalNetLimit", "getTotalNetLimit", "TOTAL_NET_LIMIT")
	case 2:
		return s.globals.TotalNetWeight
	case 3:
		return s.paramOr(0, "totalEnergyCurrentLimit", "getTotalEnergyCurrentLimit", "TOTAL_ENERGY_CURRENT_LIMIT")
	case 4:
		return s.globals.TotalEnergyWeight
	case 5:
		return s.unfreezeDelayDays()
	}
	return 0
}

// ChainParameter implements tvm.ChainContext.
func (s *StateDB) ChainParameter(code int64) int64 { return s.ChainParameterCode(code) }

// ---------- commit ----------

// CommitBlock flushes the current overlay to the backend atomically (Pebble
// batch; a no-op persist for Mem/Fork backends, whose overlay stays in
// memory) and records height. Committing while snapshots are open flushes
// the current (unreverted) overlay; reverting afterwards only takes effect
// in the backend at the next CommitBlock — do not CommitBlock between an
// admin Snapshot and its intended Revert if crash-consistency matters.
// records are written in the same batch.
func (s *StateDB) CommitBlock(height uint64, records ...Record) error {
	if s.closed {
		s.setErr(ErrClosed)
		return ErrClosed
	}
	p := &commitPayload{
		accounts:   map[TronAddr]*accountRecord{},
		contracts:  map[TronAddr]*contractRecord{},
		storage:    map[slotKey]storageEntry{},
		assets:     map[int64]*assetEntry{},
		delegV1:    map[delKey]delegationRecord{},
		delegV2:    map[delKey]delegationRecord{},
		witnesses:  map[TronAddr]*witnessRecord{},
		accountIDs: maps.Clone(s.accountIDs),
		paramsLoad: s.paramsLoad,
		globals:    s.globals,
		records:    records,
	}
	for k, v := range s.accounts {
		p.accounts[k] = v.clone()
	}
	for k, v := range s.contracts {
		p.contracts[k] = v.clone()
	}
	for k, v := range s.assets {
		e := *v
		e.issue = v.issue.clone()
		p.assets[k] = &e
	}
	for k, v := range s.witnesses {
		w := *v
		w.URL = append([]byte(nil), v.URL...)
		p.witnesses[k] = &w
	}
	for k, v := range s.storage {
		p.storage[k] = v
	}
	for k, v := range s.delegV1 {
		p.delegV1[k] = v
	}
	for k, v := range s.delegV2 {
		p.delegV2[k] = v
	}
	p.globals.BlockNumber = height
	if s.paramsLoad {
		p.params = cloneParams(s.params)
	}
	if err := s.backend.persist(p, height); err != nil {
		s.setErr(err)
		return err
	}
	s.globals.BlockNumber = height
	return nil
}

// ---------- overflow helpers ----------

func add64(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}

func sub64(a, b int64) (int64, bool) { return add64(a, -b) }

// ---------- sorted token ids (determinism) ----------

func sortedTokenIDs(m map[int64]int64) []int64 {
	ids := make([]int64, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func sortedAddrs[V any](m map[TronAddr]V) []TronAddr {
	out := make([]TronAddr, 0, len(m))
	for a := range m {
		out = append(out, a)
	}
	slices.SortFunc(out, func(a, b TronAddr) int {
		for i := 0; i < 21; i++ {
			if a[i] != b[i] {
				if a[i] < b[i] {
					return -1
				}
				return 1
			}
		}
		return 0
	})
	return out
}
