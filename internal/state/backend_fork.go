package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/kslamph/gotron/internal/forkfetch"
)

// ForkBackend is a read-through base over forkfetch.Fetcher for
// --mode=fork. The StateDB overlay above it is the only store ever written:
// writes (including zero storage writes and deletions) never fall through
// to the remote upstream. Persist is a no-op (overlay lives in memory for
// the process lifetime); see CommitBlock documentation.
//
// Invariants:
//   - Locally created contracts (CreatedLocally) never trigger a remote
//     storage read (handled in StateDB.GetState).
//   - Remote fetch errors are returned to StateDB, which records them as
//     the sticky Error(); zero is never silently substituted.
//   - Imported resource usage was already decayed by the upstream to its
//     fetch-time head, so latest-consume slots are set to the pinned head
//     slot instead of the upstream latest_consume_* times (which would
//     decay twice). The fetcher does not expose the fetch-time head, so the
//     pinned header slot is used as an approximation.
//   - Per-pair delegation records and witness vote counts are not exposed
//     by forkfetch: loadDelegation always misses (ResourceV2/UnDelegate for
//     pre-existing remote delegations report absent) and a remote witness
//     is imported as a candidate with vote count 0.
type ForkBackend struct {
	f      *forkfetch.Fetcher
	closed bool
}

// NewForkBackend wraps a forkfetch.Fetcher.
func NewForkBackend(f *forkfetch.Fetcher) *ForkBackend { return &ForkBackend{f: f} }

// NewFork returns a StateDB over a ForkBackend, seeding block context from
// the fetcher pinned/genesis headers where Options left them zero.
func NewFork(f *forkfetch.Fetcher, opts Options) *StateDB {
	if f != nil {
		pinned := f.ForkBlock()
		gen := f.Genesis()
		if opts.BlockNumber == 0 {
			opts.BlockNumber = pinned.Number
		}
		if opts.BlockTimestampMs == 0 {
			opts.BlockTimestampMs = pinned.Timestamp
		}
		if opts.GenesisTimestampMs == 0 {
			opts.GenesisTimestampMs = gen.Timestamp
		}
		if opts.Coinbase == (TronAddr{}) {
			opts.Coinbase = TronAddr(pinned.WitnessAddress)
		}
		if opts.BlockID == (Hash{}) {
			opts.BlockID = Hash(pinned.ID)
		}
		if opts.GenesisID == (Hash{}) {
			opts.GenesisID = Hash(gen.ID)
		}
	}
	s, _ := NewStateDB(NewForkBackend(f), opts)
	return s
}

// NewForkDB is an alias for NewFork.
func NewForkDB(f *forkfetch.Fetcher, opts Options) *StateDB { return NewFork(f, opts) }

// Fetcher returns the wrapped fetcher.
func (b *ForkBackend) Fetcher() *forkfetch.Fetcher { return b.f }

func (b *ForkBackend) ctx() context.Context { return context.Background() }

func (b *ForkBackend) headSlot() int64 {
	if b.f == nil {
		return 0
	}
	pinned := b.f.ForkBlock()
	gen := b.f.Genesis()
	if gen.Timestamp > 0 && pinned.Timestamp >= gen.Timestamp {
		return (pinned.Timestamp - gen.Timestamp) / blockIntervalMs
	}
	return int64(pinned.Number)
}

func permTypeFromString(s string) int32 {
	switch s {
	case "Witness":
		return 1
	case "Active":
		return 2
	case "", "Owner":
		return 0
	}
	return 0
}

func permFromFork(p *forkfetch.Permission) *permissionRecord {
	if p == nil {
		return nil
	}
	r := &permissionRecord{
		Type: permTypeFromString(p.Type), ID: p.ID, Name: p.Name,
		Threshold: p.Threshold, ParentID: p.ParentID,
		Operations: append([]byte(nil), p.Operations...),
	}
	for _, k := range p.Keys {
		r.Keys = append(r.Keys, permKeyRecord{Address: TronAddr(k.Address), Weight: k.Weight})
	}
	return r
}

func resTypeFromString(s string) int32 {
	switch s {
	case "ENERGY":
		return 1
	case "TRON_POWER":
		return 2
	}
	return 0
}

func (b *ForkBackend) loadAccount(addr TronAddr) (accountRecord, bool, error) {
	if b.closed {
		return accountRecord{}, false, ErrClosed
	}
	if b.f == nil {
		return accountRecord{}, false, fmt.Errorf("state: fork backend with nil fetcher")
	}
	fa, err := b.f.Account(b.ctx(), forkfetch.Address(addr))
	if errors.Is(err, forkfetch.ErrNotFound) {
		return accountRecord{}, false, nil
	}
	if err != nil {
		return accountRecord{}, false, err
	}
	rec := accountRecord{
		Name:               append([]byte(nil), fa.Name...),
		AccountID:          append([]byte(nil), fa.AccountID...),
		Balance:            fa.Balance,
		CreateTime:         fa.CreateTime,
		LatestOperation:    fa.LatestOperationTime,
		Allowance:          fa.Allowance,
		LatestWithdraw:     fa.LatestWithdrawTime,
		IsWitness:          fa.IsWitness,
		IsCommittee:        fa.IsCommittee,
		NetUsage:           fa.NetUsage,
		FreeNetUsage:       fa.FreeNetUsage,
		NetWindowSize:      fa.NetWindowSize,
		NetWindowOptimized: fa.NetWindowOptimized,
		AcquiredV1BW:       fa.AcquiredDelegatedBandwidthV1,
		DelegatedV1BW:      fa.DelegatedBandwidthV1,
		DelegatedV2BW:      fa.DelegatedBandwidthV2,
		AcquiredV2BW:       fa.AcquiredDelegatedBandwidthV2,
		// Usage was decayed upstream to the fetch-time head: pin the
		// latest-consume slots to the pinned head slot (see header).
		LatestConsumeSlot:     b.headSlot(),
		LatestFreeSlot:        b.headSlot(),
		LatestConsumeEnergy:   b.headSlot(),
		EnergyUsage:           fa.Resource.EnergyUsage,
		EnergyWindowSize:      fa.Resource.EnergyWindowSize,
		EnergyWindowOptimized: fa.Resource.EnergyWindowOptimized,
		AcquiredV1Energy:      fa.Resource.AcquiredDelegatedV1,
		DelegatedV1Energy:     fa.Resource.DelegatedV1,
		DelegatedV2Energy:     fa.Resource.DelegatedV2,
		AcquiredV2Energy:      fa.Resource.AcquiredDelegatedV2,
	}
	if err := importIssuer(&rec, fa.Raw); err != nil {
		return accountRecord{}, false, err
	}
	switch fa.Type {
	case "Contract":
		rec.Type = 2
	case "AssetIssue":
		rec.Type = 1
	default:
		rec.Type = 0
	}
	if len(fa.Asset) > 0 {
		rec.AssetV1 = make(map[string]int64, len(fa.Asset))
		for k, v := range fa.Asset {
			rec.AssetV1[k] = v
		}
	}
	if len(fa.AssetV2) > 0 {
		rec.TokenBalances = make(map[int64]int64, len(fa.AssetV2))
		for k, v := range fa.AssetV2 {
			id, err := strconv.ParseInt(k, 10, 64)
			if err != nil {
				return accountRecord{}, false, fmt.Errorf("state: fork assetV2 key %q: %w", k, err)
			}
			rec.TokenBalances[id] = v
		}
	}
	for _, f := range fa.FrozenV1 {
		rec.FrozenV1BW = append(rec.FrozenV1BW, frozenRecord{Balance: f.FrozenBalance, ExpireTime: f.ExpireTime})
	}
	rec.FrozenV1Energy = frozenRecord{Balance: fa.Resource.FrozenForEnergy.FrozenBalance, ExpireTime: fa.Resource.FrozenForEnergy.ExpireTime}
	for _, f := range fa.FrozenV2 {
		rec.FrozenV2[resTypeFromString(f.Type)] += f.Amount
	}
	for _, u := range fa.UnfrozenV2 {
		rec.UnfrozenV2 = append(rec.UnfrozenV2, unfreezeV2Record{
			Type: resTypeFromString(u.Type), Amount: u.Amount, ExpireTime: u.ExpireTime,
		})
	}
	for _, v := range fa.Votes {
		rec.Votes = append(rec.Votes, voteRecord{Witness: TronAddr(v.Address), Count: v.Count})
	}
	rec.OwnerPermission = permFromFork(fa.OwnerPermission)
	rec.WitnessPermission = permFromFork(fa.WitnessPermission)
	for i := range fa.ActivePermissions {
		rec.ActivePermissions = append(rec.ActivePermissions, *permFromFork(&fa.ActivePermissions[i]))
	}
	// An account that already holds Stake 2.0 frozen balances has been
	// through the old-TronPower migration initialisation; model its old
	// power as invalidated (forkfetch does not expose the field/result).
	if rec.FrozenV2[0]+rec.FrozenV2[1]+rec.FrozenV2[2] != 0 {
		rec.OldTronPower = -1
	}
	return rec, true, nil
}

func (b *ForkBackend) loadContract(addr TronAddr) (contractRecord, bool, error) {
	if b.closed {
		return contractRecord{}, false, ErrClosed
	}
	if b.f == nil {
		return contractRecord{}, false, fmt.Errorf("state: fork backend with nil fetcher")
	}
	fc, err := b.f.Contract(b.ctx(), forkfetch.Address(addr))
	if errors.Is(err, forkfetch.ErrNotFound) {
		return contractRecord{}, false, nil
	}
	if err != nil {
		return contractRecord{}, false, err
	}
	rec := contractRecord{
		Origin:                     TronAddr(fc.OriginAddress),
		HasOrigin:                  fc.OriginAddress != (forkfetch.Address{}),
		Version:                    int(fc.Version),
		ConsumeUserResourcePercent: fc.ConsumeUserResourcePercent,
		OriginEnergyLimit:          fc.OriginEnergyLimit,
		CallValue:                  fc.CallValue,
		Name:                       fc.Name,
		CreationCode:               append([]byte(nil), fc.CreationCode...),
		Code:                       append([]byte(nil), fc.RuntimeCode...),
		ABIRaw:                     append([]byte(nil), fc.ABI...),
		EnergyUsage:                fc.State.EnergyUsage,
		EnergyFactorPenalty:        fc.State.EnergyFactor,
		UpdateCycle:                fc.State.UpdateCycle,
		CreatedLocally:             false,
	}
	if fc.TrxHash != (forkfetch.Hash{}) {
		rec.TrxHash = Hash(fc.TrxHash)
		rec.HasTrxHash = true
	}
	if fc.CodeHash != (forkfetch.Hash{}) {
		rec.CodeHash = Hash(fc.CodeHash)
		rec.HasCodeHash = true
	}
	return rec, true, nil
}

func (b *ForkBackend) loadStorage(addr TronAddr, slot Hash) (Hash, bool, error) {
	if b.closed {
		return Hash{}, false, ErrClosed
	}
	if b.f == nil {
		return Hash{}, false, fmt.Errorf("state: fork backend with nil fetcher")
	}
	w, err := b.f.StorageAt(b.ctx(), forkfetch.Address(addr), forkfetch.Hash(slot))
	if err != nil {
		return Hash{}, false, err
	}
	// eth_getStorageAt cannot distinguish unset from a zero row: a
	// non-zero word proves the row, a zero word is reported as no row.
	return Hash(w), w != (forkfetch.Hash{}), nil
}

func (b *ForkBackend) loadAsset(id int64) (AssetIssue, bool, error) {
	if b.closed {
		return AssetIssue{}, false, ErrClosed
	}
	if b.f == nil {
		return AssetIssue{}, false, fmt.Errorf("state: fork backend with nil fetcher")
	}
	fa, err := b.f.AssetIssue(b.ctx(), strconv.FormatInt(id, 10))
	if errors.Is(err, forkfetch.ErrNotFound) {
		return AssetIssue{}, false, nil
	}
	if err != nil {
		return AssetIssue{}, false, err
	}
	rec := AssetIssue{
		ID:                      id,
		Owner:                   TronAddr(fa.OwnerAddress),
		Name:                    append([]byte(nil), fa.Name...),
		Abbr:                    append([]byte(nil), fa.Abbr...),
		TotalSupply:             fa.TotalSupply,
		Precision:               fa.Precision,
		TrxNum:                  int32(fa.TrxNum),
		Num:                     int32(fa.Num),
		StartTime:               fa.StartTime,
		EndTime:                 fa.EndTime,
		FreeAssetNetLimit:       fa.FreeAssetNetLimit,
		PublicFreeAssetNetLimit: fa.PublicFreeAssetNetLimit,
	}
	return rec, true, nil
}

// importIssuer reads the TRC-10 issuer fields, which forkfetch does not model,
// from the untouched /wallet/getaccount reply. java-tron prints
// asset_issued_ID as text but asset_issued_name as hex.
func importIssuer(rec *accountRecord, raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	var w struct {
		Name         forkfetch.HexBytes `json:"asset_issued_name"`
		ID           string             `json:"asset_issued_ID"`
		FrozenSupply []forkfetch.Frozen `json:"frozen_supply"`
	}
	if err := json.Unmarshal(raw, &w); err != nil {
		return fmt.Errorf("state: fork issuer fields: %w", err)
	}
	rec.AssetIssuedName = w.Name
	if w.ID != "" {
		rec.AssetIssuedID = []byte(w.ID)
	}
	for _, f := range w.FrozenSupply {
		rec.FrozenSupply = append(rec.FrozenSupply, frozenRecord{Balance: f.FrozenBalance, ExpireTime: f.ExpireTime})
	}
	return nil
}

// loadAccountID always misses: the upstream's id index is not consulted.
func (b *ForkBackend) loadAccountID(string) (TronAddr, bool, error) {
	if b.closed {
		return TronAddr{}, false, ErrClosed
	}
	return TronAddr{}, false, nil
}

// loadDelegation always misses: forkfetch exposes no per-pair delegation
// endpoint (see type comment).
func (b *ForkBackend) loadDelegation(from, to TronAddr, v2 bool) (delegationRecord, bool, error) {
	if b.closed {
		return delegationRecord{}, false, ErrClosed
	}
	return delegationRecord{}, false, nil
}

func (b *ForkBackend) loadWitness(addr TronAddr) (witnessRecord, bool, error) {
	if b.closed {
		return witnessRecord{}, false, ErrClosed
	}
	if b.f == nil {
		return witnessRecord{}, false, fmt.Errorf("state: fork backend with nil fetcher")
	}
	fa, err := b.f.Account(b.ctx(), forkfetch.Address(addr))
	if errors.Is(err, forkfetch.ErrNotFound) {
		return witnessRecord{}, false, nil
	}
	if err != nil {
		return witnessRecord{}, false, err
	}
	if !fa.IsWitness {
		return witnessRecord{}, false, nil
	}
	// Vote count is not exposed by /wallet/getaccount.
	return witnessRecord{IsCandidate: true, IsCommittee: fa.IsCommittee}, true, nil
}

func (b *ForkBackend) loadChainParams() (map[string]int64, error) {
	if b.closed {
		return nil, ErrClosed
	}
	if b.f == nil {
		return nil, fmt.Errorf("state: fork backend with nil fetcher")
	}
	m, err := b.f.ChainParameters(b.ctx())
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out, nil
}

func (b *ForkBackend) loadGlobals() (globalsRecord, bool, error) {
	return globalsRecord{}, false, nil
}

// persist is a no-op for fork mode: the overlay is process-local.
func (b *ForkBackend) persist(*commitPayload, uint64) error {
	if b.closed {
		return ErrClosed
	}
	return nil
}

func (b *ForkBackend) close() error { b.closed = true; return nil }
