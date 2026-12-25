package state

import (
	"fmt"
	"strconv"

	"github.com/kslamph/gotron/pb/core"
)

// Protobuf conversion helpers shared by actuators and the
// WalletServer gRPC. The boundary address type is tvm.TronAddr
// (alias TronAddr in this package), matching tvm.StateDB.

func addrBytes(a TronAddr) []byte {
	b := make([]byte, 21)
	copy(b, a[:])
	return b
}

func addrFromBytes(b []byte) (TronAddr, error) {
	var a TronAddr
	if len(b) != 21 {
		return a, fmt.Errorf("state: address has %d bytes, want 21", len(b))
	}
	copy(a[:], b)
	return a, nil
}

func permToProto(p *permissionRecord) *core.Permission {
	if p == nil {
		return nil
	}
	out := &core.Permission{
		Type:           core.Permission_PermissionType(p.Type),
		Id:             p.ID,
		PermissionName: p.Name,
		Threshold:      p.Threshold,
		ParentId:       p.ParentID,
		Operations:     append([]byte(nil), p.Operations...),
	}
	for _, k := range p.Keys {
		out.Keys = append(out.Keys, &core.Key{Address: addrBytes(k.Address), Weight: k.Weight})
	}
	return out
}

func permFromProto(p *core.Permission) (*permissionRecord, error) {
	if p == nil {
		return nil, nil
	}
	r := &permissionRecord{
		Type: int32(p.Type), ID: p.Id, Name: p.PermissionName,
		Threshold: p.Threshold, ParentID: p.ParentId,
		Operations: append([]byte(nil), p.Operations...),
	}
	for _, k := range p.Keys {
		a, err := addrFromBytes(k.Address)
		if err != nil {
			return nil, err
		}
		r.Keys = append(r.Keys, permKeyRecord{Address: a, Weight: k.Weight})
	}
	return r, nil
}

// ExportAccountProto converts the account record to pb core.Account.
// Returns nil when the account does not exist.
func (s *StateDB) ExportAccountProto(addr TronAddr) *core.Account {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return nil
	}
	out := &core.Account{
		AccountName:           append([]byte(nil), rec.Name...),
		Type:                  core.AccountType(rec.Type),
		Address:               addrBytes(addr),
		Balance:               rec.Balance,
		CreateTime:            rec.CreateTime,
		LatestOprationTime:    rec.LatestOperation,
		Allowance:             rec.Allowance,
		LatestWithdrawTime:    rec.LatestWithdraw,
		AccountId:             append([]byte(nil), rec.AccountID...),
		IsWitness:             rec.IsWitness,
		IsCommittee:           rec.IsCommittee,
		AssetIssuedName:       append([]byte(nil), rec.AssetIssuedName...),
		AssetIssued_ID:        append([]byte(nil), rec.AssetIssuedID...),
		FreeNetUsage:          rec.FreeNetUsage,
		LatestConsumeTime:     rec.LatestConsumeSlot,
		LatestConsumeFreeTime: rec.LatestFreeSlot,
		NetUsage:              rec.NetUsage,
		NetWindowSize:         rec.NetWindowSize,
		NetWindowOptimized:    rec.NetWindowOptimized,
		OldTronPower:          rec.OldTronPower,
		AcquiredDelegatedFrozenBalanceForBandwidth:   rec.AcquiredV1BW,
		DelegatedFrozenBalanceForBandwidth:           rec.DelegatedV1BW,
		DelegatedFrozenV2BalanceForBandwidth:         rec.DelegatedV2BW,
		AcquiredDelegatedFrozenV2BalanceForBandwidth: rec.AcquiredV2BW,
	}
	for _, v := range rec.Votes {
		out.Votes = append(out.Votes, &core.Vote{VoteAddress: addrBytes(v.Witness), VoteCount: v.Count})
	}
	if len(rec.AssetV1) > 0 {
		out.Asset = make(map[string]int64, len(rec.AssetV1))
		for k, v := range rec.AssetV1 {
			out.Asset[k] = v
		}
	}
	if len(rec.TokenBalances) > 0 {
		out.AssetV2 = make(map[string]int64, len(rec.TokenBalances))
		for id, v := range rec.TokenBalances {
			out.AssetV2[strconv.FormatInt(id, 10)] = v
		}
	}
	for _, f := range rec.FrozenSupply {
		out.FrozenSupply = append(out.FrozenSupply, &core.Account_Frozen{FrozenBalance: f.Balance, ExpireTime: f.ExpireTime})
	}
	for _, f := range rec.FrozenV1BW {
		out.Frozen = append(out.Frozen, &core.Account_Frozen{FrozenBalance: f.Balance, ExpireTime: f.ExpireTime})
	}
	if rec.TronPowerV1.Balance != 0 || rec.TronPowerV1.ExpireTime != 0 {
		out.TronPower = &core.Account_Frozen{FrozenBalance: rec.TronPowerV1.Balance, ExpireTime: rec.TronPowerV1.ExpireTime}
	}
	out.AccountResource = &core.Account_AccountResource{
		EnergyUsage:                               rec.EnergyUsage,
		FrozenBalanceForEnergy:                    &core.Account_Frozen{FrozenBalance: rec.FrozenV1Energy.Balance, ExpireTime: rec.FrozenV1Energy.ExpireTime},
		LatestConsumeTimeForEnergy:                rec.LatestConsumeEnergy,
		AcquiredDelegatedFrozenBalanceForEnergy:   rec.AcquiredV1Energy,
		DelegatedFrozenBalanceForEnergy:           rec.DelegatedV1Energy,
		DelegatedFrozenV2BalanceForEnergy:         rec.DelegatedV2Energy,
		AcquiredDelegatedFrozenV2BalanceForEnergy: rec.AcquiredV2Energy,
		EnergyWindowSize:                          rec.EnergyWindowSize,
		EnergyWindowOptimized:                     rec.EnergyWindowOptimized,
	}
	out.OwnerPermission = permToProto(rec.OwnerPermission)
	out.WitnessPermission = permToProto(rec.WitnessPermission)
	for i := range rec.ActivePermissions {
		out.ActivePermission = append(out.ActivePermission, permToProto(&rec.ActivePermissions[i]))
	}
	for _, res := range []int32{0, 1, 2} {
		if rec.FrozenV2[res] != 0 {
			out.FrozenV2 = append(out.FrozenV2, &core.Account_FreezeV2{Type: core.ResourceCode(res), Amount: rec.FrozenV2[res]})
		}
	}
	for _, u := range rec.UnfrozenV2 {
		out.UnfrozenV2 = append(out.UnfrozenV2, &core.Account_UnFreezeV2{
			Type: core.ResourceCode(u.Type), UnfreezeAmount: u.Amount, UnfreezeExpireTime: u.ExpireTime,
		})
	}
	return out
}

// ImportAccountProto replaces the account record with the proto value
// (journaled). Validation happens before any mutation.
func (s *StateDB) ImportAccountProto(acc *core.Account) error {
	if acc == nil {
		return fmt.Errorf("state: nil account proto")
	}
	addr, err := addrFromBytes(acc.Address)
	if err != nil {
		return err
	}
	rec := &accountRecord{
		Type:               int32(acc.Type),
		Name:               append([]byte(nil), acc.AccountName...),
		AccountID:          append([]byte(nil), acc.AccountId...),
		Balance:            acc.Balance,
		CreateTime:         acc.CreateTime,
		LatestOperation:    acc.LatestOprationTime,
		Allowance:          acc.Allowance,
		LatestWithdraw:     acc.LatestWithdrawTime,
		IsWitness:          acc.IsWitness,
		IsCommittee:        acc.IsCommittee,
		AssetIssuedName:    append([]byte(nil), acc.AssetIssuedName...),
		AssetIssuedID:      append([]byte(nil), acc.AssetIssued_ID...),
		FreeNetUsage:       acc.FreeNetUsage,
		LatestConsumeSlot:  acc.LatestConsumeTime,
		LatestFreeSlot:     acc.LatestConsumeFreeTime,
		NetUsage:           acc.NetUsage,
		NetWindowSize:      acc.NetWindowSize,
		NetWindowOptimized: acc.NetWindowOptimized,
		OldTronPower:       acc.OldTronPower,
		AcquiredV1BW:       acc.AcquiredDelegatedFrozenBalanceForBandwidth,
		DelegatedV1BW:      acc.DelegatedFrozenBalanceForBandwidth,
		DelegatedV2BW:      acc.DelegatedFrozenV2BalanceForBandwidth,
		AcquiredV2BW:       acc.AcquiredDelegatedFrozenV2BalanceForBandwidth,
	}
	if len(acc.Asset) > 0 {
		rec.AssetV1 = make(map[string]int64, len(acc.Asset))
		for k, v := range acc.Asset {
			rec.AssetV1[k] = v
		}
	}
	if len(acc.AssetV2) > 0 {
		rec.TokenBalances = make(map[int64]int64, len(acc.AssetV2))
		for k, v := range acc.AssetV2 {
			id, err := strconv.ParseInt(k, 10, 64)
			if err != nil {
				return fmt.Errorf("state: assetV2 key %q: %w", k, err)
			}
			rec.TokenBalances[id] = v
		}
	}
	for _, v := range acc.Votes {
		wa, err := addrFromBytes(v.VoteAddress)
		if err != nil {
			return err
		}
		rec.Votes = append(rec.Votes, voteRecord{Witness: wa, Count: v.VoteCount})
	}
	for _, f := range acc.FrozenSupply {
		rec.FrozenSupply = append(rec.FrozenSupply, frozenRecord{Balance: f.FrozenBalance, ExpireTime: f.ExpireTime})
	}
	for _, f := range acc.Frozen {
		rec.FrozenV1BW = append(rec.FrozenV1BW, frozenRecord{Balance: f.FrozenBalance, ExpireTime: f.ExpireTime})
	}
	if acc.TronPower != nil {
		rec.TronPowerV1 = frozenRecord{Balance: acc.TronPower.FrozenBalance, ExpireTime: acc.TronPower.ExpireTime}
	}
	if ar := acc.AccountResource; ar != nil {
		rec.EnergyUsage = ar.EnergyUsage
		if ar.FrozenBalanceForEnergy != nil {
			rec.FrozenV1Energy = frozenRecord{Balance: ar.FrozenBalanceForEnergy.FrozenBalance, ExpireTime: ar.FrozenBalanceForEnergy.ExpireTime}
		}
		rec.LatestConsumeEnergy = ar.LatestConsumeTimeForEnergy
		rec.AcquiredV1Energy = ar.AcquiredDelegatedFrozenBalanceForEnergy
		rec.DelegatedV1Energy = ar.DelegatedFrozenBalanceForEnergy
		rec.DelegatedV2Energy = ar.DelegatedFrozenV2BalanceForEnergy
		rec.AcquiredV2Energy = ar.AcquiredDelegatedFrozenV2BalanceForEnergy
		rec.EnergyWindowSize = ar.EnergyWindowSize
		rec.EnergyWindowOptimized = ar.EnergyWindowOptimized
	}
	owner, err := permFromProto(acc.OwnerPermission)
	if err != nil {
		return err
	}
	witness, err := permFromProto(acc.WitnessPermission)
	if err != nil {
		return err
	}
	rec.OwnerPermission = owner
	rec.WitnessPermission = witness
	for _, p := range acc.ActivePermission {
		r, err := permFromProto(p)
		if err != nil {
			return err
		}
		rec.ActivePermissions = append(rec.ActivePermissions, *r)
	}
	for _, f := range acc.FrozenV2 {
		t := int32(f.Type)
		if t >= 0 && t <= 2 {
			rec.FrozenV2[t] += f.Amount
		}
	}
	for _, u := range acc.UnfrozenV2 {
		rec.UnfrozenV2 = append(rec.UnfrozenV2, unfreezeV2Record{
			Type: int32(u.Type), Amount: u.UnfreezeAmount, ExpireTime: u.UnfreezeExpireTime,
		})
	}
	_, err = s.mutateAccount(addr, true, func(r *accountRecord) error {
		*r = *rec.clone()
		r.Deleted = false
		return nil
	})
	return err
}

// ExportSmartContractProto converts the contract record to pb SmartContract.
// Bytecode carries the creation code when recorded, otherwise the runtime
// code (locally created contracts only record runtime code). Returns nil
// when no contract record exists.
func (s *StateDB) ExportSmartContractProto(addr TronAddr) *core.SmartContract {
	rec, ok := s.loadContractRec(addr)
	if !ok {
		return nil
	}
	out := &core.SmartContract{
		ContractAddress:            addrBytes(addr),
		ConsumeUserResourcePercent: rec.ConsumeUserResourcePercent,
		Name:                       rec.Name,
		OriginEnergyLimit:          rec.OriginEnergyLimit,
		CallValue:                  rec.CallValue,
		Version:                    int32(rec.Version),
	}
	if rec.HasOrigin {
		out.OriginAddress = addrBytes(rec.Origin)
	}
	if rec.HasTrxHash {
		b := make([]byte, 32)
		copy(b, rec.TrxHash[:])
		out.TrxHash = b
	}
	if len(rec.CreationCode) > 0 {
		out.Bytecode = append([]byte(nil), rec.CreationCode...)
	} else {
		out.Bytecode = append([]byte(nil), rec.Code...)
	}
	if len(rec.Code) > 0 {
		ch := rec.CodeHash
		b := make([]byte, 32)
		copy(b, ch[:])
		out.CodeHash = b
	} else if rec.HasCodeHash {
		b := make([]byte, 32)
		copy(b, rec.CodeHash[:])
		out.CodeHash = b
	}
	return out
}

// ImportSmartContractProto stores a proto smart contract (journaled). The
// proto Bytecode is recorded as both creation and runtime code (the proto
// carries only one code field; see ExportSmartContractProto). The imported
// contract is marked remote (not created locally) unless it was just created
// through the TVM-facing API in this StateDB.
func (s *StateDB) ImportSmartContractProto(sc *core.SmartContract) error {
	if sc == nil {
		return fmt.Errorf("state: nil smart contract proto")
	}
	addr, err := addrFromBytes(sc.ContractAddress)
	if err != nil {
		return err
	}
	var origin TronAddr
	hasOrigin := false
	if len(sc.OriginAddress) == 21 {
		origin, err = addrFromBytes(sc.OriginAddress)
		if err != nil {
			return err
		}
		hasOrigin = true
	}
	var th Hash
	hasTh := false
	if len(sc.TrxHash) == 32 {
		copy(th[:], sc.TrxHash)
		hasTh = true
	}
	meta := ContractMetaExt{
		Name:                       sc.Name,
		ConsumeUserResourcePercent: sc.ConsumeUserResourcePercent,
		OriginEnergyLimit:          sc.OriginEnergyLimit,
		CallValue:                  sc.CallValue,
		CreationCode:               append([]byte(nil), sc.Bytecode...),
		PercentSet:                 true,
		OriginEnergyLimitSet:       true,
	}
	meta.Origin = origin
	meta.Version = int(sc.Version)
	if hasTh {
		meta.TrxHash = &th
	}
	// Remote import: not locally created, and no created-in-tx mark.
	s.createContractMode(addr, meta, false, false)
	// proto Bytecode doubles as runtime code for a proto-only import.
	_, _ = s.mutateContract(addr, true, func(rec *contractRecord) error {
		rec.HasOrigin = hasOrigin
		if len(sc.Bytecode) > 0 && len(rec.Code) == 0 {
			rec.Code = append([]byte(nil), sc.Bytecode...)
		}
		if len(sc.CodeHash) == 32 {
			copy(rec.CodeHash[:], sc.CodeHash)
			rec.HasCodeHash = true
		}
		return nil
	})
	return nil
}

// ExportAssetIssueProto converts an asset issue to pb AssetIssueContract.
func (s *StateDB) ExportAssetIssueProto(id int64) (*core.AssetIssueContract, bool) {
	rec, ok := s.loadAssetRec(id)
	if !ok {
		return nil, false
	}
	out := &core.AssetIssueContract{
		Id:                      strconv.FormatInt(rec.ID, 10),
		OwnerAddress:            addrBytes(rec.Owner),
		Name:                    append([]byte(nil), rec.Name...),
		Abbr:                    append([]byte(nil), rec.Abbr...),
		TotalSupply:             rec.TotalSupply,
		TrxNum:                  rec.TrxNum,
		Precision:               rec.Precision,
		Num:                     rec.Num,
		StartTime:               rec.StartTime,
		EndTime:                 rec.EndTime,
		Order:                   rec.Order,
		VoteScore:               rec.VoteScore,
		Description:             append([]byte(nil), rec.Description...),
		Url:                     append([]byte(nil), rec.Url...),
		FreeAssetNetLimit:       rec.FreeAssetNetLimit,
		PublicFreeAssetNetLimit: rec.PublicFreeAssetNetLimit,
		PublicFreeAssetNetUsage: rec.PublicFreeNetUsage,
		PublicLatestFreeNetTime: rec.PublicLatestFreeNetTime,
	}
	for _, f := range rec.FrozenSupply {
		out.FrozenSupply = append(out.FrozenSupply, &core.AssetIssueContract_FrozenSupply{FrozenAmount: f.FrozenAmount, FrozenDays: f.FrozenDays})
	}
	return out, true
}

// ImportAssetIssueProto stores a proto asset issue (journaled).
func (s *StateDB) ImportAssetIssueProto(c *core.AssetIssueContract) error {
	if c == nil {
		return fmt.Errorf("state: nil asset issue proto")
	}
	id, err := strconv.ParseInt(c.Id, 10, 64)
	if err != nil {
		return fmt.Errorf("state: asset issue id %q: %w", c.Id, err)
	}
	owner, err := addrFromBytes(c.OwnerAddress)
	if err != nil && len(c.OwnerAddress) != 0 {
		return err
	}
	rec := AssetIssue{
		ID: id, Owner: owner,
		Name: append([]byte(nil), c.Name...), Abbr: append([]byte(nil), c.Abbr...),
		TotalSupply: c.TotalSupply, TrxNum: c.TrxNum, Precision: c.Precision, Num: c.Num,
		StartTime: c.StartTime, EndTime: c.EndTime, Order: c.Order, VoteScore: c.VoteScore,
		Description: append([]byte(nil), c.Description...), Url: append([]byte(nil), c.Url...),
		FreeAssetNetLimit: c.FreeAssetNetLimit, PublicFreeAssetNetLimit: c.PublicFreeAssetNetLimit,
		PublicFreeNetUsage: c.PublicFreeAssetNetUsage, PublicLatestFreeNetTime: c.PublicLatestFreeNetTime,
	}
	for _, f := range c.FrozenSupply {
		rec.FrozenSupply = append(rec.FrozenSupply, FrozenSupply{FrozenAmount: f.FrozenAmount, FrozenDays: f.FrozenDays})
	}
	s.PutAssetIssue(rec)
	return nil
}
