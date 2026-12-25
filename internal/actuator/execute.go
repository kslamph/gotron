package actuator

import (
	"fmt"
	"sort"
	"strconv"

	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

type execOutcome struct {
	resultCode      core.Transaction_ResultCode
	contractResult  core.Transaction_ResultContractResult
	contractResults [][]byte
	contractAddress []byte
	resMessage      []byte
	logs            []*core.TransactionInfo_Log

	fee                  int64 // extra SUN burned inside execute
	energyFeeBurn        int64
	energyUsage          int64
	originEnergyUsage    int64
	energyPenalty        int64
	assetIssueID         string
	withdrawAmount       int64
	unfreezeAmount       int64
	withdrawExpireAmount int64
	cancelUnfreeze       map[string]int64
}

func okOutcome() *execOutcome {
	return &execOutcome{
		resultCode:     core.Transaction_Result_SUCESS,
		contractResult: core.Transaction_Result_SUCCESS,
	}
}

func (p *Processor) ownerTron(pre *prechecked) state.TronAddr { return toTronAddr(pre.owner) }

func (p *Processor) requireBalance(pre *prechecked, plan feePlan, need int64) error {
	// need = value/fees beyond the pre-fees already counted in plan.
	// need is user-chosen: adding the fees to it could overflow.
	fees := plan.preFees() + plan.createExtra
	if bal := p.db.GetBalance(p.ownerTron(pre)); need > bal-fees {
		return fmt.Errorf("%w: balance %d < required %d plus fees %d", ErrInsufficientBalance, bal, need, fees)
	}
	return nil
}

func resCode(c core.ResourceCode) (tvm.ResourceType, error) {
	switch c {
	case core.ResourceCode_BANDWIDTH:
		return tvm.ResourceBandwidth, nil
	case core.ResourceCode_ENERGY:
		return tvm.ResourceEnergy, nil
	case core.ResourceCode_TRON_POWER:
		return tvm.ResourceTronPower, nil
	}
	return 0, fmt.Errorf("%w: resource code %s", ErrInvalidContract, c.String())
}

// validateContract is the read-only phase: every check that must
// reject the transaction before inclusion (balances for value+fees,
// existence, token balances, freeze/delegate preconditions, VM
// budget affordability). Execute re-checks through the state layer
// and converts any failure into a hard (snapshot-reverting) error.
func (p *Processor) validateContract(pre *prechecked, plan feePlan) error {
	db := p.db
	owner := p.ownerTron(pre)
	if !db.Exist(owner) {
		return fmt.Errorf("%w: %x", ErrAccountNotFound, owner)
	}
	switch m := pre.msg.(type) {
	case *core.TransferContract:
		to, err := addrFromBytes(m.ToAddress)
		if err != nil {
			return fmt.Errorf("%w: to_address: %v", ErrInvalidContract, err)
		}
		if m.Amount <= 0 {
			return fmt.Errorf("%w: transfer amount %d <= 0", ErrInvalidContract, m.Amount)
		}
		if to == pre.owner {
			return fmt.Errorf("%w: transfer to self", ErrInvalidContract)
		}
		return p.requireBalance(pre, plan, m.Amount)

	case *core.TransferAssetContract:
		to, err := addrFromBytes(m.ToAddress)
		if err != nil {
			return fmt.Errorf("%w: to_address: %v", ErrInvalidContract, err)
		}
		if m.Amount <= 0 {
			return fmt.Errorf("%w: transfer asset amount %d <= 0", ErrInvalidContract, m.Amount)
		}
		if to == pre.owner {
			return fmt.Errorf("%w: transfer asset to self", ErrInvalidContract)
		}
		id, err := p.resolveAssetID(m.AssetName)
		if err != nil {
			return err
		}
		if bal := db.GetTokenBalance(owner, id); bal < m.Amount {
			return fmt.Errorf("%w: token %d balance %d < %d", ErrInsufficientBalance, id, bal, m.Amount)
		}
		return p.requireBalance(pre, plan, plan.createExtra)

	case *core.AccountCreateContract:
		acct, err := addrFromBytes(m.AccountAddress)
		if err != nil {
			return fmt.Errorf("%w: account_address: %v", ErrInvalidContract, err)
		}
		if m.Type != core.AccountType_Normal {
			return fmt.Errorf("%w: AccountCreateContract only supports Normal type", ErrInvalidContract)
		}
		if db.Exist(toTronAddr(acct)) {
			return fmt.Errorf("%w: account %s already exists", ErrInvalidContract, acct.Base58())
		}
		return p.requireBalance(pre, plan, 0)

	case *core.AccountUpdateContract:
		if len(m.AccountName) > 1024 {
			return fmt.Errorf("%w: account name too long", ErrInvalidContract)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.AccountPermissionUpdateContract:
		if err := p.validatePermissionUpdate(m); err != nil {
			return err
		}
		return p.requireBalance(pre, plan, p.updateAccountPermissionFee())

	case *core.CreateSmartContract:
		return p.validateCreate(pre, plan)

	case *core.TriggerSmartContract:
		return p.validateTrigger(pre, plan)

	case *core.UpdateSettingContract:
		addr, err := addrFromBytes(m.ContractAddress)
		if err != nil {
			return fmt.Errorf("%w: contract_address: %v", ErrInvalidContract, err)
		}
		rec, ok := db.ContractRecordOf(toTronAddr(addr))
		if !ok {
			return fmt.Errorf("%w: %s", ErrContractNotFound, addr.Base58())
		}
		if rec.Origin != owner {
			return fmt.Errorf("%w: only contract origin can update setting", ErrPermission)
		}
		if m.ConsumeUserResourcePercent < 0 || m.ConsumeUserResourcePercent > 100 {
			return fmt.Errorf("%w: consume_user_resource_percent %d out of [0,100]", ErrInvalidContract, m.ConsumeUserResourcePercent)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.UpdateEnergyLimitContract:
		addr, err := addrFromBytes(m.ContractAddress)
		if err != nil {
			return fmt.Errorf("%w: contract_address: %v", ErrInvalidContract, err)
		}
		rec, ok := db.ContractRecordOf(toTronAddr(addr))
		if !ok {
			return fmt.Errorf("%w: %s", ErrContractNotFound, addr.Base58())
		}
		if rec.Origin != owner {
			return fmt.Errorf("%w: only contract origin can update energy limit", ErrPermission)
		}
		if m.OriginEnergyLimit <= 0 {
			return fmt.Errorf("%w: origin_energy_limit %d <= 0", ErrInvalidContract, m.OriginEnergyLimit)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.ClearABIContract:
		addr, err := addrFromBytes(m.ContractAddress)
		if err != nil {
			return fmt.Errorf("%w: contract_address: %v", ErrInvalidContract, err)
		}
		rec, ok := db.ContractRecordOf(toTronAddr(addr))
		if !ok {
			return fmt.Errorf("%w: %s", ErrContractNotFound, addr.Base58())
		}
		if rec.Origin != owner {
			return fmt.Errorf("%w: only contract origin can clear ABI", ErrPermission)
		}
		if p.paramOr(1, "getAllowTvmConstantinople", "ALLOW_TVM_CONSTANTINOPLE", "allowTvmConstantinople") == 0 {
			return fmt.Errorf("%w: unexpected type [ClearABIContract]", ErrInvalidContract)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.FreezeBalanceV2Contract:
		res, err := resCode(m.Resource)
		if err != nil {
			return err
		}
		_ = res
		if m.FrozenBalance < 1_000_000 {
			return fmt.Errorf("%w: frozen balance %d < 1 TRX", ErrInvalidContract, m.FrozenBalance)
		}
		return p.requireBalance(pre, plan, m.FrozenBalance)

	case *core.UnfreezeBalanceV2Contract:
		res, err := resCode(m.Resource)
		if err != nil {
			return err
		}
		if m.UnfreezeBalance <= 0 {
			return fmt.Errorf("%w: unfreeze balance %d <= 0", ErrInvalidContract, m.UnfreezeBalance)
		}
		if db.AvailableUnfreezeV2Size(owner) <= 0 {
			return fmt.Errorf("%w: unfreeze times over limit", ErrInvalidContract)
		}
		if frozen := db.UnfreezableBalanceV2(owner, int64(res)); frozen < m.UnfreezeBalance {
			return fmt.Errorf("%w: unfreeze %d > frozenV2 %d", ErrInvalidContract, m.UnfreezeBalance, frozen)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.WithdrawExpireUnfreezeContract:
		return p.requireBalance(pre, plan, 0)

	case *core.CancelAllUnfreezeV2Contract:
		return p.requireBalance(pre, plan, 0)

	case *core.DelegateResourceContract:
		res, err := resCode(m.Resource)
		if err != nil {
			return err
		}
		if res == tvm.ResourceTronPower {
			return fmt.Errorf("%w: TRON_POWER cannot be delegated", ErrInvalidContract)
		}
		recv, err := addrFromBytes(m.ReceiverAddress)
		if err != nil {
			return fmt.Errorf("%w: receiver_address: %v", ErrInvalidContract, err)
		}
		if recv == pre.owner {
			return fmt.Errorf("%w: delegate to self", ErrInvalidContract)
		}
		if m.Balance < 1_000_000 {
			return fmt.Errorf("%w: delegate balance %d < 1 TRX", ErrInvalidContract, m.Balance)
		}
		if !db.Exist(toTronAddr(recv)) {
			return fmt.Errorf("%w: receiver %s", ErrAccountNotFound, recv.Base58())
		}
		if err := p.checkDelegateLock(owner, toTronAddr(recv), m, res); err != nil {
			return err
		}
		if db.IsContract(toTronAddr(recv)) {
			return fmt.Errorf("%w: receiver is a contract", ErrInvalidContract)
		}
		if d := db.DelegatableResource(owner, int64(res)); d < m.Balance {
			return fmt.Errorf("%w: delegatable %d < %d", ErrInvalidContract, d, m.Balance)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.UnDelegateResourceContract:
		res, err := resCode(m.Resource)
		if err != nil {
			return err
		}
		if res == tvm.ResourceTronPower {
			return fmt.Errorf("%w: TRON_POWER cannot be undelegated", ErrInvalidContract)
		}
		recv, err := addrFromBytes(m.ReceiverAddress)
		if err != nil {
			return fmt.Errorf("%w: receiver_address: %v", ErrInvalidContract, err)
		}
		if m.Balance <= 0 {
			return fmt.Errorf("%w: undelegate balance %d <= 0", ErrInvalidContract, m.Balance)
		}
		if _, _, ok := db.DelegationV2Records(owner, toTronAddr(recv)); !ok {
			return fmt.Errorf("%w: delegated Resource does not exist", ErrInvalidContract)
		}
		if have := db.AvailableUnDelegateResource(owner, toTronAddr(recv), res); have < m.Balance {
			name := "delegatedFrozenBalance(BANDWIDTH)"
			if res == tvm.ResourceEnergy {
				name = "delegateFrozenBalance(Energy)"
			}
			return fmt.Errorf("%w: insufficient %s, request=%d, unlock_balance=%d", ErrInvalidContract, name, m.Balance, have)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.FreezeBalanceContract: // V1
		res, err := resCode(m.Resource)
		if err != nil {
			return err
		}
		_ = res
		if m.FrozenBalance <= 0 {
			return fmt.Errorf("%w: frozen balance %d <= 0", ErrInvalidContract, m.FrozenBalance)
		}
		if len(m.ReceiverAddress) > 0 {
			recv, err := addrFromBytes(m.ReceiverAddress)
			if err != nil {
				return fmt.Errorf("%w: receiver_address: %v", ErrInvalidContract, err)
			}
			if !db.Exist(toTronAddr(recv)) {
				return fmt.Errorf("%w: receiver %s", ErrAccountNotFound, recv.Base58())
			}
		}
		return p.requireBalance(pre, plan, m.FrozenBalance)

	case *core.UnfreezeBalanceContract: // V1
		res, err := resCode(m.Resource)
		if err != nil {
			return err
		}
		if res == tvm.ResourceTronPower {
			return fmt.Errorf("%w: V1 unfreeze does not support TRON_POWER", ErrInvalidContract)
		}
		if len(m.ReceiverAddress) > 0 {
			if _, err := addrFromBytes(m.ReceiverAddress); err != nil {
				return fmt.Errorf("%w: receiver_address: %v", ErrInvalidContract, err)
			}
		}
		return p.requireBalance(pre, plan, 0)

	case *core.VoteWitnessContract:
		if len(m.Votes) > 30 {
			return fmt.Errorf("%w: vote number %d > 30", ErrInvalidContract, len(m.Votes))
		}
		var total int64
		for _, v := range m.Votes {
			wa, err := addrFromBytes(v.VoteAddress)
			if err != nil {
				return fmt.Errorf("%w: vote_address: %v", ErrInvalidContract, err)
			}
			if v.VoteCount < 0 {
				return fmt.Errorf("%w: negative vote count", ErrInvalidContract)
			}
			if !db.IsSRCandidate(toTronAddr(wa)) {
				return fmt.Errorf("%w: witness %s not candidate", ErrInvalidContract, wa.Base58())
			}
			total += v.VoteCount
		}
		if power := db.TotalVoteCount(owner); total > power {
			return fmt.Errorf("%w: votes %d > tron power %d", ErrInvalidContract, total, power)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.WithdrawBalanceContract:
		return p.requireBalance(pre, plan, 0)

	case *core.WitnessCreateContract:
		if len(m.Url) == 0 || len(m.Url) > 1024 {
			return fmt.Errorf("%w: witness url length %d", ErrInvalidContract, len(m.Url))
		}
		if db.IsSRCandidate(owner) {
			return fmt.Errorf("%w: witness already exists", ErrInvalidContract)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.ParticipateAssetIssueContract, *core.UnfreezeAssetContract, *core.UpdateAssetContract,
		*core.SetAccountIdContract, *core.WitnessUpdateContract:
		return p.validateIssuerContract(pre, plan)

	case *core.AssetIssueContract:
		if err := p.validateAssetIssue(owner, m); err != nil {
			return err
		}
		return p.requireBalance(pre, plan, p.assetIssueFee())

	case *core.ProposalCreateContract:
		if len(m.Parameters) == 0 {
			return fmt.Errorf("%w: proposal parameters empty", ErrInvalidContract)
		}
		for k, v := range m.Parameters {
			if v < 0 {
				return fmt.Errorf("%w: bad proposal parameter %d=%d", ErrInvalidContract, k, v)
			}
		}
		return p.requireBalance(pre, plan, 0)

	case *core.ProposalApproveContract:
		pr, ok := p.proposalsSites[m.ProposalId]
		if !ok || pr.Deleted {
			return fmt.Errorf("%w: %d", ErrProposalNotFound, m.ProposalId)
		}
		if pr.Applied {
			return fmt.Errorf("%w: proposal %d already applied", ErrInvalidContract, m.ProposalId)
		}
		if !db.IsSRCandidate(owner) {
			return fmt.Errorf("%w: approver is not a witness candidate", ErrPermission)
		}
		return p.requireBalance(pre, plan, 0)

	case *core.ProposalDeleteContract:
		pr, ok := p.proposalsSites[m.ProposalId]
		if !ok || pr.Deleted {
			return fmt.Errorf("%w: %d", ErrProposalNotFound, m.ProposalId)
		}
		if pr.Proposer != pre.owner {
			return fmt.Errorf("%w: only proposer can delete proposal", ErrPermission)
		}
		if pr.Applied {
			return fmt.Errorf("%w: proposal %d already applied", ErrInvalidContract, m.ProposalId)
		}
		return p.requireBalance(pre, plan, 0)
	}
	return fmt.Errorf("%w: %s", ErrUnsupportedContract, pre.ctype.String())
}

func (p *Processor) validatePermissionUpdate(m *core.AccountPermissionUpdateContract) error {
	vp := func(pm *core.Permission, isActive bool) error {
		if pm == nil {
			return nil
		}
		if pm.Threshold <= 0 {
			return fmt.Errorf("%w: threshold %d <= 0", ErrInvalidContract, pm.Threshold)
		}
		if len(pm.Keys) == 0 {
			return fmt.Errorf("%w: permission has no keys", ErrInvalidContract)
		}
		seen := map[string]struct{}{}
		var sum int64
		for _, k := range pm.Keys {
			a, err := addrFromBytes(k.Address)
			if err != nil {
				return fmt.Errorf("%w: key address: %v", ErrInvalidContract, err)
			}
			if _, dup := seen[a.Hex()]; dup {
				return fmt.Errorf("%w: duplicate key %s", ErrInvalidContract, a.Base58())
			}
			seen[a.Hex()] = struct{}{}
			if k.Weight <= 0 {
				return fmt.Errorf("%w: key weight %d <= 0", ErrInvalidContract, k.Weight)
			}
			sum += k.Weight
		}
		if sum < pm.Threshold {
			return fmt.Errorf("%w: key weights %d < threshold %d", ErrInvalidContract, sum, pm.Threshold)
		}
		if isActive && len(pm.Operations) != 32 {
			return fmt.Errorf("%w: active operations length %d, want 32", ErrInvalidContract, len(pm.Operations))
		}
		return nil
	}
	if m.Owner == nil && m.Witness == nil && len(m.Actives) == 0 {
		// Empty update still charges the permission-update fee in java;
		// accept as a no-op permission write.
	}
	if err := vp(m.Owner, false); err != nil {
		return err
	}
	if err := vp(m.Witness, false); err != nil {
		return err
	}
	for _, a := range m.Actives {
		if err := vp(a, true); err != nil {
			return err
		}
	}
	return nil
}

func permToExt(pm *core.Permission) *state.PermissionExt {
	if pm == nil {
		return nil
	}
	out := &state.PermissionExt{
		Type: int32(pm.Type), ID: pm.Id, Name: pm.PermissionName,
		Threshold: pm.Threshold, ParentID: pm.ParentId,
		Operations: append([]byte(nil), pm.Operations...),
	}
	for _, k := range pm.Keys {
		a, err := addrFromBytes(k.Address)
		if err != nil {
			continue // validated earlier
		}
		out.Keys = append(out.Keys, state.PermissionKeyExt{Address: toTronAddr(a), Weight: k.Weight})
	}
	return out
}

// resolveAssetID parses a numeric TRC-10 id from AssetName, falling
// back to a name/abbr scan over issued assets (legacy V1 names).
func (p *Processor) resolveAssetID(name []byte) (int64, error) {
	if id, err := strconv.ParseInt(string(name), 10, 64); err == nil {
		if !p.db.TokenExists(id) {
			return 0, fmt.Errorf("%w: %d", ErrAssetNotFound, id)
		}
		return id, nil
	}
	for id := int64(1_000_001); id < 2_000_001; id++ {
		rec, ok := p.db.GetAssetIssue(id)
		if !ok {
			continue
		}
		if string(rec.Name) == string(name) || string(rec.Abbr) == string(name) {
			return id, nil
		}
	}
	return 0, fmt.Errorf("%w: %q", ErrAssetNotFound, string(name))
}

func (p *Processor) nextAssetID() int64 {
	for id := int64(1_000_001); ; id++ {
		if !p.db.TokenExists(id) {
			return id
		}
	}
}

// executeContract runs the (already validated) contract. Errors are
// hard: ProcessAt reverts the whole transaction snapshot.
func (p *Processor) executeContract(pre *prechecked, plan feePlan) (*execOutcome, error) {
	db := p.db
	owner := p.ownerTron(pre)
	out := okOutcome()
	switch m := pre.msg.(type) {
	case *core.TransferContract:
		to, _ := addrFromBytes(m.ToAddress)
		if !db.Exist(toTronAddr(to)) {
			db.CreateAccount(toTronAddr(to))
		}
		if plan.createExtra > 0 {
			p.burn(pre.owner, plan.createExtra)
			out.fee += plan.createExtra
		}
		db.AddBalance(owner, -m.Amount)
		db.AddBalance(toTronAddr(to), m.Amount)
		return out, nil

	case *core.TransferAssetContract:
		to, _ := addrFromBytes(m.ToAddress)
		id, err := p.resolveAssetID(m.AssetName)
		if err != nil {
			return nil, err
		}
		if !db.Exist(toTronAddr(to)) {
			db.CreateAccount(toTronAddr(to))
		}
		if plan.createExtra > 0 {
			p.burn(pre.owner, plan.createExtra)
			out.fee += plan.createExtra
		}
		db.AddTokenBalance(owner, id, -m.Amount)
		db.AddTokenBalance(toTronAddr(to), id, m.Amount)
		return out, nil

	case *core.AccountCreateContract:
		acct, _ := addrFromBytes(m.AccountAddress)
		db.CreateAccount(toTronAddr(acct))
		return out, nil

	case *core.AccountUpdateContract:
		name := append([]byte(nil), m.AccountName...)
		p.mutateAccountProto(pre.owner, func(acc *core.Account) { acc.AccountName = name })
		return out, nil

	case *core.AccountPermissionUpdateContract:
		cur, _ := db.GetPermissions(owner)
		perms := cur
		if m.Owner != nil {
			perms.Owner = permToExt(m.Owner)
		}
		if m.Witness != nil {
			perms.Witness = permToExt(m.Witness)
		}
		if m.Actives != nil {
			perms.Active = nil
			for _, a := range m.Actives {
				perms.Active = append(perms.Active, *permToExt(a))
			}
		}
		// StateDB.SetPermissions normalises ids: owner 0, witness 1,
		// actives 2,3,... in list order (see SetPermissions).
		db.SetPermissions(owner, perms)
		fee := p.updateAccountPermissionFee()
		p.burn(pre.owner, fee)
		out.fee += fee
		return out, nil

	case *core.CreateSmartContract:
		return p.executeCreate(pre, plan)

	case *core.TriggerSmartContract:
		return p.executeTrigger(pre, plan)

	case *core.UpdateSettingContract:
		addr, _ := addrFromBytes(m.ContractAddress)
		sc := db.ExportSmartContractProto(toTronAddr(addr))
		if sc == nil {
			return nil, fmt.Errorf("%w: %s", ErrContractNotFound, addr.Base58())
		}
		sc.ConsumeUserResourcePercent = m.ConsumeUserResourcePercent
		if err := db.ImportSmartContractProto(sc); err != nil {
			return nil, err
		}
		return out, nil

	case *core.UpdateEnergyLimitContract:
		addr, _ := addrFromBytes(m.ContractAddress)
		sc := db.ExportSmartContractProto(toTronAddr(addr))
		if sc == nil {
			return nil, fmt.Errorf("%w: %s", ErrContractNotFound, addr.Base58())
		}
		sc.OriginEnergyLimit = m.OriginEnergyLimit
		if err := db.ImportSmartContractProto(sc); err != nil {
			return nil, err
		}
		return out, nil

	case *core.ClearABIContract:
		addr, _ := addrFromBytes(m.ContractAddress)
		if err := db.ClearABI(toTronAddr(addr)); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		return out, nil

	case *core.FreezeBalanceV2Contract:
		res, _ := resCode(m.Resource)
		if err := db.FreezeBalanceV2(owner, m.FrozenBalance, res); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		return out, nil

	case *core.UnfreezeBalanceV2Contract:
		res, _ := resCode(m.Resource)
		withdrawn, err := db.UnfreezeBalanceV2(owner, m.UnfreezeBalance, res)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		out.unfreezeAmount = m.UnfreezeBalance
		out.withdrawExpireAmount = withdrawn
		return out, nil

	case *core.WithdrawExpireUnfreezeContract:
		amt, err := db.WithdrawExpireUnfreeze(owner)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		out.withdrawExpireAmount = amt
		return out, nil

	case *core.CancelAllUnfreezeV2Contract:
		withdrawn, err := db.CancelAllUnfreezeV2(owner)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		out.withdrawExpireAmount = withdrawn
		if withdrawn != 0 {
			out.cancelUnfreeze = map[string]int64{"withdrawn": withdrawn}
		}
		return out, nil

	case *core.DelegateResourceContract:
		res, _ := resCode(m.Resource)
		recv, _ := addrFromBytes(m.ReceiverAddress)
		var expire int64
		if m.Lock {
			expire = db.BlockTimestamp() + p.delegateLockPeriod(m)*blockIntervalMs
		}
		if err := db.DelegateResourceWithLock(owner, toTronAddr(recv), m.Balance, res, expire); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		return out, nil

	case *core.UnDelegateResourceContract:
		res, _ := resCode(m.Resource)
		recv, _ := addrFromBytes(m.ReceiverAddress)
		if err := db.UnlockExpiredDelegation(owner, toTronAddr(recv)); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		if err := db.UnDelegateResource(owner, toTronAddr(recv), m.Balance, res); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		return out, nil

	case *core.FreezeBalanceContract:
		res, _ := resCode(m.Resource)
		expire := db.BlockTimestamp() + m.FrozenDuration*86_400_000
		recv := owner
		if len(m.ReceiverAddress) > 0 {
			r, err := addrFromBytes(m.ReceiverAddress)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
			}
			recv = toTronAddr(r)
		}
		var err error
		if recv == owner {
			err = db.FreezeV1(owner, m.FrozenBalance, res, expire)
		} else {
			err = db.DelegateV1(owner, recv, m.FrozenBalance, res, expire)
		}
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		return out, nil

	case *core.UnfreezeBalanceContract:
		res, _ := resCode(m.Resource)
		recv := owner
		if len(m.ReceiverAddress) > 0 {
			r, err := addrFromBytes(m.ReceiverAddress)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
			}
			recv = toTronAddr(r)
		}
		if err := db.Unfreeze(owner, recv, res); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		return out, nil

	case *core.VoteWitnessContract:
		votes := make([]tvm.Vote, 0, len(m.Votes))
		for _, v := range m.Votes {
			wa, _ := addrFromBytes(v.VoteAddress)
			votes = append(votes, tvm.Vote{Witness: toTronAddr(wa), Count: v.VoteCount})
		}
		if err := db.VoteWitness(owner, votes); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		return out, nil

	case *core.WithdrawBalanceContract:
		amt, err := db.WithdrawReward(owner)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidContract, err)
		}
		out.withdrawAmount = amt
		return out, nil

	case *core.WitnessCreateContract:
		prev := db.ReceivedVoteCount(owner)
		db.RegisterWitness(owner, prev)
		db.PutWitnessRecord(state.WitnessRecord{
			Address: owner, IsCandidate: true, VoteCount: prev,
			URL: append([]byte(nil), m.Url...),
		})
		return out, nil

	case *core.AssetIssueContract:
		id := p.nextAssetID()
		var frozen []state.FrozenSupply
		for _, f := range m.FrozenSupply {
			frozen = append(frozen, state.FrozenSupply{FrozenAmount: f.FrozenAmount, FrozenDays: f.FrozenDays})
		}
		db.PutAssetIssue(state.AssetIssue{
			ID: id, Owner: owner,
			Name: append([]byte(nil), m.Name...), Abbr: append([]byte(nil), m.Abbr...),
			TotalSupply: m.TotalSupply, FrozenSupply: frozen,
			TrxNum: m.TrxNum, Precision: m.Precision, Num: m.Num,
			StartTime: m.StartTime, EndTime: m.EndTime, Order: m.Order, VoteScore: m.VoteScore,
			Description: append([]byte(nil), m.Description...), Url: append([]byte(nil), m.Url...),
			FreeAssetNetLimit: m.FreeAssetNetLimit, PublicFreeAssetNetLimit: m.PublicFreeAssetNetLimit,
			PublicFreeNetUsage: m.PublicFreeAssetNetUsage, PublicLatestFreeNetTime: m.PublicLatestFreeNetTime,
		})
		fee := p.assetIssueFee()
		p.burn(pre.owner, fee)
		out.fee += fee
		out.assetIssueID = strconv.FormatInt(id, 10)
		p.issueSupply(pre.owner, id, m)
		return out, nil

	case *core.ParticipateAssetIssueContract, *core.UnfreezeAssetContract, *core.UpdateAssetContract,
		*core.SetAccountIdContract, *core.WitnessUpdateContract:
		return p.executeIssuerContract(pre)

	case *core.ProposalCreateContract:
		id := p.nextProposalID
		p.nextProposalID++
		params := make(map[int64]int64, len(m.Parameters))
		for k, v := range m.Parameters {
			params[k] = v
		}
		p.proposalsSites[id] = &proposal{
			ID: id, Proposer: pre.owner, Params: params,
			Approvals: map[tron.Address]bool{},
		}
		return out, nil

	case *core.ProposalApproveContract:
		pr := p.proposalsSites[m.ProposalId]
		if pr == nil {
			return nil, fmt.Errorf("%w: %d", ErrProposalNotFound, m.ProposalId)
		}
		if m.IsAddApproval {
			pr.Approvals[pre.owner] = true
		} else {
			delete(pr.Approvals, pre.owner)
		}
		if m.IsAddApproval && int64(len(pr.Approvals)) >= p.cfg.ProposalApprovals && !pr.Applied {
			keys := make([]int64, 0, len(pr.Params))
			for k := range pr.Params {
				keys = append(keys, k)
			}
			sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
			for _, k := range keys {
				db.SetChainParameter(proposalParamName(k), pr.Params[k])
			}
			pr.Applied = true
		}
		return out, nil

	case *core.ProposalDeleteContract:
		pr := p.proposalsSites[m.ProposalId]
		if pr == nil {
			return nil, fmt.Errorf("%w: %d", ErrProposalNotFound, m.ProposalId)
		}
		pr.Deleted = true
		return out, nil
	}
	return nil, fmt.Errorf("%w: %s", ErrUnsupportedContract, pre.ctype.String())
}

// proposalParamName maps java-tron ProposalUtil.ProposalType codes to
// chain-parameter names for the instant-apply subset; unknown codes
// are stored under a synthetic key.
func proposalParamName(code int64) string {
	switch code {
	case 2:
		return "CREATE_ACCOUNT_FEE"
	case 3:
		return "TRANSACTION_FEE"
	case 11:
		return "ENERGY_FEE"
	case 23:
		return "MULTI_SIGN_FEE"
	case 68:
		return "MEMO_FEE"
	default:
		return "PROPOSAL_" + strconv.FormatInt(code, 10)
	}
}
