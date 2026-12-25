package actuator

import (
	"math"
	"math/big"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// Chain-parameter access. StateDB.ChainParameters is a plain
// map[string]int64 whose keys depend on the seed source (java-tron
// DynamicPropertiesStore uses UPPER_SNAKE names; forkfetch passes the
// upstream JSON keys through; the helpers accept several spellings).
// paramOr tries every alias, in order, then falls back to a documented
// java-tron default.

func (p *Processor) paramValue(keys ...string) (int64, bool) {
	params := p.db.ChainParameters()
	for _, k := range keys {
		if v, ok := params[k]; ok {
			return v, true
		}
	}
	return 0, false
}

func (p *Processor) paramOr(def int64, keys ...string) int64 {
	if v, ok := p.paramValue(keys...); ok {
		return v
	}
	return def
}

// feeParamOr is paramOr floored at 0 (P2-1): a negative fee/rate parameter
// seeded directly into state (bypassing the devchain admin guard) must
// never mint SUN, so fee reads clamp to >= 0.
func (p *Processor) feeParamOr(def int64, keys ...string) int64 {
	if v, ok := p.paramValue(keys...); ok {
		if v < 0 {
			return 0
		}
		return v
	}
	return def
}

func (p *Processor) maxFeeLimit() int64 {
	return p.paramOr(15_000_000_000, "MAX_FEE_LIMIT", "maxFeeLimit", "getMaxFeeLimit")
}

func (p *Processor) maxTxSize() int64 {
	return p.paramOr(500*1024, "MAX_TX_SIZE", "maxTxSize", "getMaxTransactionSize")
}

// transactionFeePerByte: java genesis default is 10 SUN/byte
// (DynamicPropertiesStore.DEFAULT_TRANSACTION_FEE, raised by committee
// to 1000 on mainnet); the default here is the current 1000.
func (p *Processor) transactionFeePerByte() int64 {
	return p.feeParamOr(1000, "TRANSACTION_FEE", "transactionFee", "getTransactionFee")
}

func (p *Processor) multiSignFee() int64 {
	return p.feeParamOr(1_000_000, "MULTI_SIGN_FEE", "multiSignFee", "getMultiSignFee")
}

// memoFee is java-tron's flat per-transaction memo fee
// (Manager.consumeMemoFee charges getMemoFee() once when data is
// non-empty, NOT per byte).
func (p *Processor) memoFee() int64 {
	return p.feeParamOr(1000, "MEMO_FEE", "memoFee", "getMemoFee")
}

func (p *Processor) createAccountFee() int64 {
	return p.feeParamOr(100_000, "CREATE_ACCOUNT_FEE", "createAccountFee", "getCreateAccountFee")
}

func (p *Processor) createNewAccountFeeInSystem() int64 {
	return p.feeParamOr(0, "CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT", "createNewAccountFeeInSystemContract", "getCreateNewAccountFeeInSystemContract")
}

func (p *Processor) createNewAccountBandwidthRate() int64 {
	return p.feeParamOr(1, "CREATE_NEW_ACCOUNT_BANDWIDTH_RATE", "createNewAccountBandwidthRate", "getCreateNewAccountBandwidthRate")
}

func (p *Processor) updateAccountPermissionFee() int64 {
	return p.feeParamOr(100_000_000, "UPDATE_ACCOUNT_PERMISSION_FEE", "updateAccountPermissionFee", "getUpdateAccountPermissionFee")
}

func (p *Processor) assetIssueFee() int64 {
	return p.feeParamOr(1_024_000_000, "ASSET_ISSUE_FEE", "assetIssueFee", "getAssetIssueFee")
}

// energyFee is SUN per energy unit: chain-parameter override first,
// then the StateDB BASEFEE (devchain seeds it to the java default 100;
// the standalone StateDB default is 210 when nothing seeds it).
func (p *Processor) energyFee() int64 {
	// P2-1: a zero/negative seeded energy fee falls through to the
	// StateDB fee / default instead of producing negative burns.
	if v, ok := p.paramValue("energyFee", "ENERGY_FEE", "getEnergyFee"); ok && v > 0 {
		return v
	}
	if v := p.db.EnergyFee(); v > 0 {
		return v
	}
	return 100
}

// Devnet resource conversion rates. Java computes per-account limits
// from global limits/weights (totalNetLimit/totalNetWeight); a fresh
// devchain has no meaningful globals, so the actuator uses a
// proportional per-TRX model: frozen SUN / 1e6 (whole TRX) times the
// bytes/energy granted per TRX. Defaults: 1000 bandwidth bytes/TRX and
// 100 energy/TRX (configurable via chain parameters). The state layer
// records consumption in NetUsage/EnergyUsage (see consumeBandwidth /
// chargeEnergy), so the model is internally consistent and testable.
func (p *Processor) bandwidthPerTRX() int64 {
	return p.paramOr(1000, "bandwidthPerTRX", "BANDWIDTH_PER_TRX")
}

func (p *Processor) energyPerTRX() int64 {
	return p.paramOr(100, "energyPerTRX", "ENERGY_PER_TRX")
}

func mulCap(a, b int64) int64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > 0 && b > 0 && a > math.MaxInt64/b {
		return math.MaxInt64
	}
	if a < 0 && b < 0 && a < math.MaxInt64/b {
		return math.MaxInt64
	}
	return a * b
}

func mulDiv64(a, b, den int64) int64 {
	if den == 0 {
		return 0
	}
	v := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	v.Quo(v, big.NewInt(den))
	if !v.IsInt64() {
		if v.Sign() < 0 {
			return math.MinInt64
		}
		return math.MaxInt64
	}
	return v.Int64()
}

// --- tx size / fee plan ---

const bandwidthResultOverhead = 64 // Constant.MAX_RESULT_SIZE_IN_TX

func txBytes(tx *core.Transaction) int64 {
	cp, ok := proto.Clone(tx).(*core.Transaction)
	if !ok {
		return int64(proto.Size(tx)) + bandwidthResultOverhead
	}
	cp.Ret = nil
	return int64(proto.Size(cp)) + bandwidthResultOverhead
}

type feePlan struct {
	bytes       int64
	netUsage    int64 // staked bandwidth to consume
	netFee      int64 // SUN burned for bandwidth
	multiFee    int64
	memoFee     int64
	createExtra int64 // CreateNewAccountFeeInSystemContract (Transfer/TransferAsset to new acct)
}

func (f feePlan) preFees() int64 { return f.netFee + f.multiFee + f.memoFee }

func (p *Processor) computeFeePlan(pre *prechecked) feePlan {
	plan := feePlan{bytes: txBytes(pre.tx)}
	if pre.local {
		plan.bytes += LocalSignatureSize
	}
	if len(pre.tx.RawData.Data) > 0 {
		plan.memoFee = p.memoFee()
	}
	if len(pre.tx.Signature) > 1 {
		// java Manager.consumeMultiSignFee: only when signatureCount > 1.
		plan.multiFee = p.multiSignFee()
	}
	ownerTron := toTronAddr(pre.owner)
	avail := p.stakedBandwidthAvailable(pre.owner)
	isNew, _ := p.newAccountTarget(pre)
	if isNew {
		need := mulCap(plan.bytes, p.createNewAccountBandwidthRate())
		if avail >= need {
			plan.netUsage = need
		} else {
			plan.netFee = p.createAccountFee()
		}
		switch pre.ctype {
		case core.Transaction_Contract_TransferContract, core.Transaction_Contract_TransferAssetContract:
			plan.createExtra = p.createNewAccountFeeInSystem()
		}
		return plan
	}
	if avail >= plan.bytes {
		plan.netUsage = plan.bytes
	} else {
		plan.netFee = mulCap(plan.bytes, p.transactionFeePerByte())
	}
	_ = ownerTron
	return plan
}

// newAccountTarget reports whether this contract creates an account
// (BandwidthProcessor.contractCreateNewAccount): AccountCreateContract
// always; Transfer/TransferAsset when the recipient is absent.
func (p *Processor) newAccountTarget(pre *prechecked) (bool, bool) {
	switch m := pre.msg.(type) {
	case *core.AccountCreateContract:
		_ = m
		return true, true
	case *core.TransferContract:
		to, err := addrFromBytes(m.ToAddress)
		if err != nil {
			return false, false
		}
		return !p.db.Exist(toTronAddr(to)), true
	case *core.TransferAssetContract:
		to, err := addrFromBytes(m.ToAddress)
		if err != nil {
			return false, false
		}
		return !p.db.Exist(toTronAddr(to)), true
	}
	return false, false
}

// --- staked resource views / consumption ---

func (p *Processor) slotNow() int64 {
	// Slot = block timestamp / 3s. StateDB's own recovery uses
	// (ts-genesis)/3s; the actuator only needs a monotonic stamp for
	// its own NetUsage/EnergyUsage accounting (documented in report).
	return p.db.BlockTimestamp() / 3000
}

func (p *Processor) accountProto(addr tron.Address) *core.Account {
	return p.db.ExportAccountProto(toTronAddr(addr))
}

func (p *Processor) stakedBandwidthAvailable(owner tron.Address) int64 {
	total := p.db.TotalResource(toTronAddr(owner), 0) // SUN, V1+V2+acquired
	avail := mulCap(total/1_000_000, p.bandwidthPerTRX())
	if acc := p.accountProto(owner); acc != nil {
		avail -= acc.NetUsage
	}
	if avail < 0 {
		return 0
	}
	return avail
}

func (p *Processor) stakedEnergyAvailable(owner tron.Address) int64 {
	total := p.db.TotalResource(toTronAddr(owner), 1) // SUN, V1+V2+acquired
	avail := mulCap(total/1_000_000, p.energyPerTRX())
	if acc := p.accountProto(owner); acc != nil && acc.AccountResource != nil {
		avail -= acc.AccountResource.EnergyUsage
	}
	if avail < 0 {
		return 0
	}
	return avail
}

// mutateAccountProto applies fn to the account's proto form and writes
// it back through the journaled StateDB proto import. This is the
// actuator's only path to NetUsage/EnergyUsage/Name-style fields,
// which have no typed StateDB mutators.
func (p *Processor) mutateAccountProto(addr tron.Address, fn func(*core.Account)) {
	acc := p.accountProto(addr)
	if acc == nil {
		p.db.CreateAccount(toTronAddr(addr))
		acc = p.accountProto(addr)
		if acc == nil {
			return
		}
	}
	fn(acc)
	_ = p.db.ImportAccountProto(acc)
}

func (p *Processor) consumeBandwidth(owner tron.Address, bytes int64) {
	if bytes <= 0 {
		return
	}
	slot := p.slotNow()
	p.mutateAccountProto(owner, func(acc *core.Account) {
		acc.NetUsage += bytes
		acc.LatestConsumeTime = slot
	})
}

// consumeStakedEnergy credits up to `used` units against addr's staked
// (frozen) energy and returns how many were actually taken.
func (p *Processor) consumeStakedEnergy(addr tron.Address, used int64) int64 {
	if used <= 0 {
		return 0
	}
	avail := p.stakedEnergyAvailable(addr)
	stakedUsed := used
	if avail < stakedUsed {
		stakedUsed = avail
	}
	if stakedUsed > 0 {
		slot := p.slotNow()
		p.mutateAccountProto(addr, func(acc *core.Account) {
			if acc.AccountResource == nil {
				acc.AccountResource = &core.Account_AccountResource{}
			}
			acc.AccountResource.EnergyUsage += stakedUsed
			acc.AccountResource.LatestConsumeTimeForEnergy = slot
		})
	}
	return stakedUsed
}

// chargeStakedEnergyOnly consumes staked energy without ever burning
// liquid TRX (P1-3: the contract origin's share). Returns the units taken.
func (p *Processor) chargeStakedEnergyOnly(addr tron.Address, used int64) int64 {
	return p.consumeStakedEnergy(addr, used)
}

// chargeEnergy consumes up to `used` energy units: staked energy first
// (EnergyUsage credited), the remainder burned at energyFee SUN/unit
// from the account balance (capped at the available balance). Returns
// the SUN burned.
func (p *Processor) chargeEnergy(addr tron.Address, used int64) int64 {
	if used <= 0 {
		return 0
	}
	stakedUsed := p.consumeStakedEnergy(addr, used)
	burnUnits := used - stakedUsed
	if burnUnits <= 0 {
		return 0
	}
	burn := mulCap(burnUnits, p.energyFee())
	if bal := p.db.GetBalance(toTronAddr(addr)); burn > bal {
		burn = bal
		if burn < 0 {
			burn = 0
		}
	}
	if burn > 0 {
		p.db.AddBalance(toTronAddr(addr), -burn)
	}
	return burn
}

func (p *Processor) burn(addr tron.Address, amount int64) {
	if amount > 0 {
		p.db.AddBalance(toTronAddr(addr), -amount)
	}
}
