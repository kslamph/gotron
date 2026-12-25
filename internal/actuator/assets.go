package actuator

// TRC-10 issuer contracts, SetAccountId and WitnessUpdate, following the
// java-tron actuators under allowSameTokenName = 1: a token is addressed by
// its decimal id. "Now" is the block context timestamp, as in the other
// native contracts.

import (
	"fmt"
	"math"
	"strconv"

	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

const (
	frozenPeriodMs = 86_400_000 // java FROZEN_PERIOD

	// java TransactionUtil limits.
	maxURLLen         = 256
	maxDescriptionLen = 200
	minAccountIDLen   = 8
	maxAccountIDLen   = 32
)

func (p *Processor) maxFrozenSupplyNumber() int64 {
	return p.paramOr(10, "MAX_FROZEN_SUPPLY_NUMBER", "maxFrozenSupplyNumber", "getMaxFrozenSupplyNumber")
}

func (p *Processor) minFrozenSupplyTime() int64 {
	return p.paramOr(1, "MIN_FROZEN_SUPPLY_TIME", "minFrozenSupplyTime", "getMinFrozenSupplyTime")
}

func (p *Processor) maxFrozenSupplyTime() int64 {
	return p.paramOr(3652, "MAX_FROZEN_SUPPLY_TIME", "maxFrozenSupplyTime", "getMaxFrozenSupplyTime")
}

func (p *Processor) oneDayNetLimit() int64 {
	return p.paramOr(57_600_000_000, "ONE_DAY_NET_LIMIT", "oneDayNetLimit", "getOneDayNetLimit")
}

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidContract}, args...)...)
}

func validURL(b []byte) bool { return len(b) > 0 && len(b) <= maxURLLen }

func validAccountID(id []byte) bool {
	if len(id) < minAccountIDLen || len(id) > maxAccountIDLen {
		return false
	}
	for _, c := range id {
		if c < '!' || c > '~' {
			return false
		}
	}
	return true
}

// assetByKey looks a token up as java's AssetIssueV2Store does: the key is
// the exact decimal id.
func (p *Processor) assetByKey(key []byte) (state.AssetIssue, error) {
	id, err := strconv.ParseInt(string(key), 10, 64)
	if err == nil && strconv.FormatInt(id, 10) == string(key) {
		if rec, ok := p.db.GetAssetIssue(id); ok {
			return rec, nil
		}
	}
	return state.AssetIssue{}, fmt.Errorf("%w: %q", ErrAssetNotFound, key)
}

// issuedAsset returns the token the account issued.
func (p *Processor) issuedAsset(owner state.TronAddr) (state.AssetIssue, error) {
	id := p.db.ExportAccountProto(owner).GetAssetIssued_ID()
	if len(id) == 0 {
		return state.AssetIssue{}, invalidf("account has not issued any asset")
	}
	return p.assetByKey(id)
}

// validateAssetIssue holds the checks the frozen supply and the issuer
// contracts depend on; java's name, time-window and URL checks are not made.
func (p *Processor) validateAssetIssue(owner state.TronAddr, m *core.AssetIssueContract) error {
	if len(m.Name) == 0 || len(m.Abbr) == 0 {
		return invalidf("asset name/abbr empty")
	}
	if m.TotalSupply <= 0 {
		return invalidf("total supply %d <= 0", m.TotalSupply)
	}
	if m.Precision < 0 || m.Precision > 6 {
		return invalidf("precision %d out of [0,6]", m.Precision)
	}
	if m.TrxNum <= 0 {
		return invalidf("trx_num %d <= 0", m.TrxNum)
	}
	if m.Num <= 0 {
		return invalidf("num %d <= 0", m.Num)
	}
	if int64(len(m.FrozenSupply)) > p.maxFrozenSupplyNumber() {
		return invalidf("frozen supply list length is too long")
	}
	remain := m.TotalSupply
	minDays, maxDays := p.minFrozenSupplyTime(), p.maxFrozenSupplyTime()
	for _, f := range m.FrozenSupply {
		if f.FrozenAmount <= 0 {
			return invalidf("frozen supply must be greater than 0")
		}
		if f.FrozenAmount > remain {
			return invalidf("frozen supply cannot exceed total supply")
		}
		if f.FrozenDays < minDays || f.FrozenDays > maxDays {
			return invalidf("frozen duration %d days out of [%d,%d]", f.FrozenDays, minDays, maxDays)
		}
		if f.FrozenDays > math.MaxInt64/frozenPeriodMs || m.StartTime > math.MaxInt64-f.FrozenDays*frozenPeriodMs {
			return invalidf("start time and frozen days would overflow the expire time")
		}
		remain -= f.FrozenAmount
	}
	acc := p.db.ExportAccountProto(owner)
	if len(acc.GetAssetIssuedName()) > 0 || len(acc.GetAssetIssued_ID()) > 0 {
		return invalidf("an account can only issue one asset")
	}
	return nil
}

// issueSupply records the issuer: the frozen tranches are withheld from its
// balance until UnfreezeAsset releases them.
func (p *Processor) issueSupply(owner tron.Address, id int64, m *core.AssetIssueContract) {
	liquid := m.TotalSupply
	var frozen []*core.Account_Frozen
	for _, f := range m.FrozenSupply {
		liquid -= f.FrozenAmount
		frozen = append(frozen, &core.Account_Frozen{
			FrozenBalance: f.FrozenAmount,
			ExpireTime:    m.StartTime + f.FrozenDays*frozenPeriodMs,
		})
	}
	p.db.AddTokenBalance(toTronAddr(owner), id, liquid)
	idBytes := []byte(strconv.FormatInt(id, 10))
	name := append([]byte(nil), m.Name...)
	p.mutateAccountProto(owner, func(acc *core.Account) {
		acc.AssetIssued_ID = idBytes
		acc.AssetIssuedName = name
		acc.FrozenSupply = append(acc.FrozenSupply, frozen...)
	})
}

// exchangeAmount is java's floorDiv(multiplyExact(amount, num), trxNum) for
// a positive amount.
func exchangeAmount(amount int64, num, trxNum int32) (int64, error) {
	if trxNum <= 0 || num <= 0 {
		return 0, invalidf("can not process the exchange: price %d/%d", num, trxNum)
	}
	if amount > math.MaxInt64/int64(num) {
		return 0, invalidf("long overflow")
	}
	v := amount * int64(num) / int64(trxNum)
	if v <= 0 {
		return 0, invalidf("can not process the exchange")
	}
	return v, nil
}

// validateIssuerContract is the read-only phase of the contracts in this file.
func (p *Processor) validateIssuerContract(pre *prechecked, plan feePlan) error {
	db := p.db
	owner := p.ownerTron(pre)
	now := db.BlockTimestamp()
	switch m := pre.msg.(type) {
	case *core.ParticipateAssetIssueContract:
		to, err := addrFromBytes(m.ToAddress)
		if err != nil {
			return invalidf("to_address: %v", err)
		}
		if m.Amount <= 0 {
			return invalidf("amount %d <= 0", m.Amount)
		}
		if to == pre.owner {
			return invalidf("cannot participate asset issue yourself")
		}
		// Not requireBalance: amount+fees may overflow (java addExact).
		if bal := db.GetBalance(owner); m.Amount > bal-plan.preFees() {
			return fmt.Errorf("%w: balance %d < amount %d plus fees", ErrInsufficientBalance, bal, m.Amount)
		}
		asset, err := p.assetByKey(m.AssetName)
		if err != nil {
			return err
		}
		if asset.Owner != toTronAddr(to) {
			return invalidf("the asset is not issued by %s", to.Base58())
		}
		if now >= asset.EndTime || now < asset.StartTime {
			return invalidf("no longer valid period")
		}
		got, err := exchangeAmount(m.Amount, asset.Num, asset.TrxNum)
		if err != nil {
			return err
		}
		if !db.Exist(toTronAddr(to)) {
			return fmt.Errorf("%w: to account %s", ErrAccountNotFound, to.Base58())
		}
		if bal := db.GetTokenBalance(toTronAddr(to), asset.ID); bal < got {
			return fmt.Errorf("%w: asset balance %d < %d", ErrInsufficientBalance, bal, got)
		}
		return nil

	case *core.UnfreezeAssetContract:
		acc := db.ExportAccountProto(owner)
		if len(acc.GetFrozenSupply()) == 0 {
			return invalidf("no frozen supply balance")
		}
		if len(acc.GetAssetIssued_ID()) == 0 {
			return invalidf("this account has not issued any asset")
		}
		for _, f := range acc.FrozenSupply {
			if f.ExpireTime <= now {
				return p.requireBalance(pre, plan, 0)
			}
		}
		return invalidf("it's not time to unfreeze asset supply")

	case *core.UpdateAssetContract:
		if _, err := p.issuedAsset(owner); err != nil {
			return err
		}
		if !validURL(m.Url) {
			return invalidf("invalid url")
		}
		if len(m.Description) > maxDescriptionLen {
			return invalidf("invalid description")
		}
		limit := p.oneDayNetLimit()
		if m.NewLimit < 0 || m.NewLimit >= limit {
			return invalidf("invalid FreeAssetNetLimit")
		}
		if m.NewPublicLimit < 0 || m.NewPublicLimit >= limit {
			return invalidf("invalid PublicFreeAssetNetLimit")
		}
		return p.requireBalance(pre, plan, 0)

	case *core.SetAccountIdContract:
		if !validAccountID(m.AccountId) {
			return invalidf("invalid accountId")
		}
		if len(db.ExportAccountProto(owner).GetAccountId()) > 0 {
			return invalidf("this account id already set")
		}
		if _, taken := db.AccountByID(m.AccountId); taken {
			return invalidf("this id has existed")
		}
		return p.requireBalance(pre, plan, 0)

	case *core.WitnessUpdateContract:
		if !validURL(m.UpdateUrl) {
			return invalidf("invalid url")
		}
		if !db.IsSRCandidate(owner) {
			return invalidf("witness does not exist")
		}
		return p.requireBalance(pre, plan, 0)
	}
	return fmt.Errorf("%w: %s", ErrUnsupportedContract, pre.ctype.String())
}

// executeIssuerContract applies a validated contract of this file. None of
// them charges a contract fee.
func (p *Processor) executeIssuerContract(pre *prechecked) (*execOutcome, error) {
	db := p.db
	owner := p.ownerTron(pre)
	switch m := pre.msg.(type) {
	case *core.ParticipateAssetIssueContract:
		to, err := addrFromBytes(m.ToAddress)
		if err != nil {
			return nil, invalidf("to_address: %v", err)
		}
		asset, err := p.assetByKey(m.AssetName)
		if err != nil {
			return nil, err
		}
		got, err := exchangeAmount(m.Amount, asset.Num, asset.TrxNum)
		if err != nil {
			return nil, err
		}
		db.AddBalance(owner, -m.Amount)
		db.AddBalance(toTronAddr(to), m.Amount)
		db.AddTokenBalance(toTronAddr(to), asset.ID, -got)
		db.AddTokenBalance(owner, asset.ID, got)

	case *core.UnfreezeAssetContract:
		asset, err := p.issuedAsset(owner)
		if err != nil {
			return nil, err
		}
		now := db.BlockTimestamp()
		var released int64
		p.mutateAccountProto(pre.owner, func(acc *core.Account) {
			var kept []*core.Account_Frozen
			for _, f := range acc.FrozenSupply {
				if f.ExpireTime <= now {
					released += f.FrozenBalance
				} else {
					kept = append(kept, f)
				}
			}
			acc.FrozenSupply = kept
		})
		db.AddTokenBalance(owner, asset.ID, released)

	case *core.UpdateAssetContract:
		asset, err := p.issuedAsset(owner)
		if err != nil {
			return nil, err
		}
		asset.FreeAssetNetLimit = m.NewLimit
		asset.PublicFreeAssetNetLimit = m.NewPublicLimit
		asset.Url = append([]byte(nil), m.Url...)
		asset.Description = append([]byte(nil), m.Description...)
		db.PutAssetIssue(asset)

	case *core.SetAccountIdContract:
		if err := db.SetAccountID(owner, m.AccountId); err != nil {
			return nil, err
		}

	case *core.WitnessUpdateContract:
		if err := db.SetWitnessURL(owner, m.UpdateUrl); err != nil {
			return nil, err
		}

	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedContract, pre.ctype.String())
	}
	return okOutcome(), nil
}
