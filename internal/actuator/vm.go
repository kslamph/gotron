package actuator

import (
	"errors"
	"fmt"
	"math"

	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/internal/zksnark"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// DefaultSimulateEnergyLimit caps SimulateCall/EstimateEnergy runs.
const DefaultSimulateEnergyLimit int64 = 10_000_000

func (p *Processor) tvmConfig() tvm.Config {
	var cfg tvm.Config
	if p.cfg.TVMConfig != nil {
		cfg = *p.cfg.TVMConfig
	} else {
		cfg = tvm.DefaultConfig()
	}
	if p.cfg.ZkSnark != nil {
		cfg.ZkSnark = p.cfg.ZkSnark
	} else if cfg.ZkSnark == nil {
		cfg.ZkSnark = zksnark.DefaultVerifier()
	}
	return cfg
}

func checkTokenRules(tokenID, tokenValue, value int64) error {
	if value < 0 || tokenValue < 0 {
		return fmt.Errorf("%w: negative call value/token value", ErrInvalidContract)
	}
	// java checkTokenValueAndId / tvm rootTransfer rule.
	if (tokenID != 0 && tokenID <= 1_000_000) || (tokenValue > 0 && tokenID == 0) {
		return fmt.Errorf("%w: invalid token id/value (%d/%d)", ErrInvalidContract, tokenID, tokenValue)
	}
	return nil
}

type vmBudget struct {
	limit       int64
	percent     int64 // consume_user_resource_percent (caller share)
	originLimit int64
	origin      tron.Address
}

// callerEnergyLimit is the caller's own energy allowance: staked energy
// plus the TRX-backed portion capped by fee_limit AND by the liquid
// balance spendable on energy (P1-2: java-tron
// getAccountEnergyLimitWithFixRatio bounds the burnable TRX at
// max(balance-callValue, 0), so a 1-TRX account with a huge fee_limit
// cannot execute energy it cannot pay for.
func (p *Processor) callerEnergyLimit(pre *prechecked, callValue int64) int64 {
	staked := p.stakedEnergyAvailable(pre.owner)
	fee := p.energyFee()
	if fee <= 0 {
		return staked
	}
	spendable := p.db.GetBalance(toTronAddr(pre.owner)) - callValue
	if spendable < 0 {
		spendable = 0
	}
	feeLimit := pre.tx.RawData.FeeLimit
	if feeLimit < 0 {
		feeLimit = 0
	}
	trxBacked := min(feeLimit, spendable) / fee
	limit := staked + trxBacked
	if limit < 0 {
		limit = 0
	}
	return limit
}

// energyBudget is the total VM energy limit for a create/trigger:
// the caller's allowance plus, when a distinct origin funds a share
// (percent < 100), the origin's contribution capped at
// min(origin_energy_limit, origin's available staked energy) (P1-3:
// the origin never burns liquid TRX for a third party's call), further
// scaled by callerLimit*(100-percent)/percent as in java-tron's
// getTotalEnergyLimitWithFixRatio when percent > 0.
func (p *Processor) energyBudget(pre *prechecked, callValue, percent, originLimit int64, origin tron.Address) vmBudget {
	callerLimit := p.callerEnergyLimit(pre, callValue)
	limit := callerLimit
	if percent < 100 && origin != pre.owner {
		creator := min(originLimit, p.stakedEnergyAvailable(origin))
		if creator < 0 {
			creator = 0
		}
		if percent > 0 {
			if scaled := mulDiv64(callerLimit, 100-percent, percent); scaled < creator {
				creator = scaled
			}
		}
		limit += creator
	}
	if limit < 0 {
		limit = 0
	}
	return vmBudget{limit: limit, percent: percent, originLimit: originLimit, origin: origin}
}

func (p *Processor) validateCreate(pre *prechecked, plan feePlan) error {
	m := pre.msg.(*core.CreateSmartContract)
	if m.NewContract == nil {
		return fmt.Errorf("%w: missing new_contract", ErrInvalidContract)
	}
	origin, err := addrFromBytes(m.NewContract.OriginAddress)
	if err != nil {
		return fmt.Errorf("%w: origin_address: %v", ErrInvalidContract, err)
	}
	if origin != pre.owner {
		return fmt.Errorf("%w: owner_address != origin_address", ErrInvalidContract)
	}
	percent := m.NewContract.ConsumeUserResourcePercent
	if percent < 0 || percent > 100 {
		return fmt.Errorf("%w: percent %d out of [0,100]", ErrInvalidContract, percent)
	}
	// P1-4: java-tron VMActuator rejects origin_energy_limit <= 0 at
	// creation (when the ENERGY_LIMIT hard fork is active).
	if m.NewContract.OriginEnergyLimit <= 0 {
		return fmt.Errorf("%w: origin_energy_limit %d <= 0", ErrInvalidContract, m.NewContract.OriginEnergyLimit)
	}
	if err := checkTokenRules(m.TokenId, m.CallTokenValue, m.NewContract.CallValue); err != nil {
		return err
	}
	deploy := tvm.DeployAddress(state.Hash(pre.txID), p.ownerTron(pre))
	if p.db.Exist(deploy) {
		return fmt.Errorf("%w: contract address %s already exists", ErrInvalidContract, toPubAddr(deploy).Base58())
	}
	return p.requireBalance(pre, plan, m.NewContract.CallValue)
}

func (p *Processor) validateTrigger(pre *prechecked, plan feePlan) error {
	m := pre.msg.(*core.TriggerSmartContract)
	target, err := addrFromBytes(m.ContractAddress)
	if err != nil {
		return fmt.Errorf("%w: contract_address: %v", ErrInvalidContract, err)
	}
	// java VMActuator.call: deployed contract must exist (hard reject).
	if !p.db.IsContract(toTronAddr(target)) {
		return fmt.Errorf("%w: %s is not a deployed contract", ErrContractNotFound, target.Base58())
	}
	if err := checkTokenRules(m.TokenId, m.CallTokenValue, m.CallValue); err != nil {
		return err
	}
	return p.requireBalance(pre, plan, m.CallValue)
}

// mapVMError translates a tvm failure into the proto contract-result
// code (java TransactionTrace/RuntimeImpl result mapping).
func mapVMError(err error) core.Transaction_ResultContractResult {
	switch {
	case err == nil:
		return core.Transaction_Result_SUCCESS
	case errors.Is(err, tvm.ErrRevert):
		return core.Transaction_Result_REVERT
	case errors.Is(err, tvm.ErrOutOfEnergy):
		return core.Transaction_Result_OUT_OF_ENERGY
	case errors.Is(err, tvm.ErrMemoryOverflow):
		return core.Transaction_Result_OUT_OF_MEMORY
	case errors.Is(err, tvm.ErrInvalidJump):
		return core.Transaction_Result_BAD_JUMP_DESTINATION
	case errors.Is(err, tvm.ErrInvalidCode):
		return core.Transaction_Result_INVALID_CODE
	case errors.Is(err, tvm.ErrOutOfTime):
		return core.Transaction_Result_OUT_OF_TIME
	case errors.Is(err, tvm.ErrStackUnderflow):
		return core.Transaction_Result_STACK_TOO_SMALL
	case errors.Is(err, tvm.ErrStackOverflow):
		return core.Transaction_Result_STACK_TOO_LARGE
	case errors.Is(err, tvm.ErrTransfer):
		return core.Transaction_Result_TRANSFER_FAILED
	default:
		var te *tvm.TransferError
		if errors.As(err, &te) {
			return core.Transaction_Result_TRANSFER_FAILED
		}
		// ErrInvalidOpcode, ErrStaticWrite, ErrReturnData, ErrPrecompile,
		// ErrValueRange, ErrVoteArray, ErrAddressTaken and everything
		// else are illegal operations in java-tron's mapping.
		return core.Transaction_Result_ILLEGAL_OPERATION
	}
}

// convertLogs maps tvm.Log to TransactionInfo_Log. java-tron
// OperationActions.logAction constructs LogInfo with
// address.getLast20Bytes() — the 20-byte EVM form WITHOUT the 0x41
// prefix — and LogInfo.buildLog copies those bytes verbatim into
// TransactionInfo.Log.address. So Log.address is exactly 20 bytes.
func convertLogs(in []tvm.Log) []*core.TransactionInfo_Log {
	out := make([]*core.TransactionInfo_Log, 0, len(in))
	for _, l := range in {
		evm := l.Address.EVM()
		topics := make([][]byte, 0, len(l.Topics))
		for _, t := range l.Topics {
			b := make([]byte, 32)
			copy(b, t[:])
			topics = append(topics, b)
		}
		addr := make([]byte, 20)
		copy(addr, evm[:])
		out = append(out, &core.TransactionInfo_Log{
			Address: addr,
			Topics:  topics,
			Data:    append([]byte(nil), l.Data...),
		})
	}
	return out
}

func clampU64(v uint64) int64 {
	if v > uint64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(v)
}

// settleEnergy splits used energy between caller and origin by
// percent and returns (callerEnergy, originEnergy, totalBurnSUN).
// The origin's share is capped at min(originLimit, origin's available
// staked energy) and paid from staked energy ONLY (P1-3, java-tron
// ReceiptCapsule.getOriginUsage): the origin never burns liquid TRX
// for a third-party caller's trigger. Whatever the origin does not
// cover is billed to the caller (staked first, then SUN burn capped
// by balance). When origin == caller the caller pays everything.
func (p *Processor) settleEnergy(b vmBudget, used int64, caller tron.Address) (int64, int64, int64) {
	if used <= 0 {
		return 0, 0, 0
	}
	if b.percent >= 100 || b.origin == caller {
		burn := p.chargeEnergy(caller, used)
		return used, 0, burn
	}
	userShare := mulDiv64(used, b.percent, 100)
	originWanted := used - userShare
	originCap := min(b.originLimit, p.stakedEnergyAvailable(b.origin))
	if originCap < 0 {
		originCap = 0
	}
	originShare := min(originWanted, originCap)
	charged := p.chargeStakedEnergyOnly(b.origin, originShare)
	// Any gap (cap shrank between budget and settlement) falls to caller.
	userShare = used - charged
	burn := p.chargeEnergy(caller, userShare)
	return userShare, charged, burn
}

func (p *Processor) executeCreate(pre *prechecked, plan feePlan) (*execOutcome, error) {
	m := pre.msg.(*core.CreateSmartContract)
	nc := m.NewContract
	// P1-4: percent is stored as given, 0 included ("developer pays
	// all"): java-tron never rewrites 0 to 100 at creation.
	percent := nc.ConsumeUserResourcePercent
	budget := p.energyBudget(pre, nc.CallValue, percent, nc.OriginEnergyLimit, pre.owner)
	evm := tvm.New(p.db, p.db, p.tvmConfig(), tvm.TxContext{TxID: state.Hash(pre.txID)})
	res := evm.Create(tvm.Message{
		Caller:      p.ownerTron(pre),
		Input:       append([]byte(nil), nc.Bytecode...),
		EnergyLimit: uint64(budget.limit),
		Value:       nc.CallValue,
		TokenID:     m.TokenId,
		TokenValue:  m.CallTokenValue,
	})
	if serr := p.db.Error(); serr != nil {
		return nil, fmt.Errorf("%w: %v", ErrStateError, serr)
	}
	out := okOutcome()
	used := clampU64(res.EnergyUsed)
	out.energyPenalty = clampU64(res.EnergyPenalty)
	userE, originE, burn := p.settleEnergy(budget, used, pre.owner)
	out.energyUsage, out.originEnergyUsage, out.energyFeeBurn = userE, originE, burn
	out.logs = convertLogs(p.db.Logs())
	// Re-set logs view: success logs are in outcome; failed VM runs
	// have already been reverted by the TVM (no logs).
	addr := res.ContractAddress
	if res.Err == nil {
		out.contractAddress = toPubAddr(addr).Bytes()
		meta := state.ContractMetaExt{
			ContractMeta: tvm.ContractMeta{
				Origin:  p.ownerTron(pre),
				TrxHash: ptrHash(state.Hash(pre.txID)),
				Version: int(nc.Version),
			},
			Name:                       nc.Name,
			ConsumeUserResourcePercent: percent,
			PercentSet:                 true,
			OriginEnergyLimit:          nc.OriginEnergyLimit,
			OriginEnergyLimitSet:       true,
			CallValue:                  nc.CallValue,
			CreationCode:               append([]byte(nil), nc.Bytecode...),
		}
		p.db.CreateContractExt(addr, meta)
	} else {
		out.resultCode = core.Transaction_Result_FAILED
		out.contractResult = mapVMError(res.Err)
		out.resMessage = []byte(res.Err.Error())
		out.logs = nil
	}
	if len(res.ReturnData) > 0 {
		out.contractResults = [][]byte{append([]byte(nil), res.ReturnData...)}
	}
	return out, nil
}

func ptrHash(h state.Hash) *tvm.Hash {
	v := tvm.Hash(h)
	return &v
}

func (p *Processor) executeTrigger(pre *prechecked, plan feePlan) (*execOutcome, error) {
	m := pre.msg.(*core.TriggerSmartContract)
	target, _ := addrFromBytes(m.ContractAddress)
	percent := int64(100)
	var originLimit int64
	var origin tron.Address
	if rec, ok := p.db.ContractRecordOf(toTronAddr(target)); ok {
		percent = rec.ConsumeUserResourcePercent
		originLimit = rec.OriginEnergyLimit
		origin = toPubAddr(rec.Origin)
	}
	if origin.IsZero() {
		origin = pre.owner
	}
	budget := p.energyBudget(pre, m.CallValue, percent, originLimit, origin)
	evm := tvm.New(p.db, p.db, p.tvmConfig(), tvm.TxContext{TxID: state.Hash(pre.txID)})
	res := evm.Call(tvm.Message{
		Caller:      p.ownerTron(pre),
		To:          toTronAddr(target),
		Input:       append([]byte(nil), m.Data...),
		EnergyLimit: uint64(budget.limit),
		Value:       m.CallValue,
		TokenID:     m.TokenId,
		TokenValue:  m.CallTokenValue,
	})
	if serr := p.db.Error(); serr != nil {
		return nil, fmt.Errorf("%w: %v", ErrStateError, serr)
	}
	out := okOutcome()
	used := clampU64(res.EnergyUsed)
	out.energyPenalty = clampU64(res.EnergyPenalty)
	userE, originE, burn := p.settleEnergy(budget, used, pre.owner)
	out.energyUsage, out.originEnergyUsage, out.energyFeeBurn = userE, originE, burn
	if res.Err == nil {
		out.logs = convertLogs(p.db.Logs())
	} else {
		out.resultCode = core.Transaction_Result_FAILED
		out.contractResult = mapVMError(res.Err)
		out.resMessage = []byte(res.Err.Error())
		out.logs = nil
	}
	if len(res.ReturnData) > 0 {
		out.contractResults = [][]byte{append([]byte(nil), res.ReturnData...)}
	}
	return out, nil
}

// --- constant call / estimation ---

// CallRequest is a signature-free TVM invocation (eth_call /
// TriggerConstantContract style).
type CallRequest struct {
	From        tron.Address
	To          tron.Address // ignored when Create
	Input       []byte       // calldata, or creation code when Create
	Create      bool
	Value       int64
	TokenID     int64
	TokenValue  int64
	EnergyLimit int64 // 0 => DefaultSimulateEnergyLimit
}

// SimulateCall executes a constant call inside a snapshot that is
// always reverted: no signature is required and no state change (or
// fee) persists. It powers TriggerConstantContract, EstimateEnergy
// and eth_call/eth_estimateGas. revertReason carries the VM error
// (REVERT data is in returnData); a non-nil err means the simulation
// itself failed (e.g. StateDB sticky error from a fork fetch).
func (p *Processor) SimulateCall(req CallRequest) (returnData []byte, energyUsed int64, logs []*core.TransactionInfo_Log, revertReason error, vmResult core.Transaction_ResultContractResult, err error) {
	db := p.db
	snap := db.Snapshot()
	defer func() {
		db.RevertToSnapshot(snap)
		db.ClearError()
	}()
	db.ClearError()
	p.simCounter++
	var seed []byte
	seed = append(seed, req.From[:]...)
	seed = append(seed, req.To[:]...)
	seed = append(seed, req.Input...)
	var v8 [8]byte
	for i := 0; i < 8; i++ {
		v8[i] = byte(req.Value >> (8 * i))
	}
	seed = append(seed, v8[:]...)
	var c8 [8]byte
	for i := 0; i < 8; i++ {
		c8[i] = byte(p.simCounter >> (8 * i))
	}
	seed = append(seed, c8[:]...)
	txID := tvm.Keccak256(seed)
	db.BeginTx(state.Hash(txID), db.BlockTimestamp())
	limit := req.EnergyLimit
	if limit <= 0 {
		limit = DefaultSimulateEnergyLimit
	}
	evm := tvm.New(db, db, p.tvmConfig(), tvm.TxContext{TxID: txID})
	msg := tvm.Message{
		Caller:      toTronAddr(req.From),
		To:          toTronAddr(req.To),
		Input:       append([]byte(nil), req.Input...),
		EnergyLimit: uint64(limit),
		Value:       req.Value,
		TokenID:     req.TokenID,
		TokenValue:  req.TokenValue,
	}
	var res tvm.Result
	if req.Create {
		res = evm.Create(msg)
	} else {
		res = evm.Call(msg)
	}
	energyUsed = clampU64(res.EnergyUsed)
	vmResult = mapVMError(res.Err)
	if serr := db.Error(); serr != nil {
		db.EndTx()
		return nil, 0, nil, nil, core.Transaction_Result_UNKNOWN, fmt.Errorf("%w: %v", ErrStateError, serr)
	}
	logs = convertLogs(db.Logs())
	returnData = append([]byte(nil), res.ReturnData...)
	revertReason = res.Err
	db.EndTx()
	return returnData, energyUsed, logs, revertReason, vmResult, nil
}

// EstimateEnergy runs SimulateCall and returns the exact energy the
// invocation would consume (eth_estimateGas semantics for a fixed
// limit: a reverting call returns its reason as the error).
func (p *Processor) EstimateEnergy(req CallRequest) (int64, error) {
	_, used, _, revertReason, _, err := p.SimulateCall(req)
	if err != nil {
		return 0, err
	}
	if revertReason != nil {
		return used, revertReason
	}
	return used, nil
}

// SimulateTrigger runs a TriggerSmartContract/CreateSmartContract
// transaction's VM payload without signature or fee checks (the
// eth_call mapping of a built transaction).
func (p *Processor) SimulateTrigger(tx *core.Transaction) ([]byte, int64, []*core.TransactionInfo_Log, error, core.Transaction_ResultContractResult, error) {
	if tx == nil || tx.RawData == nil || len(tx.RawData.Contract) != 1 {
		return nil, 0, nil, nil, core.Transaction_Result_UNKNOWN, fmt.Errorf("%w: need exactly one contract", ErrInvalidTx)
	}
	msg, err := unpackContract(tx.RawData.Contract[0])
	if err != nil {
		return nil, 0, nil, nil, core.Transaction_Result_UNKNOWN, err
	}
	owner, err := OwnerOfMessage(msg)
	if err != nil {
		return nil, 0, nil, nil, core.Transaction_Result_UNKNOWN, err
	}
	var req CallRequest
	req.From = owner
	switch m := msg.(type) {
	case *core.TriggerSmartContract:
		to, aerr := addrFromBytes(m.ContractAddress)
		if aerr != nil {
			return nil, 0, nil, nil, core.Transaction_Result_UNKNOWN, aerr
		}
		req.To = to
		req.Input = m.Data
		req.Value = m.CallValue
		req.TokenID = m.TokenId
		req.TokenValue = m.CallTokenValue
	case *core.CreateSmartContract:
		if m.NewContract == nil {
			return nil, 0, nil, nil, core.Transaction_Result_UNKNOWN, fmt.Errorf("%w: missing new_contract", ErrInvalidContract)
		}
		req.Create = true
		req.Input = m.NewContract.Bytecode
		req.Value = m.NewContract.CallValue
		req.TokenID = m.TokenId
		req.TokenValue = m.CallTokenValue
	default:
		return nil, 0, nil, nil, core.Transaction_Result_UNKNOWN, fmt.Errorf("%w: SimulateTrigger only supports smart contracts", ErrUnsupportedContract)
	}
	return p.SimulateCall(req)
}
