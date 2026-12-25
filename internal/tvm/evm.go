package tvm

import (
	"errors"
	"fmt"

	"github.com/holiman/uint256"
)

const (
	// maxDepth is java Program.MAX_DEPTH.
	maxDepth = 64
	// minTokenID: TRC-10 IDs are strictly greater than this.
	minTokenID = 1_000_000
	// createDataEnergy is charged per byte of deployed code.
	createDataEnergy = 200
)

// TxContext is the per-transaction input.
type TxContext struct {
	// TxID is the root transaction ID, an input to CREATE and CREATE2.
	TxID Hash
}

// Message is a top-level TriggerSmartContract or CreateSmartContract.
type Message struct {
	Caller TronAddr
	// To is ignored by Create.
	To          TronAddr
	Input       []byte // calldata, or init code for Create
	EnergyLimit uint64
	Value       int64
	TokenID     int64
	TokenValue  int64
}

// Result is the outcome of a top-level execution. EnergyUsed excludes
// intrinsic cost: TRON has none.
type Result struct {
	ReturnData      []byte
	EnergyUsed      uint64
	EnergyPenalty   uint64
	ContractAddress TronAddr
	// Err is nil on success. On failure all state changes and logs made by the
	// execution have been reverted.
	Err error
}

// EVM executes one transaction. It is not safe for concurrent use and must not
// be reused across transactions, because it owns the internal-tx nonce.
type EVM struct {
	state StateDB
	chain ChainContext
	cfg   Config
	tx    TxContext

	origin  TronAddr
	nonce   uint64 // shared by all frames and never rolled back
	penalty uint64
}

// New returns an EVM for a single transaction.
func New(state StateDB, chain ChainContext, cfg Config, tx TxContext) *EVM {
	return &EVM{state: state, chain: chain, cfg: cfg, tx: tx}
}

var errValidation = errors.New("tvm: invalid message")

// Call runs a TriggerSmartContract.
func (evm *EVM) Call(msg Message) Result {
	evm.origin = msg.Caller
	snap := evm.state.Snapshot()
	f := evm.newRootFrame(msg, msg.To)
	f.input = msg.Input
	f.code = evm.state.GetCode(msg.To)
	if err := evm.rootTransfer(msg, msg.To); err != nil {
		return evm.abort(snap, msg, err)
	}
	ret, err := f.run()
	return evm.finish(snap, msg, f, ret, err)
}

// Create runs a CreateSmartContract.
func (evm *EVM) Create(msg Message) Result {
	evm.origin = msg.Caller
	addr := DeployAddress(evm.tx.TxID, msg.Caller)
	if evm.state.Exist(addr) {
		return Result{ContractAddress: addr, Err: ErrAddressTaken}
	}
	snap := evm.state.Snapshot()
	meta := ContractMeta{Origin: msg.Caller}
	if evm.cfg.CompatibleEVM {
		meta.Version = 1
	}
	evm.state.CreateContract(addr, meta)
	if err := evm.rootTransfer(msg, addr); err != nil {
		res := evm.abort(snap, msg, err)
		res.ContractAddress = addr
		return res
	}
	f := evm.newRootFrame(msg, addr)
	f.code = msg.Input
	ret, err := f.run()
	if err == nil {
		err = f.saveCode(ret)
	}
	res := evm.finish(snap, msg, f, ret, err)
	res.ContractAddress = addr
	return res
}

func (evm *EVM) newRootFrame(msg Message, addr TronAddr) *frame {
	f := &frame{
		evm:     evm,
		address: addr,
		caller:  msg.Caller,
		gas:     msg.EnergyLimit,
		tokenID: *int64Word(msg.TokenID),
	}
	f.value.SetUint64(uint64(msg.Value))
	f.tokenValue.SetUint64(uint64(msg.TokenValue))
	return f
}

// rootTransfer moves the attached TRX and TRC-10 before execution.
func (evm *EVM) rootTransfer(msg Message, to TronAddr) error {
	if msg.Value < 0 || msg.TokenValue < 0 {
		return fmt.Errorf("%w: negative value", errValidation)
	}
	// java checkTokenValueAndId.
	if msg.TokenID != 0 && msg.TokenID <= minTokenID || msg.TokenValue > 0 && msg.TokenID == 0 {
		return ErrTokenID
	}
	if msg.Value > 0 {
		if err := evm.transfer(msg.Caller, to, msg.Value); err != nil {
			return err
		}
	}
	if msg.TokenValue > 0 {
		return evm.transferToken(msg.Caller, to, msg.TokenID, msg.TokenValue)
	}
	return nil
}

// abort handles a message rejected before any code ran.
func (evm *EVM) abort(snap int, msg Message, err error) Result {
	evm.state.RevertToSnapshot(snap)
	return Result{Err: err}
}

func (evm *EVM) finish(snap int, msg Message, f *frame, ret []byte, err error) Result {
	if serr := evm.state.Error(); serr != nil {
		err, ret, f.gas = serr, nil, 0
	}
	if err != nil {
		evm.state.RevertToSnapshot(snap)
		if !keepsEnergy(err) {
			f.gas, ret = 0, nil
		}
	}
	return Result{
		ReturnData:    ret,
		EnergyUsed:    msg.EnergyLimit - f.gas,
		EnergyPenalty: evm.penalty,
		Err:           err,
	}
}

// transfer is java MUtil.transfer / validateForSmartContract for TRX.
func (evm *EVM) transfer(from, to TronAddr, amount int64) error {
	switch {
	case from == to:
		return fmt.Errorf("%w: cannot transfer TRX to yourself", ErrTransfer)
	case !evm.state.Exist(from), !evm.state.Exist(to):
		return fmt.Errorf("%w: account does not exist", ErrTransfer)
	case evm.state.GetBalance(from) < amount:
		return fmt.Errorf("%w: insufficient balance", ErrTransfer)
	case evm.state.GetBalance(to)+amount < 0:
		return fmt.Errorf("%w: balance overflow", ErrTransfer)
	}
	evm.state.AddBalance(from, -amount)
	evm.state.AddBalance(to, amount)
	return nil
}

func (evm *EVM) transferToken(from, to TronAddr, id, amount int64) error {
	switch {
	case amount <= 0:
		return fmt.Errorf("%w: amount must be positive", ErrTransfer)
	case from == to:
		return fmt.Errorf("%w: cannot transfer asset to yourself", ErrTransfer)
	case !evm.state.Exist(from), !evm.state.Exist(to):
		return fmt.Errorf("%w: account does not exist", ErrTransfer)
	case !evm.state.TokenExists(id):
		return fmt.Errorf("%w: no asset %d", ErrTransfer, id)
	case evm.state.GetTokenBalance(from, id) < amount:
		return fmt.Errorf("%w: insufficient asset balance", ErrTransfer)
	case evm.state.GetTokenBalance(to, id)+amount < 0:
		return fmt.Errorf("%w: asset overflow", ErrTransfer)
	}
	evm.state.AddTokenBalance(from, id, -amount)
	evm.state.AddTokenBalance(to, id, amount)
	return nil
}

func int64Word(v int64) *uint256.Int {
	w := uint256.NewInt(uint64(v))
	if v < 0 {
		w[1], w[2], w[3] = ^uint64(0), ^uint64(0), ^uint64(0)
	}
	return w
}

// signedInt64 is java DataWord.sValue().longValueExact().
func signedInt64(w *uint256.Int) (int64, bool) {
	v := int64(w[0])
	return v, *int64Word(v) == *w
}
