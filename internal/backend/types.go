package backend

import (
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	gotronv1 "github.com/kslamph/gotron/pb/gotron/v1"
	"github.com/kslamph/gotron/pkg/tron"
)

// Mode is the engine behind a Backend.
type Mode string

// Engine modes.
const (
	ModeDevNet   Mode = "devnet"
	ModeFork     Mode = "fork"
	ModeFollower Mode = "follower"
)

// Range limits.
const (
	// MaxBlockRange is java-tron's BLOCK_LIMIT_NUM.
	MaxBlockRange = 100
	// MaxLogRange bounds the blocks one local GetLogs call may scan
	// (java-tron's default). The upstream fallback scan is bounded by
	// MaxBlockRange instead.
	MaxLogRange = 5000
)

// CheckBlockRange validates a BlocksByRange request.
func CheckBlockRange(start, end int64) error {
	if start < 0 || end <= start || end-start > MaxBlockRange {
		return Errorf(ErrInvalidArgument, "block range [%d, %d) must hold 1..%d blocks", start, end, MaxBlockRange)
	}
	return nil
}

// CallOpts configures a simulated call.
type CallOpts struct {
	// Solid runs against the solidified state.
	Solid bool
	// Estimate asks for the energy a transaction needs (EstimateEnergy,
	// eth_estimateGas): SimResult.EnergyUsed is then that requirement.
	Estimate bool
	// FeeLimit caps the simulation in SUN; 0 means the chain maximum.
	// java-tron upstreams cannot be told it.
	FeeLimit int64
}

// SimResult is the outcome of a simulated call.
type SimResult struct {
	// Extention is the triggerconstantcontract response; never nil.
	Extention     *api.TransactionExtention
	ReturnData    []byte
	EnergyUsed    int64
	EnergyPenalty int64
	Logs          []*core.TransactionInfo_Log
	VMResult      core.Transaction_ResultContractResult
	// Failure is nil on success, else a *RevertError or *ExecError.
	Failure error
}

// Err returns the execution failure, for protocols that report it as an
// error (JSON-RPC). gRPC and HTTP send Extention instead.
func (r *SimResult) Err() error {
	if r == nil {
		return nil
	}
	return r.Failure
}

// revertMessage is java-tron's Return.message for a reverted constant call.
const revertMessage = "REVERT opcode executed"

// NewSimResult shapes a VM outcome the way java-tron answers
// triggerconstantcontract. Success and REVERT keep result true, with the
// outcome in transaction.ret and result.message. Any other failure
// (OUT_OF_ENERGY, ...) is result false with CONTRACT_EXE_ERROR and no
// transaction or output; the SimResult fields still carry the details. tx is
// the unsigned simulated transaction (may be nil) and is not modified. vm is
// SUCCESS or DEFAULT for success; runtimeError is the VM's message for other
// failures.
func NewSimResult(tx *core.Transaction, returnData []byte, energyUsed, energyPenalty int64,
	logs []*core.TransactionInfo_Log, vm core.Transaction_ResultContractResult, runtimeError string) *SimResult {
	r := &SimResult{
		ReturnData: returnData, EnergyUsed: energyUsed, EnergyPenalty: energyPenalty,
		Logs: logs, VMResult: vm,
	}
	ret := &core.Transaction_Result{Ret: core.Transaction_Result_SUCESS, ContractRet: vm}
	message := runtimeError
	switch {
	case vm == core.Transaction_Result_REVERT:
		r.Failure = NewRevertError(returnData)
		ret.Ret = core.Transaction_Result_FAILED
		message = revertMessage
	case vm != core.Transaction_Result_SUCCESS && vm != core.Transaction_Result_DEFAULT || runtimeError != "":
		if message == "" {
			message = vm.String()
		}
		r.Failure = &ExecError{VMResult: vm, Message: message, Data: returnData}
		r.Extention = &api.TransactionExtention{
			Result: &api.Return{Code: api.Return_CONTRACT_EXE_ERROR, Message: []byte(message)},
		}
		return r
	}
	out := &core.Transaction{Ret: []*core.Transaction_Result{ret}}
	var txid []byte
	if tx != nil {
		out.RawData, out.Signature = tx.RawData, tx.Signature
		if id, err := tronjson.TxID(tx); err == nil {
			txid = id.Bytes()
		}
	}
	r.Extention = &api.TransactionExtention{
		Transaction:    out,
		Txid:           txid,
		ConstantResult: [][]byte{returnData},
		Result:         &api.Return{Result: true, Code: api.Return_SUCCESS, Message: []byte(message)},
		EnergyUsed:     energyUsed,
		EnergyPenalty:  energyPenalty,
		Logs:           logs,
	}
	return r
}

// EstimateMessage is the EstimateEnergy response for a CallOpts.Estimate
// result. As in java-tron, a failed execution is CONTRACT_EXE_ERROR with the
// VM's message unprefixed.
func (r *SimResult) EstimateMessage() *api.EstimateEnergyMessage {
	if r.Failure == nil {
		return &api.EstimateEnergyMessage{
			Result:         &api.Return{Result: true, Code: api.Return_SUCCESS},
			EnergyRequired: r.EnergyUsed,
		}
	}
	return &api.EstimateEnergyMessage{Result: &api.Return{
		Code: api.Return_CONTRACT_EXE_ERROR, Message: r.Extention.GetResult().GetMessage(),
	}}
}

// BroadcastResult is the verdict on a submitted transaction.
type BroadcastResult struct {
	TxID     tron.TxID
	Accepted bool
	Code     api.ReturnResponseCode
	Message  string
	// PeersNotified counts P2P peers reached; 0 outside follower mode.
	PeersNotified int
}

// Accepted builds a success result.
func Accepted(id tron.TxID, peers int) *BroadcastResult {
	return &BroadcastResult{TxID: id, Accepted: true, Code: api.Return_SUCCESS, PeersNotified: peers}
}

// Rejected turns a domain error into a rejection with java-tron's code and
// message.
func Rejected(id tron.TxID, err error) *BroadcastResult {
	ret := ReturnFromError(err)
	return &BroadcastResult{TxID: id, Accepted: ret.Result, Code: ret.Code, Message: string(ret.Message)}
}

// Return is the gRPC response. HTTP prints it with tronjson.MarshalMessage
// and adds "txid".
func (r *BroadcastResult) Return() *api.Return {
	return &api.Return{Result: r.Accepted, Code: r.Code, Message: []byte(r.Message)}
}

// Ack is the StreamService.BroadcastStream response.
func (r *BroadcastResult) Ack() *gotronv1.BroadcastAck {
	ack := &gotronv1.BroadcastAck{TxId: r.TxID.Bytes(), Accepted: r.Accepted}
	if !r.Accepted {
		ack.ErrorMessage = r.Message
	}
	return ack
}

// Err is nil when accepted, else the domain error for the rejection, for
// protocols that report rejection as an error (eth_sendRawTransaction).
func (r *BroadcastResult) Err() error {
	if r.Accepted {
		return nil
	}
	return errorFromCode(r.Code, r.Message)
}

// LatestBlock as a LogQuery bound means the head block.
const LatestBlock int64 = -1

// LogQuery selects historical logs (eth_getLogs).
type LogQuery struct {
	// BlockID, when set, selects one block and overrides the range.
	BlockID *tron.BlockID
	// FromBlock and ToBlock are inclusive heights or LatestBlock.
	FromBlock, ToBlock int64
	// Addresses and Topics filter like eventbus.LogFilter.
	Addresses []tron.Address
	Topics    [][]tron.Hash
}

// Range resolves the bounds against head and validates them.
func (q LogQuery) Range(head int64) (from, to int64, err error) {
	from, to = q.FromBlock, q.ToBlock
	if from == LatestBlock {
		from = head
	}
	if to == LatestBlock || to > head {
		to = head
	}
	if from < 0 || q.ToBlock < LatestBlock {
		return 0, 0, Errorf(ErrInvalidArgument, "negative block number")
	}
	if to-from >= MaxLogRange {
		return 0, 0, Errorf(ErrInvalidArgument, "log range exceeds %d blocks", MaxLogRange)
	}
	return from, to, nil // from > to is an empty range
}

// Matches reports whether ev passes the address and topic filters.
func (q LogQuery) Matches(ev eventbus.ContractLogEvent) bool {
	return eventbus.LogFilter{ContractAddresses: q.Addresses, Topics: q.Topics}.Matches(ev)
}

// NewLogEvent is eventbus.NewContractLogEvent that also accepts the 20-byte
// Log.address java-tron stores in TransactionInfo.
func NewLogEvent(blockID tron.BlockID, height int64, txID tron.TxID, index int64, log *core.TransactionInfo_Log) eventbus.ContractLogEvent {
	ev := eventbus.NewContractLogEvent(blockID, height, txID, index, log)
	if a := log.GetAddress(); len(a) == tron.EVMAddressLen {
		ev.ContractAddress = tron.FromEVM(tron.EVMAddress(a))
	}
	return ev
}
