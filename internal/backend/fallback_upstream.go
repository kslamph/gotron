package backend

import (
	"context"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
)

type triggerRPC func(context.Context, *core.TriggerSmartContract, ...grpc.CallOption) (*api.TransactionExtention, error)

type estimateRPC func(context.Context, *core.TriggerSmartContract, ...grpc.CallOption) (*api.EstimateEnergyMessage, error)

// simulate runs a constant call or estimate upstream.
func simulate(ctx context.Context, req *core.TriggerSmartContract, opts CallOpts, trigger triggerRPC, estimate estimateRPC) (*SimResult, error) {
	var estimateErr error
	if opts.Estimate {
		e, err := estimate(ctx, req)
		if err != nil {
			return nil, err
		}
		if r := e.GetResult(); r.GetResult() && r.GetCode() == api.Return_SUCCESS {
			res := NewSimResult(nil, nil, e.GetEnergyRequired(), 0, nil, core.Transaction_Result_SUCCESS, "")
			return res, nil
		} else {
			estimateErr = errorFromCode(r.GetCode(), string(r.GetMessage()))
		}
		// EstimateEnergy drops the revert data; a constant call has it.
	}
	ext, err := trigger(ctx, req)
	if err != nil {
		return nil, err
	}
	r := ext.GetResult()
	// CONTRACT_EXE_ERROR is a call that ran and failed; other codes mean it
	// could not run.
	if !r.GetResult() && r.GetCode() != api.Return_CONTRACT_EXE_ERROR {
		return nil, errorFromCode(r.GetCode(), string(r.GetMessage()))
	}
	res := simFromExtention(ext)
	if estimateErr != nil && res.Failure == nil {
		return nil, estimateErr
	}
	return res, nil
}

func simFromExtention(ext *api.TransactionExtention) *SimResult {
	res := &SimResult{
		Extention:     ext,
		EnergyUsed:    ext.GetEnergyUsed(),
		EnergyPenalty: ext.GetEnergyPenalty(),
		Logs:          ext.GetLogs(),
	}
	if c := ext.GetConstantResult(); len(c) > 0 {
		res.ReturnData = c[0]
	}
	var ret *core.Transaction_Result
	if r := ext.GetTransaction().GetRet(); len(r) > 0 {
		ret = r[0]
	}
	res.VMResult = ret.GetContractRet()
	switch {
	case !ext.GetResult().GetResult():
		res.VMResult = core.Transaction_Result_UNKNOWN // java-tron does not say
		res.Failure = &ExecError{VMResult: res.VMResult, Message: string(ext.GetResult().GetMessage())}
	case res.VMResult == core.Transaction_Result_REVERT:
		res.Failure = NewRevertError(res.ReturnData)
	case ret.GetRet() == core.Transaction_Result_FAILED:
		res.Failure = &ExecError{VMResult: res.VMResult, Message: string(ext.GetResult().GetMessage()), Data: res.ReturnData}
	}
	return res
}

// BlockLogs builds one block's log events from its receipts. A log's index
// counts across the receipts in the order given (java-tron replies in block
// order). Historical scans and live streams both index with it.
func BlockLogs(blockID tron.BlockID, num int64, infos []*core.TransactionInfo) []eventbus.ContractLogEvent {
	var logs []eventbus.ContractLogEvent
	var index int64
	for _, info := range infos {
		var txid tron.TxID
		copy(txid[:], info.GetId())
		for _, l := range info.GetLog() {
			logs = append(logs, NewLogEvent(blockID, num, txid, index, l))
			index++
		}
	}
	return logs
}

// GetLogs has no upstream RPC, so it scans receipts block by block; the
// range is bounded by MaxBlockRange to limit upstream load.
func (f *fallback) GetLogs(ctx context.Context, q LogQuery) ([]eventbus.ContractLogEvent, error) {
	v, err := f.local.GetLogs(ctx, q)
	return route(ctx, v, err, when(f.up != nil, func() ([]eventbus.ContractLogEvent, error) {
		return f.scanLogs(ctx, q)
	}))
}

func (f *fallback) scanLogs(ctx context.Context, q LogQuery) ([]eventbus.ContractLogEvent, error) {
	var from, to int64
	if q.BlockID != nil {
		b, err := f.BlockByID(ctx, *q.BlockID)
		if err != nil {
			return nil, err
		}
		from = b.GetBlockHeader().GetRawData().GetNumber()
		to = from
	} else {
		head, err := f.up.GetNowBlock(ctx, &api.EmptyMessage{})
		if _, err = present(head, err, hasHeader); err != nil {
			return nil, err
		}
		if from, to, err = q.Range(head.GetBlockHeader().GetRawData().GetNumber()); err != nil {
			return nil, err
		}
		if to-from >= MaxBlockRange {
			return nil, Errorf(ErrInvalidArgument, "upstream log range exceeds %d blocks", MaxBlockRange)
		}
	}
	var out []eventbus.ContractLogEvent
	for num := from; num <= to; num++ {
		// The block and its receipts come from the same node.
		b, err := f.up.GetBlockByNum(ctx, &api.NumberMessage{Num: num})
		if _, err = present(b, err, hasHeader); err != nil {
			return nil, err
		}
		blockID, err := tronjson.BlockID(b.GetBlockHeader())
		if err != nil {
			return nil, err
		}
		if q.BlockID != nil && blockID != *q.BlockID {
			return nil, Errorf(ErrNotFound, "block %s is not canonical", q.BlockID)
		}
		if len(b.GetTransactions()) == 0 {
			continue
		}
		infos, err := f.up.GetTransactionInfoByBlockNum(ctx, &api.NumberMessage{Num: num})
		if err != nil {
			return nil, err
		}
		// java-tron silently omits receipts it does not have.
		if got, want := len(infos.GetTransactionInfo()), len(b.GetTransactions()); got < want {
			return nil, Errorf(ErrUpstream, "block %d has %d of %d receipts", num, got, want)
		}
		for _, ev := range BlockLogs(blockID, num, infos.GetTransactionInfo()) {
			if q.Matches(ev) {
				out = append(out, ev)
			}
		}
	}
	return out, nil
}
