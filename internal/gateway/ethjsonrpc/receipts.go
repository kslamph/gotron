// eth_getBlockReceipts.
package ethjsonrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pkg/tron"
)

// ethGetBlockReceipts follows java-tron's getBlockReceipts: the parameter is
// a number, tag or hash, and an unknown block answers null. A block without
// transactions answers [] (java-tron: null if it is genesis); genesis with
// transactions answers null, as it has no receipts.
func (h *Handler) ethGetBlockReceipts(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	raw, ok := p.get(0)
	if !ok || strings.TrimSpace(string(raw)) == "null" {
		return rpcErr(invalidParams("missing parameter 0"))
	}
	var tag blockTag
	// A 64-hex string is a block hash; parseBlockTag would read it as a
	// (overflowing) number.
	s, err := rawString(raw)
	if hash, herr := parseHash(s); err == nil && herr == nil {
		id := tron.BlockID(hash)
		tag = blockTag{num: -1, byHash: &id}
	} else if tag, err = parseBlockTag(raw); err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	block, err := h.resolveBlock(ctx, tag)
	if err != nil {
		if isNotFoundErr(err) {
			return nullResult, nil
		}
		return rpcErr(backend.JSONRPCError(err))
	}
	txs := block.GetTransactions()
	if len(txs) == 0 {
		return okResult([]receiptObject{})
	}
	height := block.GetBlockHeader().GetRawData().GetNumber()
	if height == 0 {
		return nullResult, nil
	}
	infos, err := h.b.TransactionInfosByBlockNum(ctx, height, false)
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	mismatch := &backend.RPCError{Code: backend.RPCInternalError,
		Message: fmt.Sprintf("block %d has %d transactions but its receipts do not match", height, len(txs))}
	if len(infos) != len(txs) {
		return rpcErr(mismatch)
	}
	blockID, err := tronjson.BlockID(block.GetBlockHeader())
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	byID := infosByID(infos)
	fee := h.energyFee(ctx)
	out := make([]receiptObject, 0, len(txs))
	var cumulativeGas, logsBefore int64
	for i, tx := range txs {
		id, rpcE := txIDOf(tx)
		if rpcE != nil {
			return rpcErr(rpcE)
		}
		info := byID[id]
		if info == nil {
			return rpcErr(mismatch)
		}
		cumulativeGas += energyOf(info)
		out = append(out, buildReceipt(block, blockID, i, id, info, cumulativeGas, logsBefore, fee))
		logsBefore += int64(len(info.GetLog()))
	}
	return okResult(out)
}
