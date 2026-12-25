// Method dispatch and the standard eth_* / net_* / web3_* / tron_* methods.
package ethjsonrpc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// defaultEnergyFee is used when ChainParameters carries no energy fee key
// (or cannot be read). 420 SUN/energy matches the task's documented
// fallback; java-tron's own default is 100 and its current fee travels in
// ChainParameters under "getEnergyFee".
const defaultEnergyFee int64 = 420

// energyFee resolves the current energy fee in SUN from ChainParameters
// keys getEnergyFee | EnergyFee | getEnergyPrice, else defaultEnergyFee.
// There is no per-block history in the backend, so the current fee is used
// for every block (java-tron uses the fee at the block timestamp).
func (h *Handler) energyFee(ctx context.Context) int64 {
	list, err := h.b.ChainParameters(ctx)
	if err != nil {
		return defaultEnergyFee
	}
	for _, key := range []string{"getEnergyFee", "EnergyFee", "getEnergyPrice"} {
		for _, p := range list {
			if p.GetKey() == key {
				return p.GetValue()
			}
		}
	}
	return defaultEnergyFee
}

// resolveBlock loads the block a tag selects: by-hash tags and numeric
// heights go to BlockByID/BlockByNum(false); head-family tags go to
// NowBlock(solid). ErrNotFound propagates for callers to map to null.
func (h *Handler) resolveBlock(ctx context.Context, tag blockTag) (*core.Block, error) {
	switch {
	case tag.byHash != nil:
		return h.b.BlockByID(ctx, *tag.byHash)
	case tag.num >= 0:
		return h.b.BlockByNum(ctx, tag.num, false)
	default:
		return h.b.NowBlock(ctx, tag.solid)
	}
}

func isNotFoundErr(err error) bool { return errors.Is(err, backend.ErrNotFound) }

// dispatch routes one validated request to its method implementation.
func (h *Handler) dispatch(ctx context.Context, req rpcRequest) (json.RawMessage, *backend.RPCError) {
	p := req.params
	switch req.method {
	case "web3_clientVersion":
		return okResult("GoTron/v1.0.0")
	case "web3_sha3":
		data, err := p.stringAt(0)
		if err != nil {
			return rpcErr(invalidParams("%v", err))
		}
		b, err := decodeHexData(data)
		if err != nil {
			return rpcErr(invalidParams("%v", err))
		}
		sum := keccak256Sum(b)
		return okResult("0x" + hex.EncodeToString(sum[:]))
	case "net_version":
		return okResult(strconv.FormatUint(h.b.ChainID(), 10))
	case "net_listening":
		return okResult(true)
	case "net_peerCount":
		return h.netPeerCount(ctx)
	case "eth_protocolVersion":
		block, err := h.b.NowBlock(ctx, false)
		if err != nil {
			return rpcErr(backend.JSONRPCError(err))
		}
		return okResult(quantity(uint64(uint32(block.GetBlockHeader().GetRawData().GetVersion()))))
	case "eth_syncing":
		return okResult(false)
	case "eth_chainId":
		return okResult(quantity(h.b.ChainID()))
	case "eth_blockNumber":
		block, err := h.b.NowBlock(ctx, false)
		if err != nil {
			return rpcErr(backend.JSONRPCError(err))
		}
		return okResult(quantityInt64(block.GetBlockHeader().GetRawData().GetNumber()))
	case "eth_gasPrice":
		return okResult(quantityInt64(h.energyFee(ctx)))
	case "eth_getBalance":
		return h.ethGetBalance(ctx, p)
	case "eth_getCode":
		return h.ethGetCode(ctx, p)
	case "eth_getStorageAt":
		return h.ethGetStorageAt(ctx, p)
	case "eth_getTransactionCount":
		// TRON has no account nonce. Default (compat) answers 0x0 so that
		// MetaMask/Foundry dev flows work; java-tron returns -32601.
		// See WithCompatNonceZero.
		if h.compatNonceZero {
			return okResult("0x0")
		}
		return rpcErr(&backend.RPCError{Code: backend.RPCMethodNotFound,
			Message: "the method eth_getTransactionCount does not exist/is not available"})
	case "eth_call":
		return h.ethCall(ctx, p, false)
	case "eth_estimateGas":
		return h.ethCall(ctx, p, true)
	case "eth_getBlockByNumber":
		return h.ethGetBlockByNumber(ctx, p)
	case "eth_getBlockByHash":
		return h.ethGetBlockByHash(ctx, p)
	case "eth_getBlockTransactionCountByNumber":
		return h.ethGetBlockTxCount(ctx, p, false)
	case "eth_getBlockTransactionCountByHash":
		return h.ethGetBlockTxCount(ctx, p, true)
	case "eth_getTransactionByHash":
		return h.ethGetTransactionByHash(ctx, p)
	case "eth_getTransactionByBlockNumberAndIndex":
		return h.ethGetTransactionByIndex(ctx, p, false)
	case "eth_getTransactionByBlockHashAndIndex":
		return h.ethGetTransactionByIndex(ctx, p, true)
	case "eth_getTransactionReceipt":
		return h.ethGetTransactionReceipt(ctx, p)
	case "eth_getBlockReceipts":
		return h.ethGetBlockReceipts(ctx, p)
	case "eth_newFilter":
		return h.ethNewFilter(ctx, p)
	case "eth_newBlockFilter":
		return h.ethNewBlockFilter(ctx)
	case "eth_newPendingTransactionFilter":
		return h.ethNewPendingTxFilter(ctx)
	case "eth_getFilterChanges":
		return h.ethGetFilterChanges(ctx, p)
	case "eth_getFilterLogs":
		return h.ethGetFilterLogs(ctx, p)
	case "eth_uninstallFilter":
		return h.ethUninstallFilter(p)
	case "eth_getLogs":
		return h.ethGetLogs(ctx, p)
	case "eth_sendRawTransaction", "tron_sendRawTransaction":
		return h.ethSendRawTransaction(ctx, p)
	case "eth_accounts":
		return h.ethAccounts(ctx)
	case "eth_sendTransaction":
		return h.ethSendTransaction(ctx, p)
	}
	if res, handled, rpcE := h.dispatchAdmin(ctx, req.method, p); handled {
		return res, rpcE
	}
	return rpcErr(&backend.RPCError{Code: backend.RPCMethodNotFound,
		Message: fmt.Sprintf("the method %s does not exist/is not available", req.method)})
}

func (h *Handler) netPeerCount(ctx context.Context) (json.RawMessage, *backend.RPCError) {
	info, err := h.b.NodeInfo(ctx)
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	// NodeInfo.PeerInfoList is the peer list (java-tron getPeerList()).
	n := len(info.GetPeerInfoList())
	if n == 0 {
		// Fallback: ListNodes length, for engines that do not fill peers.
		nodes, err := h.b.ListNodes(ctx)
		if err != nil {
			return rpcErr(backend.JSONRPCError(err))
		}
		n = len(nodes)
	}
	return okResult(quantity(uint64(n)))
}

// --- state reads ----------------------------------------------------------

func (h *Handler) ethGetBalance(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	addrStr, err := p.stringAt(0)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	addr, err := parseAddress(addrStr)
	if err != nil {
		return rpcErr(invalidParams("invalid address %q", addrStr))
	}
	tag, err := p.tagAt(1)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	acct, err := h.b.GetAccount(ctx, addr, tag.solidOf())
	if err != nil {
		if isNotFoundErr(err) {
			return okResult("0x0")
		}
		return rpcErr(backend.JSONRPCError(err))
	}
	bal := acct.GetBalance()
	if bal < 0 {
		bal = 0
	}
	return okResult(quantity(uint64(bal)))
}

func (h *Handler) ethGetCode(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	addrStr, err := p.stringAt(0)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	addr, err := parseAddress(addrStr)
	if err != nil {
		return rpcErr(invalidParams("invalid address %q", addrStr))
	}
	if _, err := p.tagAt(1); err != nil { // validated; backend serves one view
		return rpcErr(invalidParams("%v", err))
	}
	info, err := h.b.GetContractInfo(ctx, addr)
	if err != nil {
		if isNotFoundErr(err) {
			return okResult("0x")
		}
		return rpcErr(backend.JSONRPCError(err))
	}
	return okResult("0x" + hex.EncodeToString(info.GetRuntimecode()))
}

func (h *Handler) ethGetStorageAt(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	addrStr, err := p.stringAt(0)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	addr, err := parseAddress(addrStr)
	if err != nil {
		return rpcErr(invalidParams("invalid address %q", addrStr))
	}
	slotRaw, ok := p.get(1)
	if !ok {
		return rpcErr(invalidParams("missing parameter 1"))
	}
	slot, err := parseSlot(slotRaw)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	if _, err := p.tagAt(2); err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	// backend.GetStorageAt has no solid view; the tag is validated only.
	v, err := h.b.GetStorageAt(ctx, addr, slot)
	if err != nil {
		if isNotFoundErr(err) {
			return okResult("0x" + zeroHex(32))
		}
		return rpcErr(backend.JSONRPCError(err))
	}
	return okResult("0x" + hex.EncodeToString(v[:]))
}

// --- eth_call / eth_estimateGas -------------------------------------------

// parseCallArgs converts an eth_call argument object into a trigger request.
// from absent/empty => the zero EVM address as TRON (0x41||zeros); to
// absent/empty/"0x" => empty contract address (creation simulation);
// input wins over data.
func parseCallArgs(p params) (*core.TriggerSmartContract, blockTag, int64, *backend.RPCError) {
	raw, ok := p.get(0)
	if !ok {
		return nil, blockTag{}, 0, invalidParams("missing parameter 0")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, blockTag{}, 0, invalidParams("parameter 0 must be an object")
	}
	strField := func(name string) (string, bool, *backend.RPCError) {
		v, present := obj[name]
		if !present || strings.TrimSpace(string(v)) == "null" {
			return "", false, nil
		}
		s, err := rawString(v)
		if err != nil {
			return "", false, invalidParams("field %q must be a string", name)
		}
		return s, true, nil
	}
	fromStr, fromPresent, rerr := strField("from")
	if rerr != nil {
		return nil, blockTag{}, 0, rerr
	}
	from := tron.FromEVM(tron.EVMAddress{})
	if fromPresent && fromStr != "" && fromStr != "0x" {
		a, err := parseAddress(fromStr)
		if err != nil {
			return nil, blockTag{}, 0, invalidParams("invalid from address %q", fromStr)
		}
		from = a
	}
	toStr, toPresent, rerr := strField("to")
	if rerr != nil {
		return nil, blockTag{}, 0, rerr
	}
	var to []byte
	if toPresent && toStr != "" && toStr != "0x" {
		a, err := parseAddress(toStr)
		if err != nil {
			return nil, blockTag{}, 0, invalidParams("invalid to address %q", toStr)
		}
		to = a.Bytes()
	}
	dataStr, dataPresent, rerr := strField("data")
	if rerr != nil {
		return nil, blockTag{}, 0, rerr
	}
	inputStr, inputPresent, rerr := strField("input")
	if rerr != nil {
		return nil, blockTag{}, 0, rerr
	}
	chosen, chosenPresent := dataStr, dataPresent
	if inputPresent {
		chosen, chosenPresent = inputStr, true // input wins over data
	}
	var data []byte
	if chosenPresent {
		b, err := decodeHexData(chosen)
		if err != nil {
			return nil, blockTag{}, 0, invalidParams("%v", err)
		}
		data = b
	}
	var value int64
	if v, present := obj["value"]; present && strings.TrimSpace(string(v)) != "null" {
		if s, isStr := quantityStringValue(v); isStr && s == "" {
			value = 0
		} else {
			n, err := parseQuantityInt64(v)
			if err != nil {
				return nil, blockTag{}, 0, invalidParams("invalid value: %v", err)
			}
			value = n
		}
	}
	var feeLimit int64
	if v, present := obj["gas"]; present && strings.TrimSpace(string(v)) != "null" {
		if s, isStr := quantityStringValue(v); isStr && (s == "" || s == "0x") {
			feeLimit = 0
		} else {
			n, err := parseQuantityInt64(v)
			if err != nil {
				return nil, blockTag{}, 0, invalidParams("invalid gas: %v", err)
			}
			feeLimit = n
		}
	}
	tag, err := p.tagAt(1)
	if err != nil {
		return nil, blockTag{}, 0, invalidParams("%v", err)
	}
	req := &core.TriggerSmartContract{
		OwnerAddress:    from.Bytes(),
		ContractAddress: to,
		Data:            data,
		CallValue:       value,
	}
	return req, tag, feeLimit, nil
}

func quantityStringValue(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || raw[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func (h *Handler) ethCall(ctx context.Context, p params, estimate bool) (json.RawMessage, *backend.RPCError) {
	req, tag, feeLimit, rpcE := parseCallArgs(p)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	sim, err := h.b.TriggerConstantContract(ctx, req, backend.CallOpts{
		Solid: tag.solidOf(), Estimate: estimate, FeeLimit: feeLimit,
	})
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	if sim == nil {
		return rpcErr(&backend.RPCError{Code: backend.RPCInternalError, Message: "internal error"})
	}
	if sim.Err() != nil {
		// Revert surfaces as code 3 with 0x data via JSONRPCError.
		return rpcErr(backend.JSONRPCError(sim.Err()))
	}
	if estimate {
		return okResult(quantityInt64(sim.EnergyUsed))
	}
	return okResult("0x" + hex.EncodeToString(sim.ReturnData))
}

// --- blocks ---------------------------------------------------------------

func (h *Handler) blockByParams(ctx context.Context, p params, byHash bool) (*core.Block, *backend.RPCError) {
	var tag blockTag
	if byHash {
		s, err := p.stringAt(0)
		if err != nil {
			return nil, invalidParams("%v", err)
		}
		hash, err := parseHash(s)
		if err != nil {
			return nil, invalidParams("%v", err)
		}
		id := tron.BlockID(hash)
		tag = blockTag{num: -1, byHash: &id}
	} else {
		t, err := p.tagAt(0)
		if err != nil {
			return nil, invalidParams("%v", err)
		}
		tag = t
	}
	block, err := h.resolveBlock(ctx, tag)
	if err != nil {
		if isNotFoundErr(err) {
			return nil, nil
		}
		return nil, backend.JSONRPCError(err)
	}
	return block, nil
}

func (h *Handler) ethGetBlockByNumber(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	return h.ethGetBlock(ctx, p, false)
}

func (h *Handler) ethGetBlockByHash(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	return h.ethGetBlock(ctx, p, true)
}

func (h *Handler) ethGetBlock(ctx context.Context, p params, byHash bool) (json.RawMessage, *backend.RPCError) {
	fullTx, err := p.boolAt(1, false)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	block, rpcE := h.blockByParams(ctx, p, byHash)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	if block == nil {
		return nullResult, nil
	}
	height := block.GetBlockHeader().GetRawData().GetNumber()
	infos, err := h.b.TransactionInfosByBlockNum(ctx, height, false)
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	obj, rpcE := buildBlockObject(block, fullTx, infosByID(infos), h.energyFee(ctx))
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	return okResult(obj)
}

func (h *Handler) ethGetBlockTxCount(ctx context.Context, p params, byHash bool) (json.RawMessage, *backend.RPCError) {
	block, rpcE := h.blockByParams(ctx, p, byHash)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	if block == nil {
		return nullResult, nil
	}
	return okResult(quantity(uint64(len(block.GetTransactions()))))
}

// --- transactions ---------------------------------------------------------

func (h *Handler) ethGetTransactionByHash(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	s, err := p.stringAt(0)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	hash, err := parseHash(s)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	id := tron.TxID(hash)
	info, infoErr := h.b.TransactionInfoByID(ctx, id, false)
	if infoErr != nil && !isNotFoundErr(infoErr) {
		return rpcErr(backend.JSONRPCError(infoErr))
	}
	tx, txErr := h.b.TransactionByID(ctx, id, false)
	if txErr != nil && !isNotFoundErr(txErr) {
		return rpcErr(backend.JSONRPCError(txErr))
	}
	if txErr != nil { // tx not found (with or without an info)
		return nullResult, nil
	}
	fee := h.energyFee(ctx)
	if infoErr != nil {
		// Pending: known tx, no receipt yet. Block fields are null (the
		// eth standard; java-tron's pending shape emits "0x" strings).
		return okResult(buildTxObject(tx, id, &txContext{pending: true}, 0, fee))
	}
	block, err := h.b.BlockByNum(ctx, info.GetBlockNumber(), false)
	if err != nil {
		if isNotFoundErr(err) {
			return nullResult, nil
		}
		return rpcErr(backend.JSONRPCError(err))
	}
	idx := findTxIndex(block, id)
	if idx < 0 {
		return nullResult, nil
	}
	blockID, err := tronjson.BlockID(block.GetBlockHeader())
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	return okResult(buildTxObject(tx, id, &txContext{
		block: block, blockID: blockID, index: idx,
	}, energyOf(info), fee))
}

func (h *Handler) ethGetTransactionByIndex(ctx context.Context, p params, byHash bool) (json.RawMessage, *backend.RPCError) {
	block, rpcE := h.blockByParams(ctx, p, byHash)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	if block == nil {
		return nullResult, nil
	}
	idxRaw, ok := p.get(1)
	if !ok {
		return rpcErr(invalidParams("missing parameter 1"))
	}
	idxU, err := parseQuantityUint64(idxRaw)
	if err != nil {
		return rpcErr(invalidParams("invalid index: %v", err))
	}
	txs := block.GetTransactions()
	if idxU >= uint64(len(txs)) {
		return nullResult, nil
	}
	tx := txs[idxU]
	id, rpcE := txIDOf(tx)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	height := block.GetBlockHeader().GetRawData().GetNumber()
	infos, err := h.b.TransactionInfosByBlockNum(ctx, height, false)
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	blockID, err := tronjson.BlockID(block.GetBlockHeader())
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	energy := energyOf(infosByID(infos)[id])
	return okResult(buildTxObject(tx, id, &txContext{
		block: block, blockID: blockID, index: int(idxU),
	}, energy, h.energyFee(ctx)))
}

// --- receipt --------------------------------------------------------------

// Receipt status mirrors java-tron's TransactionReceipt:
// `info.Receipt.Result value <= 1 ? "0x1" : "0x0"`. The pb enum
// Transaction_ResultContractResult is DEFAULT=0, SUCCESS=1, REVERT=2,
// BAD_JUMP_DESTINATION=3, ... so <=1 means DEFAULT or SUCCESS.
func (h *Handler) ethGetTransactionReceipt(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	s, err := p.stringAt(0)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	hash, err := parseHash(s)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	id := tron.TxID(hash)
	info, err := h.b.TransactionInfoByID(ctx, id, false)
	if err != nil {
		if isNotFoundErr(err) {
			return nullResult, nil
		}
		return rpcErr(backend.JSONRPCError(err))
	}
	block, err := h.b.BlockByNum(ctx, info.GetBlockNumber(), false)
	if err != nil {
		if isNotFoundErr(err) {
			return nullResult, nil
		}
		return rpcErr(backend.JSONRPCError(err))
	}
	idx := findTxIndex(block, id)
	if idx < 0 {
		return nullResult, nil
	}
	height := block.GetBlockHeader().GetRawData().GetNumber()
	infos, err := h.b.TransactionInfosByBlockNum(ctx, height, false)
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	byID := infosByID(infos)
	// Cumulative gas includes this tx, summed over block txs[0..idx] via the
	// infos-by-txID map; likewise logs before this tx offset its logIndex.
	var cumulativeGas, logsBefore int64
	for j := 0; j <= idx; j++ {
		tid, tidErr := tronjson.TxID(block.GetTransactions()[j])
		if tidErr != nil {
			continue
		}
		cumulativeGas += energyOf(byID[tid])
		if j < idx && byID[tid] != nil {
			logsBefore += int64(len(byID[tid].GetLog()))
		}
	}
	blockID, err := tronjson.BlockID(block.GetBlockHeader())
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	return okResult(buildReceipt(block, blockID, idx, id, info, cumulativeGas, logsBefore, h.energyFee(ctx)))
}

// buildReceipt encodes the receipt of block.Transactions[idx]. cumulativeGas
// includes that transaction; logsBefore counts the logs of earlier ones.
func buildReceipt(block *core.Block, blockID tron.BlockID, idx int, id tron.TxID, info *core.TransactionInfo,
	cumulativeGas, logsBefore, energyFee int64) receiptObject {
	raw := block.GetBlockHeader().GetRawData()
	height := raw.GetNumber()
	blockHashHex := "0x" + blockID.Hex()
	ci := firstContract(block.GetTransactions()[idx])
	status := "0x0"
	if info.GetReceipt().GetResult() <= core.Transaction_Result_SUCCESS {
		status = "0x1"
	}
	var contractAddress *string
	if len(info.GetContractAddress()) > 0 {
		s := evmHex(info.GetContractAddress())
		contractAddress = &s
	}
	logs := make([]ethLog, 0, len(info.GetLog()))
	for i, lg := range info.GetLog() {
		logs = append(logs, ethLog{
			Address:          evmHex(lg.GetAddress()),
			Topics:           logTopics(lg.GetTopics()),
			Data:             "0x" + hex.EncodeToString(lg.GetData()),
			BlockHash:        blockHashHex,
			BlockNumber:      quantityInt64(height),
			TransactionHash:  "0x" + id.Hex(),
			TransactionIndex: quantity(uint64(idx)),
			LogIndex:         quantityInt64(logsBefore + int64(i)),
			Removed:          false,
			BlockTimestamp:   quantityInt64(raw.GetTimestamp() / 1000),
		})
	}
	return receiptObject{
		TransactionHash:   "0x" + id.Hex(),
		TransactionIndex:  quantity(uint64(idx)),
		BlockHash:         blockHashHex,
		BlockNumber:       quantityInt64(height),
		From:              ci.fromHex(),
		To:                ci.toPtr(),
		CumulativeGasUsed: quantityInt64(cumulativeGas),
		GasUsed:           quantityInt64(energyOf(info)),
		EffectiveGasPrice: quantityInt64(energyFee),
		ContractAddress:   contractAddress,
		Status:            status,
		Type:              "0x0",
		Logs:              logs,
		LogsBloom:         logsBloom(info.GetLog()),
	}
}

// --- logs -----------------------------------------------------------------

func (h *Handler) ethGetLogs(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	q, rpcE := h.parseLogQuery(ctx, p)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	return h.queryLogs(ctx, q)
}

// parseLogQuery parses the filter object shared by eth_getLogs and
// eth_newFilter.
func (h *Handler) parseLogQuery(ctx context.Context, p params) (backend.LogQuery, *backend.RPCError) {
	none := backend.LogQuery{}
	raw, ok := p.get(0)
	if !ok {
		return none, invalidParams("missing parameter 0")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return none, invalidParams("parameter 0 must be an object")
	}
	q := backend.LogQuery{FromBlock: backend.LatestBlock, ToBlock: backend.LatestBlock}
	// Bounds first (they resolve the solid head when needed).
	for _, field := range []string{"fromBlock", "toBlock"} {
		v, present := obj[field]
		if !present || strings.TrimSpace(string(v)) == "null" {
			continue
		}
		bound, rpcE := h.logBound(ctx, v)
		if rpcE != nil {
			return none, rpcE
		}
		if field == "fromBlock" {
			q.FromBlock = bound
		} else {
			q.ToBlock = bound
		}
	}
	if v, present := obj["blockHash"]; present && strings.TrimSpace(string(v)) != "null" {
		s, err := rawString(v)
		if err != nil {
			return none, invalidParams("invalid blockHash: %v", err)
		}
		hash, err := parseHash(s)
		if err != nil {
			return none, invalidParams("%v", err)
		}
		id := tron.BlockID(hash)
		q.BlockID = &id // overrides the range
	}
	if v, present := obj["address"]; present && strings.TrimSpace(string(v)) != "null" {
		addrs, rpcE := parseLogAddresses(v)
		if rpcE != nil {
			return none, rpcE
		}
		q.Addresses = addrs
	}
	if v, present := obj["topics"]; present && strings.TrimSpace(string(v)) != "null" {
		topics, rpcE := parseLogTopics(v)
		if rpcE != nil {
			return none, rpcE
		}
		q.Topics = topics
	}
	return q, nil
}

// queryLogs runs q and encodes the result (eth_getLogs, eth_getFilterLogs).
func (h *Handler) queryLogs(ctx context.Context, q backend.LogQuery) (json.RawMessage, *backend.RPCError) {
	events, err := h.b.GetLogs(ctx, q)
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	blocks := map[int64]*core.Block{}
	out := make([]ethLog, 0, len(events))
	for _, ev := range events {
		block, cached := blocks[ev.Height]
		if !cached {
			b, err := h.b.BlockByNum(ctx, ev.Height, false)
			if err != nil {
				// Cannot render blockTimestamp/index honestly: propagate.
				return rpcErr(backend.JSONRPCError(err))
			}
			block = b
			blocks[ev.Height] = b
		}
		out = append(out, eventLog(ev, block, block.GetBlockHeader().GetRawData().GetTimestamp()))
	}
	return okResult(out)
}

// logBound converts a from/toBlock value to a LogQuery bound.
func (h *Handler) logBound(ctx context.Context, raw json.RawMessage) (int64, *backend.RPCError) {
	tag, err := parseBlockTag(raw)
	if err != nil {
		return 0, invalidParams("%v", err)
	}
	if tag.byHash != nil {
		return 0, invalidParams("blockHash object not allowed here")
	}
	switch {
	case tag.solid:
		block, err := h.b.NowBlock(ctx, true)
		if err != nil {
			return 0, backend.JSONRPCError(err)
		}
		return block.GetBlockHeader().GetRawData().GetNumber(), nil
	case tag.num < 0:
		return backend.LatestBlock, nil
	default:
		return tag.num, nil
	}
}

func parseLogAddresses(raw json.RawMessage) ([]tron.Address, *backend.RPCError) {
	addOne := func(s string) (tron.Address, *backend.RPCError) {
		a, err := parseAddress(s)
		if err != nil {
			return tron.Address{}, invalidParams("invalid address %q", s)
		}
		return a, nil
	}
	s := strings.TrimSpace(string(raw))
	if len(s) > 0 && s[0] == '[' {
		var elems []json.RawMessage
		if err := json.Unmarshal(raw, &elems); err != nil {
			return nil, invalidParams("invalid address list")
		}
		out := make([]tron.Address, 0, len(elems))
		for _, e := range elems {
			str, err := rawString(e)
			if err != nil {
				return nil, invalidParams("invalid address in list")
			}
			a, rpcE := addOne(str)
			if rpcE != nil {
				return nil, rpcE
			}
			out = append(out, a)
		}
		return out, nil
	}
	str, err := rawString(raw)
	if err != nil {
		return nil, invalidParams("invalid address")
	}
	a, rpcE := addOne(str)
	if rpcE != nil {
		return nil, rpcE
	}
	return []tron.Address{a}, nil
}

// parseLogTopics converts filter topics to [][]tron.Hash: up to 4 positions,
// null/empty position = wildcard (nil entry), a string = one alternative,
// an array = OR alternatives. A null inside an alternatives array rejects
// (java-tron), as does a position beyond the fourth.
func parseLogTopics(raw json.RawMessage) ([][]tron.Hash, *backend.RPCError) {
	var elems []json.RawMessage
	if err := json.Unmarshal(raw, &elems); err != nil {
		return nil, invalidParams("topics must be an array")
	}
	if len(elems) > 4 {
		return nil, invalidParams("topics size should be <= 4")
	}
	out := make([][]tron.Hash, 0, len(elems))
	for _, e := range elems {
		s := strings.TrimSpace(string(e))
		switch {
		case s == "null":
			out = append(out, nil)
		case len(s) > 0 && s[0] == '"':
			str, err := rawString(e)
			if err != nil {
				return nil, invalidParams("invalid topic")
			}
			th, err := parseTopic(str)
			if err != nil {
				return nil, invalidParams("%v", err)
			}
			out = append(out, []tron.Hash{th})
		case len(s) > 0 && s[0] == '[':
			var subs []json.RawMessage
			if err := json.Unmarshal(e, &subs); err != nil {
				return nil, invalidParams("invalid topic alternatives")
			}
			if len(subs) == 0 {
				out = append(out, nil)
				continue
			}
			alts := make([]tron.Hash, 0, len(subs))
			for _, sub := range subs {
				str, err := rawString(sub) // null member rejects here
				if err != nil {
					return nil, invalidParams("invalid topic in alternatives")
				}
				th, err := parseTopic(str)
				if err != nil {
					return nil, invalidParams("%v", err)
				}
				alts = append(alts, th)
			}
			out = append(out, alts)
		default:
			return nil, invalidParams("invalid topic")
		}
	}
	return out, nil
}

// --- raw transaction broadcast --------------------------------------------

func (h *Handler) ethSendRawTransaction(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	s, err := p.stringAt(0)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	b, err := decodeHexData(s)
	if err != nil || len(b) == 0 {
		return rpcErr(invalidParams("invalid raw transaction hex"))
	}
	tx := &core.Transaction{}
	if err := proto.Unmarshal(b, tx); err != nil {
		return rpcErr(invalidParams("invalid raw transaction: %v", err))
	}
	res, err := h.b.BroadcastTransaction(ctx, tx)
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	if res == nil {
		return rpcErr(&backend.RPCError{Code: backend.RPCInternalError, Message: "internal error"})
	}
	if !res.Accepted {
		if res.Err() != nil {
			return rpcErr(backend.JSONRPCError(res.Err()))
		}
		return rpcErr(&backend.RPCError{Code: backend.RPCServerError, Message: "transaction rejected"})
	}
	id := res.TxID
	if id.IsZero() {
		computed, err := tronjson.TxID(tx)
		if err != nil {
			return rpcErr(backend.JSONRPCError(err))
		}
		id = computed
	}
	return okResult("0x" + id.Hex())
}
