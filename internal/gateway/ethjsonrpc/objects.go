// Wire objects: Ethereum block / transaction / receipt / log shapes,
// mirroring java-tron's jsonrpc/types builders with the divergences noted
// where they occur (see per-method comments in methods.go).
package ethjsonrpc

import (
	"encoding/hex"
	"fmt"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"golang.org/x/crypto/sha3"
	"google.golang.org/protobuf/proto"
)

// --- contract unpacking ---------------------------------------------------

// contractInfo is the subset of a tx's first contract that Ethereum shapes
// need. Slices are raw proto bytes (20- or 21-byte addresses).
type contractInfo struct {
	owner  []byte
	to     []byte
	hasTo  bool
	amount int64
	input  []byte // TriggerSmartContract.data, or CreateSmartContract bytecode
}

// unpackContract decodes contract.Parameter into the concrete message named
// by contract.Type (type URL checked only loosely: the payload is decoded
// directly) and extracts owner/to/amount/input for the known types.
// Unknown or undecodable parameters keep the zero info: empty owner (the
// zero address), no `to`, zero amount.
func unpackContract(c *core.Transaction_Contract) contractInfo {
	var out contractInfo
	if c == nil || c.Parameter == nil {
		return out
	}
	setTo := func(b []byte) {
		if len(b) > 0 {
			out.to, out.hasTo = b, true
		}
	}
	unmarshal := func(msg proto.Message) bool {
		if err := proto.Unmarshal(c.Parameter.Value, msg); err != nil {
			return false
		}
		return true
	}
	switch c.Type {
	case core.Transaction_Contract_TransferContract:
		m := &core.TransferContract{}
		if unmarshal(m) {
			out.owner, out.amount = m.OwnerAddress, m.Amount
			setTo(m.ToAddress)
		}
	case core.Transaction_Contract_TransferAssetContract:
		m := &core.TransferAssetContract{}
		if unmarshal(m) {
			out.owner, out.amount = m.OwnerAddress, m.Amount
			setTo(m.ToAddress)
		}
	case core.Transaction_Contract_TriggerSmartContract:
		m := &core.TriggerSmartContract{}
		if unmarshal(m) {
			out.owner, out.amount, out.input = m.OwnerAddress, m.CallValue, m.Data
			setTo(m.ContractAddress)
		}
	case core.Transaction_Contract_CreateSmartContract:
		m := &core.CreateSmartContract{}
		if unmarshal(m) {
			out.owner = m.OwnerAddress
			if m.NewContract != nil {
				out.amount = m.NewContract.CallValue
				out.input = m.NewContract.Bytecode
			}
		}
	case core.Transaction_Contract_AccountCreateContract:
		m := &core.AccountCreateContract{}
		if unmarshal(m) {
			out.owner = m.OwnerAddress
			setTo(m.AccountAddress)
		}
	case core.Transaction_Contract_FreezeBalanceV2Contract:
		m := &core.FreezeBalanceV2Contract{}
		if unmarshal(m) {
			out.owner, out.amount = m.OwnerAddress, m.FrozenBalance
		}
	case core.Transaction_Contract_UnfreezeBalanceV2Contract:
		m := &core.UnfreezeBalanceV2Contract{}
		if unmarshal(m) {
			out.owner, out.amount = m.OwnerAddress, m.UnfreezeBalance
		}
	case core.Transaction_Contract_WithdrawExpireUnfreezeContract:
		m := &core.WithdrawExpireUnfreezeContract{}
		if unmarshal(m) {
			out.owner = m.OwnerAddress // only field in the pb message
		}
	case core.Transaction_Contract_DelegateResourceContract:
		m := &core.DelegateResourceContract{}
		if unmarshal(m) {
			out.owner, out.amount = m.OwnerAddress, m.Balance
			setTo(m.ReceiverAddress)
		}
	case core.Transaction_Contract_UnDelegateResourceContract:
		m := &core.UnDelegateResourceContract{}
		if unmarshal(m) {
			out.owner, out.amount = m.OwnerAddress, m.Balance
			setTo(m.ReceiverAddress)
		}
	case core.Transaction_Contract_CancelAllUnfreezeV2Contract:
		m := &core.CancelAllUnfreezeV2Contract{}
		if unmarshal(m) {
			out.owner = m.OwnerAddress // only field in the pb message
		}
	case core.Transaction_Contract_FreezeBalanceContract:
		m := &core.FreezeBalanceContract{}
		if unmarshal(m) {
			out.owner, out.amount = m.OwnerAddress, m.FrozenBalance
			setTo(m.ReceiverAddress)
		}
	case core.Transaction_Contract_UnfreezeBalanceContract:
		m := &core.UnfreezeBalanceContract{}
		if unmarshal(m) {
			out.owner = m.OwnerAddress // no amount field in the pb message
			setTo(m.ReceiverAddress)
		}
	case core.Transaction_Contract_VoteWitnessContract:
		m := &core.VoteWitnessContract{}
		if unmarshal(m) {
			out.owner = m.OwnerAddress
			for _, v := range m.Votes {
				out.amount += v.VoteCount // java-tron sums vote counts
			}
			if len(m.Votes) > 0 {
				setTo(m.Votes[0].VoteAddress)
			}
		}
	case core.Transaction_Contract_WithdrawBalanceContract:
		m := &core.WithdrawBalanceContract{}
		if unmarshal(m) {
			out.owner = m.OwnerAddress
		}
	default:
		// owner empty => zero address, no `to`, amount 0 (see doc comment).
	}
	return out
}

func firstContract(tx *core.Transaction) contractInfo {
	contracts := tx.GetRawData().GetContract()
	if len(contracts) == 0 {
		return contractInfo{}
	}
	return unpackContract(contracts[0])
}

// fromHex renders the owner as an outbound address (zero when empty).
func (ci contractInfo) fromHex() string {
	if len(ci.owner) == 0 {
		return zeroEVMHex
	}
	return evmHex(ci.owner)
}

func (ci contractInfo) toPtr() *string {
	if !ci.hasTo {
		return nil
	}
	s := evmHex(ci.to)
	return &s
}

// --- transaction object ---------------------------------------------------

type txObject struct {
	Hash             string  `json:"hash"`
	Nonce            string  `json:"nonce"`
	BlockHash        *string `json:"blockHash"`
	BlockNumber      *string `json:"blockNumber"`
	TransactionIndex *string `json:"transactionIndex"`
	From             string  `json:"from"`
	To               *string `json:"to"`
	Gas              string  `json:"gas"`
	GasPrice         string  `json:"gasPrice"`
	Value            string  `json:"value"`
	Input            string  `json:"input"`
	Type             string  `json:"type"`
	V                string  `json:"v"`
	R                string  `json:"r"`
	S                string  `json:"s"`
}

// txContext locates a transaction inside its block; pending=true renders
// null block fields (the eth standard for unconfirmed txs, diverging from
// java-tron's pending constructor which emits "0x" strings).
type txContext struct {
	block   *core.Block
	blockID tron.BlockID
	index   int
	pending bool
}

// buildTxObject renders tx in Ethereum shape. energyUsed/gasPrice come from
// the caller (receipt data for confirmed txs, zero/current fee for pending).
func buildTxObject(tx *core.Transaction, id tron.TxID, ctx *txContext, energyUsed, energyFee int64) txObject {
	ci := firstContract(tx)
	out := txObject{
		Hash:     "0x" + id.Hex(),
		Nonce:    "0x0",
		From:     ci.fromHex(),
		To:       ci.toPtr(),
		Gas:      quantityInt64(energyUsed),
		GasPrice: quantityInt64(energyFee),
		Value:    quantityInt64(ci.amount),
		Input:    "0x" + hex.EncodeToString(ci.input),
		Type:     "0x0",
	}
	if ctx != nil && !ctx.pending {
		bh, bn, ti := "0x"+ctx.blockID.Hex(), quantityInt64(ctx.block.GetBlockHeader().GetRawData().GetNumber()), quantity(uint64(ctx.index))
		out.BlockHash, out.BlockNumber, out.TransactionIndex = &bh, &bn, &ti
	}
	// Signature, java-tron style: r||s||v from sig[0] when present.
	out.R, out.S, out.V = "0x"+zeroHex(32), "0x"+zeroHex(32), "0x00"
	if sigs := tx.GetSignature(); len(sigs) > 0 && len(sigs[0]) >= 65 {
		out.R = "0x" + hex.EncodeToString(sigs[0][:32])
		out.S = "0x" + hex.EncodeToString(sigs[0][32:64])
		out.V = "0x" + hex.EncodeToString(sigs[0][64:65])
	}
	return out
}

func zeroHex(n int) string {
	b := make([]byte, n)
	return hex.EncodeToString(b)
}

// txIDOf computes a transaction ID, returning an RPC error on failure.
func txIDOf(tx *core.Transaction) (tron.TxID, *backend.RPCError) {
	id, err := tronjson.TxID(tx)
	if err != nil {
		return tron.TxID{}, backend.JSONRPCError(fmt.Errorf("compute txID: %w", err))
	}
	return id, nil
}

// findTxIndex returns the index of id in block, or -1.
func findTxIndex(block *core.Block, id tron.TxID) int {
	for i, tx := range block.GetTransactions() {
		if tid, err := tronjson.TxID(tx); err == nil && tid == id {
			return i
		}
	}
	return -1
}

// infosByID indexes receipts by transaction ID (info.Id when 32 bytes).
func infosByID(infos []*core.TransactionInfo) map[tron.TxID]*core.TransactionInfo {
	m := make(map[tron.TxID]*core.TransactionInfo, len(infos))
	for _, info := range infos {
		if len(info.GetId()) == 32 {
			m[tron.TxID(info.GetId())] = info
		}
	}
	return m
}

func energyOf(info *core.TransactionInfo) int64 {
	if info == nil {
		return 0
	}
	return info.GetReceipt().GetEnergyUsageTotal()
}

// --- block object ---------------------------------------------------------

type blockObject struct {
	Number           string `json:"number"`
	Hash             string `json:"hash"`
	ParentHash       string `json:"parentHash"`
	Nonce            string `json:"nonce"`
	Sha3Uncles       string `json:"sha3Uncles"`
	LogsBloom        string `json:"logsBloom"`
	TransactionsRoot string `json:"transactionsRoot"`
	StateRoot        string `json:"stateRoot"`
	ReceiptsRoot     string `json:"receiptsRoot"`
	Miner            string `json:"miner"`
	Difficulty       string `json:"difficulty"`
	TotalDifficulty  string `json:"totalDifficulty"`
	ExtraData        string `json:"extraData"`
	Size             string `json:"size"`
	GasLimit         string `json:"gasLimit"`
	GasUsed          string `json:"gasUsed"`
	Timestamp        string `json:"timestamp"`
	Transactions     []any  `json:"transactions"`
	Uncles           []any  `json:"uncles"`
	BaseFeePerGas    string `json:"baseFeePerGas"`
	MixHash          string `json:"mixHash"`
}

// buildBlockObject renders a block in java-tron's BlockResult shape. infos
// keys the energy numbers by txID. energyFee is the current fee (the
// backend carries no historical fee, unlike java-tron's fee-at-timestamp).
func buildBlockObject(block *core.Block, fullTx bool, infos map[tron.TxID]*core.TransactionInfo, energyFee int64) (blockObject, *backend.RPCError) {
	raw := block.GetBlockHeader().GetRawData()
	id, err := tronjson.BlockID(block.GetBlockHeader())
	if err != nil {
		return blockObject{}, backend.JSONRPCError(err)
	}
	miner := zeroEVMHex
	if raw.GetNumber() != 0 {
		miner = evmHex(raw.GetWitnessAddress()) // empty witness => zero addr
	}
	out := blockObject{
		Number:           quantityInt64(raw.GetNumber()),
		Hash:             "0x" + id.Hex(),
		ParentHash:       "0x" + hex.EncodeToString(raw.GetParentHash()),
		Nonce:            "0x" + zeroHex(8),
		Sha3Uncles:       "0x" + zeroHex(32),
		LogsBloom:        "0x" + zeroHex(256),
		TransactionsRoot: "0x" + hex.EncodeToString(raw.GetTxTrieRoot()),
		StateRoot:        "0x" + hex.EncodeToString(raw.GetAccountStateRoot()),
		ReceiptsRoot:     "0x" + zeroHex(32),
		Miner:            miner,
		Difficulty:       "0x0",
		TotalDifficulty:  "0x0",
		ExtraData:        "0x",
		Size:             quantity(uint64(proto.Size(block))),
		Timestamp:        quantityInt64(raw.GetTimestamp() / 1000),
		Transactions:     []any{},
		Uncles:           []any{},
		BaseFeePerGas:    "0x0",
		MixHash:          "0x" + zeroHex(32),
	}
	var gasLimit, gasUsed int64
	for i, tx := range block.GetTransactions() {
		gasLimit += tx.GetRawData().GetFeeLimit()
		tid, rpcErr := txIDOf(tx)
		if rpcErr != nil {
			return blockObject{}, rpcErr
		}
		energy := energyOf(infos[tid])
		gasUsed += energy
		if fullTx {
			out.Transactions = append(out.Transactions, buildTxObject(tx, tid, &txContext{
				block: block, blockID: id, index: i,
			}, energy, energyFee))
		} else {
			out.Transactions = append(out.Transactions, "0x"+tid.Hex())
		}
	}
	out.GasLimit = quantityInt64(gasLimit)
	out.GasUsed = quantityInt64(gasUsed)
	return out, nil
}

// --- logs and receipts ----------------------------------------------------

type ethLog struct {
	Address          string   `json:"address"`
	Topics           []string `json:"topics"`
	Data             string   `json:"data"`
	BlockHash        string   `json:"blockHash"`
	BlockNumber      string   `json:"blockNumber"`
	TransactionHash  string   `json:"transactionHash"`
	TransactionIndex string   `json:"transactionIndex"`
	LogIndex         string   `json:"logIndex"`
	Removed          bool     `json:"removed"`
	BlockTimestamp   string   `json:"blockTimestamp"`
}

func logTopics(topics [][]byte) []string {
	out := make([]string, 0, len(topics))
	for _, t := range topics {
		out = append(out, "0x"+hex.EncodeToString(t))
	}
	return out
}

// keccak256Sum returns legacy Keccak-256 of b (golang.org/x/crypto/sha3).
func keccak256Sum(b []byte) [32]byte {
	h := sha3.NewLegacyKeccak256()
	h.Write(b)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// logsBloom computes the real 2048-bit Ethereum bloom over one tx's logs:
// for each log, keccak256(address20) and keccak256(each topic32) each set
// three bits idx_i = ((h[2i]<<8)|h[2i+1]) & 2047 at byte 255-idx/8, bit
// 1<<(idx%8). With no logs the bloom stays all-zero but is still present.
func logsBloom(logs []*core.TransactionInfo_Log) string {
	var bloom [256]byte
	add := func(h [32]byte) {
		for i := 0; i < 3; i++ {
			idx := (uint16(h[2*i])<<8 | uint16(h[2*i+1])) & 2047
			bloom[255-idx/8] |= 1 << (idx % 8)
		}
	}
	for _, log := range logs {
		addr := evmBytes(log.GetAddress())
		add(keccak256Sum(addr[:]))
		for _, t := range log.GetTopics() {
			var topic32 [32]byte
			copy(topic32[:], t)
			add(keccak256Sum(topic32[:]))
		}
	}
	return "0x" + hex.EncodeToString(bloom[:])
}

type receiptObject struct {
	TransactionHash   string   `json:"transactionHash"`
	TransactionIndex  string   `json:"transactionIndex"`
	BlockHash         string   `json:"blockHash"`
	BlockNumber       string   `json:"blockNumber"`
	From              string   `json:"from"`
	To                *string  `json:"to"`
	CumulativeGasUsed string   `json:"cumulativeGasUsed"`
	GasUsed           string   `json:"gasUsed"`
	EffectiveGasPrice string   `json:"effectiveGasPrice"`
	ContractAddress   *string  `json:"contractAddress"`
	Status            string   `json:"status"`
	Type              string   `json:"type"`
	Logs              []ethLog `json:"logs"`
	LogsBloom         string   `json:"logsBloom"`
}

// eventLog renders an eventbus.ContractLogEvent (eth_getLogs). block
// supplies the timestamp and the transaction index.
func eventLog(ev eventbus.ContractLogEvent, block *core.Block, blockTimestampMs int64) ethLog {
	topics := make([]string, 0, len(ev.Topics))
	if len(ev.Topics) > 0 {
		for _, t := range ev.Topics {
			topics = append(topics, "0x"+hex.EncodeToString(t[:]))
		}
	} else if ev.RawLog != nil {
		topics = logTopics(ev.RawLog.GetTopics())
	}
	data := ev.Data
	addrBytes := ev.ContractAddress.Bytes()
	if ev.RawLog != nil {
		if len(data) == 0 {
			data = ev.RawLog.Data
		}
		if len(ev.RawLog.Address) > 0 {
			addrBytes = ev.RawLog.Address
		}
	}
	txIndex := int64(0)
	if block != nil {
		if idx := findTxIndex(block, ev.TxID); idx >= 0 {
			txIndex = int64(idx)
		}
	}
	return ethLog{
		Address:          evmHex(addrBytes),
		Topics:           topics,
		Data:             "0x" + hex.EncodeToString(data),
		BlockHash:        "0x" + ev.BlockID.Hex(),
		BlockNumber:      quantityInt64(ev.Height),
		TransactionHash:  "0x" + ev.TxID.Hex(),
		TransactionIndex: quantityInt64(txIndex),
		LogIndex:         quantityInt64(ev.LogIndex),
		Removed:          ev.Removed,
		BlockTimestamp:   quantityInt64(blockTimestampMs / 1000),
	}
}
