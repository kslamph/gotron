package ethjsonrpc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"golang.org/x/crypto/sha3"
	"google.golang.org/protobuf/proto"
)

// --- test plumbing ----------------------------------------------------------

type rpcResp struct {
	JSONRPC string            `json:"jsonrpc"`
	ID      json.RawMessage   `json:"id"`
	Result  json.RawMessage   `json:"result"`
	Error   *backend.RPCError `json:"error"`
}

func doBody(t *testing.T, h http.Handler, body string) (int, []byte) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

// P2-13: POSTs must carry application/json (415 otherwise), which blocks
// browser CSRF (text/plain / form posts) against a loopback dev node.
func TestContentTypeRequired(t *testing.T) {
	h := NewHandler(newFake(t))
	body := `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`
	for _, ct := range []string{"", "text/plain", "application/x-www-form-urlencoded", "text/plain; charset=utf-8"} {
		req := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(body))
		if ct != "" {
			req.Header.Set("Content-Type", ct)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Errorf("Content-Type %q: code=%d, want 415", ct, rec.Code)
		}
	}
	for _, ct := range []string{"application/json", "application/json; charset=utf-8"} {
		req := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(body))
		req.Header.Set("Content-Type", ct)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("Content-Type %q: code=%d, want 200 body=%s", ct, rec.Code, rec.Body.String())
		}
	}
}

func call(t *testing.T, h http.Handler, body string) rpcResp {
	t.Helper()
	code, payload := doBody(t, h, body)
	if code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", code, payload)
	}
	var resp rpcResp
	if err := json.Unmarshal(payload, &resp); err != nil {
		t.Fatalf("decode %s: %v", payload, err)
	}
	return resp
}

func callOK(t *testing.T, h http.Handler, method, params string) json.RawMessage {
	t.Helper()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`, method, params)
	resp := call(t, h, body)
	if resp.Error != nil {
		t.Fatalf("%s: unexpected error %+v", method, resp.Error)
	}
	return resp.Result
}

func resultString(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatalf("result %s is not a string: %v", raw, err)
	}
	return s
}

func expectError(t *testing.T, h http.Handler, method, params string, code int) *backend.RPCError {
	t.Helper()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":7,"method":%q,"params":%s}`, method, params)
	resp := call(t, h, body)
	if resp.Error == nil {
		t.Fatalf("%s: expected error code %d, got result %s", method, code, resp.Result)
	}
	if resp.Error.Code != code {
		t.Fatalf("%s: error code = %d, want %d (%+v)", method, resp.Error.Code, code, resp.Error)
	}
	return resp.Error
}

func newFake(t *testing.T) *backend.FakeBackend {
	t.Helper()
	fb := backend.NewFakeBackend(backend.ModeDevNet)
	t.Cleanup(func() { fb.Events().Close() })
	return fb
}

// --- seeding ----------------------------------------------------------------

var (
	ownerEVM    = tron.MustParseEVMHex("0x1111111111111111111111111111111111111111")
	contractEVM = tron.MustParseEVMHex("0x2222222222222222222222222222222222222222")
	witnessEVM  = tron.MustParseEVMHex("0x3333333333333333333333333333333333333333")
	toEVM       = tron.MustParseEVMHex("0x4444444444444444444444444444444444444444")
)

func topic1() [32]byte {
	var t [32]byte
	t[0] = 0xaa
	t[31] = 0xbb
	return t
}

// seedBlockTxInfo installs block 1 with one Transfer tx (owner->to, 777 SUN)
// and its receipt carrying one log. Returns the tx, its ID and block ID.
func seedBlockTxInfo(t *testing.T, fb *backend.FakeBackend) (*core.Transaction, tron.TxID, tron.BlockID) {
	t.Helper()
	owner := tron.FromEVM(ownerEVM)
	to := tron.FromEVM(toEVM)
	anyContract, err := backend.PackContract(core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), Amount: 777,
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = anyContract
	tx, id, err := backend.BuildTransaction(core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), Amount: 777,
	}, backend.BuildTxOpts{RefBlockID: fb.GenesisID, TimestampMs: 1_700_000_000_000, FeeLimit: 1_000_000})
	if err != nil {
		t.Fatal(err)
	}
	topic := topic1()
	info := &core.TransactionInfo{
		Id: id.Bytes(), BlockNumber: 1,
		Receipt: &core.ResourceReceipt{EnergyUsageTotal: 21000, Result: core.Transaction_Result_SUCCESS},
		Log: []*core.TransactionInfo_Log{{
			Address: contractEVM[:],
			Topics:  [][]byte{topic[:]},
			Data:    []byte{0xde, 0xad},
		}},
	}
	block := &core.Block{
		BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{
			Number:           1,
			Timestamp:        1_700_000_001_000,
			WitnessAddress:   tron.FromEVM(witnessEVM).Bytes(),
			ParentHash:       fb.GenesisID.Bytes(),
			TxTrieRoot:       bytes32(0xaa),
			AccountStateRoot: bytes32(0xbb),
		}},
		Transactions: []*core.Transaction{tx},
	}
	blockID, err := tronjson.BlockID(block.GetBlockHeader())
	if err != nil {
		t.Fatal(err)
	}
	fb.Blocks = append(fb.Blocks, block)
	fb.Txs[id] = tx
	fb.Infos[id] = info
	return tx, id, blockID
}

func bytes32(b byte) []byte {
	out := make([]byte, 32)
	for i := range out {
		out[i] = b
	}
	return out
}

func hexQuantity(n uint64) string { return "0x" + strconv.FormatUint(n, 16) }

// --- engine: single, batch, notifications, errors ---------------------------

func TestSingleBatchNotificationsAndErrors(t *testing.T) {
	h := NewHandler(newFake(t))

	// Single request, id preserved verbatim (string id).
	resp := call(t, h, `{"jsonrpc":"2.0","id":"abc","method":"eth_chainId"}`)
	if string(resp.ID) != `"abc"` {
		t.Fatalf("id = %s, want \"abc\"", resp.ID)
	}
	wantChain := hexQuantity(3448148188)
	if got := resultString(t, resp.Result); got != wantChain {
		t.Fatalf("eth_chainId = %s, want %s", got, wantChain)
	}

	// Batch: order preserved, notification produces no entry, unknown errors.
	code, payload := doBody(t, h, `[
		{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"},
		{"jsonrpc":"2.0","method":"eth_blockNumber"},
		{"jsonrpc":"2.0","id":3,"method":"eth_noSuchMethod"}
	]`)
	if code != http.StatusOK {
		t.Fatalf("batch status = %d (%s)", code, payload)
	}
	var batch []rpcResp
	if err := json.Unmarshal(payload, &batch); err != nil {
		t.Fatal(err)
	}
	if len(batch) != 2 {
		t.Fatalf("batch len = %d, want 2: %s", len(batch), payload)
	}
	if string(batch[0].ID) != "1" || batch[0].Error != nil {
		t.Fatalf("batch[0] = %+v", batch[0])
	}
	if string(batch[1].ID) != "3" || batch[1].Error == nil || batch[1].Error.Code != -32601 {
		t.Fatalf("batch[1] = %+v", batch[1])
	}
	if batch[1].Error.Message != "the method eth_noSuchMethod does not exist/is not available" {
		t.Fatalf("unknown method message = %q", batch[1].Error.Message)
	}

	// All-notification => 204 empty.
	code, payload = doBody(t, h, `[{"jsonrpc":"2.0","method":"eth_blockNumber"}]`)
	if code != http.StatusNoContent || len(payload) != 0 {
		t.Fatalf("all-notification: status=%d body=%q", code, payload)
	}
	// Single notification => 204 empty.
	code, payload = doBody(t, h, `{"jsonrpc":"2.0","method":"eth_blockNumber"}`)
	if code != http.StatusNoContent || len(payload) != 0 {
		t.Fatalf("notification: status=%d body=%q", code, payload)
	}

	// Parse error -32700, id null.
	resp = call(t, h, `{not json`)
	if resp.Error == nil || resp.Error.Code != -32700 || string(resp.ID) != "null" {
		t.Fatalf("parse error resp = %+v", resp)
	}

	// Invalid request: missing method, id preserved.
	resp = call(t, h, `{"jsonrpc":"2.0","id":5}`)
	if resp.Error == nil || resp.Error.Code != -32600 || string(resp.ID) != "5" {
		t.Fatalf("invalid request resp = %+v", resp)
	}
	// Wrong jsonrpc version.
	resp = call(t, h, `{"jsonrpc":"1.0","id":6,"method":"eth_chainId"}`)
	if resp.Error == nil || resp.Error.Code != -32600 {
		t.Fatalf("wrong version resp = %+v", resp)
	}
	// Empty batch => -32600 single.
	resp = call(t, h, `[]`)
	if resp.Error == nil || resp.Error.Code != -32600 {
		t.Fatalf("empty batch resp = %+v", resp)
	}
	// GET => 405 with JSON-RPC error body.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET status = %d, want 405", rec.Code)
	}
	var getResp rpcResp
	if err := json.Unmarshal(rec.Body.Bytes(), &getResp); err != nil || getResp.Error == nil {
		t.Fatalf("GET body = %s", rec.Body.Bytes())
	}
}

func TestOverBatchCap(t *testing.T) {
	h := NewHandler(newFake(t), WithMaxBatch(2))
	resp := call(t, h, `[
		{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},
		{"jsonrpc":"2.0","id":2,"method":"eth_chainId"},
		{"jsonrpc":"2.0","id":3,"method":"eth_chainId"}
	]`)
	if resp.Error == nil || resp.Error.Code != -32600 {
		t.Fatalf("over-cap resp = %+v", resp)
	}
}

// --- basic methods ------------------------------------------------------------

func TestBasicMethods(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)

	if got := resultString(t, callOK(t, h, "web3_clientVersion", `[]`)); got != "GoTron/v1.0.0" {
		t.Fatalf("web3_clientVersion = %q", got)
	}
	// net_version is the decimal string of ChainID.
	if got := resultString(t, callOK(t, h, "net_version", `[]`)); got != "3448148188" {
		t.Fatalf("net_version = %q", got)
	}
	// web3_sha3 of empty input is the well-known empty keccak.
	emptyHash := sha3.NewLegacyKeccak256()
	wantSHA := "0x" + hex.EncodeToString(emptyHash.Sum(nil))
	if got := resultString(t, callOK(t, h, "web3_sha3", `["0x"]`)); got != wantSHA {
		t.Fatalf("web3_sha3(0x) = %s, want %s", got, wantSHA)
	}
	expectError(t, h, "web3_sha3", `["0xzz"]`, -32602)

	if got := resultString(t, callOK(t, h, "eth_protocolVersion", `[]`)); got != "0x0" {
		t.Fatalf("eth_protocolVersion = %s (genesis version 0)", got)
	}
	syncRaw := callOK(t, h, "eth_syncing", `[]`)
	if string(syncRaw) != "false" {
		t.Fatalf("eth_syncing raw = %s", syncRaw)
	}
	var listenRaw = callOK(t, h, "net_listening", `[]`)
	if string(listenRaw) != "true" {
		t.Fatalf("net_listening raw = %s", listenRaw)
	}
	// No peers seeded yet => 0x0; then seed NodeInfo peers.
	if got := resultString(t, callOK(t, h, "net_peerCount", `[]`)); got != "0x0" {
		t.Fatalf("net_peerCount empty = %s", got)
	}
	fb.Info = &core.NodeInfo{PeerInfoList: []*core.NodeInfo_PeerInfo{{}, {}, {}}}
	if got := resultString(t, callOK(t, h, "net_peerCount", `[]`)); got != "0x3" {
		t.Fatalf("net_peerCount 3 peers = %s", got)
	}
	// eth_gasPrice falls back to the documented default fee.
	if got := resultString(t, callOK(t, h, "eth_gasPrice", `[]`)); got != hexQuantity(420) {
		t.Fatalf("eth_gasPrice = %s, want %s", got, hexQuantity(420))
	}
	fb.Params = []*core.ChainParameters_ChainParameter{{Key: "getEnergyFee", Value: 100}}
	if got := resultString(t, callOK(t, h, "eth_gasPrice", `[]`)); got != hexQuantity(100) {
		t.Fatalf("eth_gasPrice with param = %s, want %s", got, hexQuantity(100))
	}
}

// --- state reads --------------------------------------------------------------

func TestStateReads(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	acct := tron.FromEVM(ownerEVM)
	fb.Accounts[acct] = &core.Account{Address: acct.Bytes(), Balance: 12345}
	contract := tron.FromEVM(contractEVM)
	fb.ContractInfos[contract] = &core.SmartContractDataWrapper{Runtimecode: []byte{0x60, 0x80, 0x60}}
	var slot tron.Hash
	slot[31] = 1
	var val tron.Hash
	val[31] = 42
	fb.Storage[contract] = map[tron.Hash]tron.Hash{slot: val}

	if got := resultString(t, callOK(t, h, "eth_getBalance", `["`+ownerEVM.Hex()+`","latest"]`)); got != hexQuantity(12345) {
		t.Fatalf("balance = %s, want %s", got, hexQuantity(12345))
	}
	// 0x41-prefixed address form resolves to the same account.
	got := resultString(t, callOK(t, h, "eth_getBalance", `["0x`+acct.Hex()+`"]`))
	if got != hexQuantity(12345) {
		t.Fatalf("balance 0x41 form = %s", got)
	}
	// Missing account => 0x0, not an error.
	missing := tron.MustParseEVMHex("0x9999999999999999999999999999999999999999")
	if got := resultString(t, callOK(t, h, "eth_getBalance", `["`+missing.Hex()+`"]`)); got != "0x0" {
		t.Fatalf("missing balance = %s", got)
	}
	// Code seeded / missing.
	if got := resultString(t, callOK(t, h, "eth_getCode", `["`+contractEVM.Hex()+`"]`)); got != "0x608060" {
		t.Fatalf("code = %s", got)
	}
	if got := resultString(t, callOK(t, h, "eth_getCode", `["`+missing.Hex()+`"]`)); got != "0x" {
		t.Fatalf("missing code = %s", got)
	}
	// Storage at slot 1.
	var wantVal [32]byte
	wantVal[31] = 42
	want := "0x" + hex.EncodeToString(wantVal[:])
	if got := resultString(t, callOK(t, h, "eth_getStorageAt", `["`+contractEVM.Hex()+`","0x1","latest"]`)); got != want {
		t.Fatalf("storage = %s, want %s", got, want)
	}
	// nonce: compat default 0x0; compat off => -32601.
	if got := resultString(t, callOK(t, h, "eth_getTransactionCount", `["`+ownerEVM.Hex()+`"]`)); got != "0x0" {
		t.Fatalf("txCount compat = %s", got)
	}
	h2 := NewHandler(fb, WithCompatNonceZero(false))
	expectError(t, h2, "eth_getTransactionCount", `["`+ownerEVM.Hex()+`"]`, -32601)
}

// --- eth_call / estimate ------------------------------------------------------

func TestEthCallSuccessAndRevert(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	var capturedContract, capturedData []byte
	var capturedValue int64
	fb.ConstantFunc = func(ctx context.Context, req *core.TriggerSmartContract, opts backend.CallOpts) (*backend.SimResult, error) {
		capturedContract = append([]byte(nil), req.ContractAddress...)
		capturedData = append([]byte(nil), req.Data...)
		capturedValue = req.CallValue
		return backend.NewSimResult(nil, []byte{0x01, 0x02}, 500, 0, nil, core.Transaction_Result_SUCCESS, ""), nil
	}
	params := fmt.Sprintf(`[{"from":%q,"to":%q,"value":"0x10","data":"0xaabb"},"latest"]`,
		ownerEVM.Hex(), contractEVM.Hex())
	if got := resultString(t, callOK(t, h, "eth_call", params)); got != "0x0102" {
		t.Fatalf("eth_call result = %s", got)
	}
	wantContract := tron.FromEVM(contractEVM).Bytes()
	if hex.EncodeToString(capturedContract) != hex.EncodeToString(wantContract) {
		t.Fatalf("contract address = %x, want %x", capturedContract, wantContract)
	}
	if capturedValue != 16 {
		t.Fatalf("call value = %d, want 16", capturedValue)
	}
	if hex.EncodeToString(capturedData) != "aabb" {
		t.Fatalf("data = %x", capturedData)
	}

	// Revert => code 3 with 0x data.
	revertData := []byte{0x08, 0xc3, 0x79, 0xa0, 0xde, 0xad}
	fb.ConstantFunc = func(ctx context.Context, req *core.TriggerSmartContract, opts backend.CallOpts) (*backend.SimResult, error) {
		return backend.NewSimResult(nil, revertData, 0, 0, nil, core.Transaction_Result_REVERT, ""), nil
	}
	rpcE := expectError(t, h, "eth_call", params, 3)
	if rpcE.Data != "0x"+hex.EncodeToString(revertData) {
		t.Fatalf("revert data = %q", rpcE.Data)
	}

	// Estimate.
	fb.ConstantFunc = func(ctx context.Context, req *core.TriggerSmartContract, opts backend.CallOpts) (*backend.SimResult, error) {
		if !opts.Estimate {
			t.Errorf("estimate opts.Estimate = false")
		}
		return backend.NewSimResult(nil, nil, 12345, 0, nil, core.Transaction_Result_SUCCESS, ""), nil
	}
	if got := resultString(t, callOK(t, h, "eth_estimateGas", params)); got != hexQuantity(12345) {
		t.Fatalf("estimateGas = %s, want %s", got, hexQuantity(12345))
	}
}

// --- blocks, txs, receipts ------------------------------------------------------

func TestBlockAndTransactionReads(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	_, id, blockID := seedBlockTxInfo(t, fb)

	if got := resultString(t, callOK(t, h, "eth_blockNumber", `[]`)); got != "0x1" {
		t.Fatalf("blockNumber = %s", got)
	}
	// Block by number, hashes only.
	raw := callOK(t, h, "eth_getBlockByNumber", `["latest",false]`)
	var blk struct {
		Number       string   `json:"number"`
		Hash         string   `json:"hash"`
		Miner        string   `json:"miner"`
		GasUsed      string   `json:"gasUsed"`
		Transactions []string `json:"transactions"`
	}
	if err := json.Unmarshal(raw, &blk); err != nil {
		t.Fatal(err)
	}
	if blk.Number != "0x1" || blk.Hash != "0x"+blockID.Hex() {
		t.Fatalf("block number/hash = %s %s", blk.Number, blk.Hash)
	}
	if blk.Miner != witnessEVM.Hex() {
		t.Fatalf("miner = %s, want %s", blk.Miner, witnessEVM.Hex())
	}
	if blk.GasUsed != hexQuantity(21000) {
		t.Fatalf("gasUsed = %s, want %s", blk.GasUsed, hexQuantity(21000))
	}
	if len(blk.Transactions) != 1 || blk.Transactions[0] != "0x"+id.Hex() {
		t.Fatalf("tx hashes = %v", blk.Transactions)
	}
	// Full tx objects.
	raw = callOK(t, h, "eth_getBlockByNumber", `["0x1",true]`)
	var full struct {
		Transactions []struct {
			Hash  string  `json:"hash"`
			From  string  `json:"from"`
			To    *string `json:"to"`
			Value string  `json:"value"`
			Gas   string  `json:"gas"`
		} `json:"transactions"`
	}
	if err := json.Unmarshal(raw, &full); err != nil {
		t.Fatal(err)
	}
	if len(full.Transactions) != 1 {
		t.Fatalf("full txs = %s", raw)
	}
	ftx := full.Transactions[0]
	if ftx.Hash != "0x"+id.Hex() || ftx.From != ownerEVM.Hex() || ftx.To == nil || *ftx.To != toEVM.Hex() {
		t.Fatalf("full tx = %+v", ftx)
	}
	if ftx.Value != hexQuantity(777) || ftx.Gas != hexQuantity(21000) {
		t.Fatalf("full tx value/gas = %s %s", ftx.Value, ftx.Gas)
	}
	// Counts.
	if got := resultString(t, callOK(t, h, "eth_getBlockTransactionCountByNumber", `["latest"]`)); got != "0x1" {
		t.Fatalf("tx count by number = %s", got)
	}
	if got := resultString(t, callOK(t, h, "eth_getBlockTransactionCountByHash", `["0x`+blockID.Hex()+`"]`)); got != "0x1" {
		t.Fatalf("tx count by hash = %s", got)
	}
	// Missing block => null result (not an error).
	raw = callOK(t, h, "eth_getBlockByNumber", `["0xff",false]`)
	if string(raw) != "null" {
		t.Fatalf("missing block result = %s, want null", raw)
	}
	// By hash + by index.
	raw = callOK(t, h, "eth_getTransactionByBlockHashAndIndex", `["0x`+blockID.Hex()+`","0x0"]`)
	var byIdx struct {
		Hash string `json:"hash"`
	}
	if err := json.Unmarshal(raw, &byIdx); err != nil || byIdx.Hash != "0x"+id.Hex() {
		t.Fatalf("by block hash+index = %s err=%v", raw, err)
	}
	raw = callOK(t, h, "eth_getTransactionByBlockNumberAndIndex", `["latest","0x5"]`)
	if string(raw) != "null" {
		t.Fatalf("out-of-range index result = %s, want null", raw)
	}
	// Transaction by hash (confirmed).
	raw = callOK(t, h, "eth_getTransactionByHash", `["0x`+id.Hex()+`"]`)
	if err := json.Unmarshal(raw, &byIdx); err != nil || byIdx.Hash != "0x"+id.Hex() {
		t.Fatalf("tx by hash = %s err=%v", raw, err)
	}
}

func TestPendingTransactionByHash(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	owner := tron.FromEVM(ownerEVM)
	to := tron.FromEVM(toEVM)
	tx, id, err := backend.BuildTransaction(core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), Amount: 5,
	}, backend.BuildTxOpts{RefBlockID: fb.GenesisID, TimestampMs: 1_700_000_002_000})
	if err != nil {
		t.Fatal(err)
	}
	fb.Txs[id] = tx // no info => pending
	raw := callOK(t, h, "eth_getTransactionByHash", `["0x`+id.Hex()+`"]`)
	if !strings.Contains(string(raw), `"blockHash":null`) ||
		!strings.Contains(string(raw), `"blockNumber":null`) ||
		!strings.Contains(string(raw), `"transactionIndex":null`) {
		t.Fatalf("pending tx = %s", raw)
	}
	// Unknown hash => null.
	raw = callOK(t, h, "eth_getTransactionByHash", `["0x`+zeroHex(32)+`"]`)
	if string(raw) != "null" {
		t.Fatalf("unknown tx result = %s", raw)
	}
}

func TestTransactionReceiptAndBloom(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	_, id, blockID := seedBlockTxInfo(t, fb)

	raw := callOK(t, h, "eth_getTransactionReceipt", `["0x`+id.Hex()+`"]`)
	var rec struct {
		TransactionHash   string  `json:"transactionHash"`
		TransactionIndex  string  `json:"transactionIndex"`
		BlockHash         string  `json:"blockHash"`
		BlockNumber       string  `json:"blockNumber"`
		From              string  `json:"from"`
		To                *string `json:"to"`
		CumulativeGasUsed string  `json:"cumulativeGasUsed"`
		GasUsed           string  `json:"gasUsed"`
		EffectiveGasPrice string  `json:"effectiveGasPrice"`
		ContractAddress   *string `json:"contractAddress"`
		Status            string  `json:"status"`
		LogsBloom         string  `json:"logsBloom"`
		Logs              []struct {
			Address  string   `json:"address"`
			Topics   []string `json:"topics"`
			Data     string   `json:"data"`
			LogIndex string   `json:"logIndex"`
		} `json:"logs"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	if rec.TransactionHash != "0x"+id.Hex() || rec.BlockHash != "0x"+blockID.Hex() ||
		rec.BlockNumber != "0x1" || rec.TransactionIndex != "0x0" {
		t.Fatalf("receipt ids = %+v", rec)
	}
	if rec.Status != "0x1" {
		t.Fatalf("status = %s, want 0x1", rec.Status)
	}
	if rec.GasUsed != hexQuantity(21000) || rec.CumulativeGasUsed != hexQuantity(21000) {
		t.Fatalf("gas used/cumulative = %s %s", rec.GasUsed, rec.CumulativeGasUsed)
	}
	if rec.From != ownerEVM.Hex() || rec.To == nil || *rec.To != toEVM.Hex() {
		t.Fatalf("receipt from/to = %s %v", rec.From, rec.To)
	}
	if rec.ContractAddress != nil {
		t.Fatalf("contractAddress = %s, want null", *rec.ContractAddress)
	}
	if len(rec.Logs) != 1 || rec.Logs[0].Address != contractEVM.Hex() || rec.Logs[0].Data != "0xdead" {
		t.Fatalf("logs = %+v", rec.Logs)
	}
	topic := topic1()
	if len(rec.Logs[0].Topics) != 1 || rec.Logs[0].Topics[0] != "0x"+hex.EncodeToString(topic[:]) {
		t.Fatalf("topics = %v", rec.Logs[0].Topics)
	}
	// Bloom shape: 0x + 512 hex chars (256 bytes), non-zero, and equal to an
	// independently recomputed Ethereum bloom for this one log.
	if len(rec.LogsBloom) != 514 || !strings.HasPrefix(rec.LogsBloom, "0x") {
		t.Fatalf("bloom len = %d, want 514", len(rec.LogsBloom))
	}
	bloomBytes, err := hex.DecodeString(rec.LogsBloom[2:])
	if err != nil || len(bloomBytes) != 256 {
		t.Fatalf("bloom decode: len=%d err=%v", len(bloomBytes), err)
	}
	nonZero := false
	for _, b := range bloomBytes {
		if b != 0 {
			nonZero = true
		}
	}
	if !nonZero {
		t.Fatal("bloom is all zero")
	}
	want := expectedBloom(contractEVM[:], topic)
	if "0x"+hex.EncodeToString(want[:]) != rec.LogsBloom {
		t.Fatalf("bloom mismatch:\n got %s\nwant 0x%s", rec.LogsBloom, hex.EncodeToString(want[:]))
	}
	// Unknown receipt => null.
	raw = callOK(t, h, "eth_getTransactionReceipt", `["0x`+zeroHex(32)+`"]`)
	if string(raw) != "null" {
		t.Fatalf("missing receipt = %s, want null", raw)
	}
}

// expectedBloom recomputes the Ethereum bloom independently of the gateway.
func expectedBloom(addr20 []byte, topic [32]byte) [256]byte {
	var bloom [256]byte
	for _, data := range [][]byte{addr20, topic[:]} {
		hh := sha3.NewLegacyKeccak256()
		hh.Write(data)
		sum := hh.Sum(nil)
		for i := 0; i < 3; i++ {
			idx := (uint16(sum[2*i])<<8 | uint16(sum[2*i+1])) & 2047
			bloom[255-idx/8] |= 1 << (idx % 8)
		}
	}
	return bloom
}

func TestGetLogs(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	_, id, blockID := seedBlockTxInfo(t, fb)
	topic := topic1()
	lg := &core.TransactionInfo_Log{
		Address: contractEVM[:],
		Topics:  [][]byte{topic[:]},
		Data:    []byte{0x01, 0x02},
	}
	fb.Logs = append(fb.Logs, backend.NewLogEvent(blockID, 1, id, 0, lg))

	filter := fmt.Sprintf(`[{"fromBlock":"0x1","toBlock":"0x1","address":%q,"topics":[%q]}]`,
		contractEVM.Hex(), "0x"+hex.EncodeToString(topic[:]))
	raw := callOK(t, h, "eth_getLogs", filter)
	var logs []struct {
		Address          string   `json:"address"`
		Topics           []string `json:"topics"`
		Data             string   `json:"data"`
		BlockNumber      string   `json:"blockNumber"`
		TransactionHash  string   `json:"transactionHash"`
		TransactionIndex string   `json:"transactionIndex"`
		LogIndex         string   `json:"logIndex"`
		BlockTimestamp   string   `json:"blockTimestamp"`
	}
	if err := json.Unmarshal(raw, &logs); err != nil {
		t.Fatal(err)
	}
	if len(logs) != 1 {
		t.Fatalf("logs = %s", raw)
	}
	l := logs[0]
	if l.Address != contractEVM.Hex() || l.Data != "0x0102" || l.BlockNumber != "0x1" ||
		l.TransactionHash != "0x"+id.Hex() || l.TransactionIndex != "0x0" || l.LogIndex != "0x0" {
		t.Fatalf("log = %+v", l)
	}
	if l.BlockTimestamp != hexQuantity(1_700_000_001) {
		t.Fatalf("blockTimestamp = %s", l.BlockTimestamp)
	}
	// Non-matching address => empty array, not null.
	filter = fmt.Sprintf(`[{"address":%q}]`, witnessEVM.Hex())
	raw = callOK(t, h, "eth_getLogs", filter)
	if string(raw) != "[]" {
		t.Fatalf("empty logs = %s, want []", raw)
	}
}

// --- raw transaction ----------------------------------------------------------

func TestSendRawTransaction(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	tx, id, _ := seedBlockTxInfo(t, fb)
	wire, err := proto.Marshal(tx)
	if err != nil {
		t.Fatal(err)
	}
	got := resultString(t, callOK(t, h, "tron_sendRawTransaction", `["0x`+hex.EncodeToString(wire)+`"]`))
	if got != "0x"+id.Hex() {
		t.Fatalf("sendRaw result = %s, want 0x%s", got, id.Hex())
	}
	// eth_ alias on a fresh fake (the fake rejects the same tx twice).
	fb1b := newFake(t)
	h1b := NewHandler(fb1b)
	got = resultString(t, callOK(t, h1b, "eth_sendRawTransaction", `["0x`+hex.EncodeToString(wire)+`"]`))
	if got != "0x"+id.Hex() {
		t.Fatalf("eth_sendRaw result = %s", got)
	}

	// Rejected broadcast => JSON-RPC error.
	fb2 := newFake(t)
	fb2.BroadcastFunc = func(ctx context.Context, tx *core.Transaction) (*backend.BroadcastResult, error) {
		tid, _ := tronjson.TxID(tx)
		return backend.Rejected(tid, backend.Errorf(backend.ErrInvalidTransaction, "bad tx")), nil
	}
	h2 := NewHandler(fb2)
	// Rejection surfaces via BroadcastResult.Err(): CONTRACT_VALIDATE_ERROR => -32000.
	expectError(t, h2, "tron_sendRawTransaction", `["0x`+hex.EncodeToString(wire)+`"]`, -32000)
	// Bad hex / bad proto => -32602.
	expectError(t, h, "tron_sendRawTransaction", `["0xzz"]`, -32602)
	expectError(t, h, "tron_sendRawTransaction", `["0xdeadbeef"]`, -32602)
}

// --- admin --------------------------------------------------------------------

type stubAdmin struct {
	backend.AdminBackend // the controls exercised against a real engine

	revertID      uint64
	mineBlocks    uint64
	mineDeltaMs   int64
	increaseMs    int64
	setAddr       tron.Address
	setAmount     tron.SUN
	paramKey      string
	paramValue    int64
	snapshotCalls int
}

func (s *stubAdmin) Snapshot(ctx context.Context) (uint64, error) {
	s.snapshotCalls++
	return 7, nil
}
func (s *stubAdmin) Revert(ctx context.Context, id uint64) error {
	s.revertID = id
	return nil
}
func (s *stubAdmin) Mine(ctx context.Context, blocks uint64, deltaMs int64) (*core.Block, error) {
	s.mineBlocks, s.mineDeltaMs = blocks, deltaMs
	return &core.Block{}, nil
}
func (s *stubAdmin) SetAccountBalance(ctx context.Context, addr tron.Address, balance tron.SUN) error {
	s.setAddr, s.setAmount = addr, balance
	return nil
}
func (s *stubAdmin) IncreaseTime(ctx context.Context, deltaMs int64) (int64, error) {
	s.increaseMs = deltaMs
	return deltaMs + 5000, nil // pretend prior offset of 5s
}
func (s *stubAdmin) SetChainParameter(ctx context.Context, key string, value int64) error {
	s.paramKey, s.paramValue = key, value
	return nil
}

func TestAdminMethods(t *testing.T) {
	fb := newFake(t)
	stub := &stubAdmin{}
	fb.AdminControl = stub
	fb.ModeValue = backend.ModeDevNet
	h := NewHandler(fb)

	if got := resultString(t, callOK(t, h, "evm_snapshot", `[]`)); got != "0x7" {
		t.Fatalf("snapshot = %s", got)
	}
	if got := resultString(t, callOK(t, h, "anvil_snapshot", `[]`)); got != "0x7" {
		t.Fatalf("anvil_snapshot = %s", got)
	}
	var revRaw = callOK(t, h, "evm_revert", `["0x7"]`)
	if string(revRaw) != "true" || stub.revertID != 7 {
		t.Fatalf("revert raw=%s id=%d", revRaw, stub.revertID)
	}
	// evm_increaseTime takes seconds; the stub must receive ms.
	if got := resultString(t, callOK(t, h, "evm_increaseTime", `["0x2a"]`)); got != hexQuantity(47) {
		t.Fatalf("evm_increaseTime result = %s, want %s (offsetMs/1000)", got, hexQuantity(47))
	}
	if stub.increaseMs != 42_000 {
		t.Fatalf("IncreaseTime deltaMs = %d, want 42000 (42s*1000)", stub.increaseMs)
	}
	// tron_increaseTimeMs takes ms directly and returns offsetMs.
	if got := resultString(t, callOK(t, h, "tron_increaseTimeMs", `["1500"]`)); got != hexQuantity(6500) {
		t.Fatalf("tron_increaseTimeMs result = %s, want %s", got, hexQuantity(6500))
	}
	if stub.increaseMs != 1500 {
		t.Fatalf("tron_increaseTimeMs delta = %d, want 1500", stub.increaseMs)
	}
	// Mine with object options.
	raw := callOK(t, h, "evm_mine", `[{"blocks":"0x3","interval":"0x2"}]`)
	if string(raw) != "null" {
		t.Fatalf("evm_mine result = %s, want null", raw)
	}
	if stub.mineBlocks != 3 || stub.mineDeltaMs != 2000 {
		t.Fatalf("mine blocks/delta = %d/%d, want 3/2000", stub.mineBlocks, stub.mineDeltaMs)
	}
	// anvil_setBalance: EVM address + hex amount.
	raw = callOK(t, h, "anvil_setBalance", fmt.Sprintf(`[%q,"0x100"]`, ownerEVM.Hex()))
	if string(raw) != "null" {
		t.Fatalf("setBalance result = %s, want null", raw)
	}
	if stub.setAddr != tron.FromEVM(ownerEVM) || stub.setAmount != tron.SUN(256) {
		t.Fatalf("setBalance addr/amount = %s/%d", stub.setAddr, stub.setAmount)
	}
	// tron_setAccountBalance with Base58 address + decimal amount.
	base58 := tron.FromEVM(ownerEVM).Base58()
	raw = callOK(t, h, "tron_setAccountBalance", fmt.Sprintf(`[%q,"999"]`, base58))
	if string(raw) != "null" || stub.setAmount != tron.SUN(999) || stub.setAddr != tron.FromEVM(ownerEVM) {
		t.Fatalf("tron_setAccountBalance raw=%s addr=%s amount=%d", raw, stub.setAddr, stub.setAmount)
	}
	// tron_setChainParameter.
	raw = callOK(t, h, "tron_setChainParameter", `["getEnergyFee","0x64"]`)
	if string(raw) != "null" || stub.paramKey != "getEnergyFee" || stub.paramValue != 100 {
		t.Fatalf("setChainParameter raw=%s key=%s val=%d", raw, stub.paramKey, stub.paramValue)
	}
}

func TestAdminDisabledInFollower(t *testing.T) {
	fb := backend.NewFakeBackend(backend.ModeFollower)
	t.Cleanup(func() { fb.Events().Close() })
	fb.AdminControl = &stubAdmin{}
	h := NewHandler(fb)
	rpcE := expectError(t, h, "evm_snapshot", `[]`, -32601)
	if rpcE == nil {
		t.Fatal("expected admin-disabled error")
	}
	expectError(t, h, "anvil_setBalance", `["`+ownerEVM.Hex()+`","0x1"]`, -32601)
	expectError(t, h, "eth_sendTransaction", `[{"from":"`+ownerEVM.Hex()+`"}]`, -32601)
	expectError(t, h, "anvil_impersonateAccount", `["`+ownerEVM.Hex()+`"]`, -32601)
	if got := callOK(t, h, "eth_accounts", `[]`); string(got) != "[]" {
		t.Fatalf("eth_accounts = %s", got)
	}
}
