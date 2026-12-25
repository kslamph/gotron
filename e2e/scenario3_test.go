package e2e

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	tronlib "github.com/kslamph/tronlib/v2"

	"golang.org/x/crypto/sha3"
)

func evmAddr(a tronlib.Address) string {
	return "0x" + hex.EncodeToString(a.Bytes()[1:]) // drop the 0x41 prefix
}

func httpClient() *http.Client { return &http.Client{Timeout: 10 * time.Second} }

// httpWallet POSTs enumerable JSON to the :8090 TRON HTTP gateway and
// decodes the JSON object response.
func httpWallet(t *testing.T, base, path string, body any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := httpClient().Post("http://"+base+path, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	out := map[string]any{}
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("POST %s decode %q: %v", path, data, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status=%d body=%s", path, resp.StatusCode, data)
	}
	return out
}

type rpcReply struct {
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// rpcCall invokes one Ethereum JSON-RPC method on the :8545 gateway.
func rpcCall(t *testing.T, base, method string, params []any) json.RawMessage {
	t.Helper()
	if params == nil {
		params = []any{}
	}
	reqBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": method, "params": params,
	})
	resp, err := httpClient().Post("http://"+base+"/", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		t.Fatalf("JSONRPC %s: %v", method, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var rep rpcReply
	if err := json.Unmarshal(data, &rep); err != nil {
		t.Fatalf("JSONRPC %s decode %q: %v", method, data, err)
	}
	if rep.Error != nil {
		t.Fatalf("JSONRPC %s error %d: %s (body %s)", method, rep.Error.Code, rep.Error.Message, data)
	}
	return rep.Result
}

func rpcString(t *testing.T, base, method string, params []any) string {
	t.Helper()
	var s string
	if err := json.Unmarshal(rpcCall(t, base, method, params), &s); err != nil {
		t.Fatalf("JSONRPC %s result not a string: %v", method, err)
	}
	return s
}

func parseQuantity(t *testing.T, s string) *big.Int {
	t.Helper()
	n, ok := new(big.Int).SetString(strings.TrimPrefix(s, "0x"), 16)
	if !ok {
		t.Fatalf("bad quantity %q", s)
	}
	return n
}

// Scenario 3 — multi-protocol parity on ONE running devnet node:
// StreamService (blocks + contract logs, via the nodehelper's real
// gotron.v1 StreamServiceClient), TRON HTTP :8090 reads, Ethereum
// JSON-RPC :8545 reads (block number/balance/eth_call/receipt/logs),
// and evm_snapshot/evm_revert restoring an exact tronlib balance.
func TestScenario3MultiProtocolParity(t *testing.T) {
	proc, cli := startDevnet(t)
	ctx := testCtx(t)

	tokenAddr := deployFullToken(t, cli, aliceKey)
	tok, err := cli.Token(ctx, tokenAddr)
	if err != nil {
		t.Fatalf("cli.Token: %v", err)
	}

	// Subscribe BEFORE the transfer: blocks (replay from 0) and logs for
	// this contract only.
	proc.call(t, map[string]any{"cmd": "subscribe_blocks", "start_block": 0})
	proc.call(t, map[string]any{"cmd": "subscribe_logs", "start_block": 0,
		"addresses": []string{hex.EncodeToString(tokenAddr.Bytes())}})

	amt, err := tok.Whole(2)
	if err != nil {
		t.Fatal(err)
	}
	move, err := tok.Transfer(ctx, alice(), bob(), amt)
	if err != nil {
		t.Fatalf("tok.Transfer build: %v", err)
	}
	signed, err := move.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	rec := broadcast(t, cli, signed)
	transferBlock := rec.BlockNum
	t.Logf("token transfer %s in block %d", rec.TxID, transferBlock)

	// StreamService: the block carrying the transfer arrives...
	bev := recvEvent(t, proc.BlockEvents, "block", func(ev map[string]any) bool {
		if h, _ := ev["height"].(float64); uint64(h) != transferBlock {
			return false
		}
		for _, id := range ev["txids"].([]any) {
			if id.(string) == rec.TxID {
				return true
			}
		}
		return false
	})
	_ = bev
	// ...and so does its contract log.
	lev := recvEvent(t, proc.LogEvents, "log", func(ev map[string]any) bool {
		return ev["tx_id"] == rec.TxID
	})
	if topics, _ := lev["topics"].([]any); len(topics) == 0 {
		t.Fatalf("streamed log has no topics: %v", lev)
	}
	t.Logf("streamed block %v and log for tx %s", lev["height"], rec.TxID)

	// --- HTTP :8090 parity --------------------------------------------------
	nowBlock := httpWallet(t, proc.HTTP, "/wallet/getnowblock?visible=true", map[string]any{})
	hdr, _ := nowBlock["block_header"].(map[string]any)
	rawData, _ := hdr["raw_data"].(map[string]any)
	if num, _ := rawData["number"].(float64); uint64(num) < transferBlock {
		t.Fatalf("http getnowblock number=%v, want >= %d (body %v)", rawData["number"], transferBlock, nowBlock)
	}

	httpAcct := httpWallet(t, proc.HTTP, "/wallet/getaccount?visible=true", map[string]any{
		"address": alice().String(), "visible": true,
	})
	httpBal, _ := httpAcct["balance"].(float64)
	tolBal := balanceOf(t, cli, alice())
	if httpBal != float64(int64(tolBal)) {
		t.Fatalf("http balance=%v tronlib=%v (acct %v)", httpBal, int64(tolBal), httpAcct)
	}
	if addrStr, _ := httpAcct["address"].(string); addrStr != alice().String() {
		t.Fatalf("http account address=%q, want visible %s", addrStr, alice())
	}

	info := httpWallet(t, proc.HTTP, "/wallet/gettransactioninfobyid?visible=true", map[string]any{
		"value": rec.TxID, "visible": true,
	})
	if bn, _ := info["blockNumber"].(float64); uint64(bn) != transferBlock {
		t.Fatalf("http txinfo blockNumber=%v, want %d (info %v)", info["blockNumber"], transferBlock, info)
	}
	if res, _ := info["result"].(string); res != "" && !strings.EqualFold(res, "SUCESS") {
		t.Fatalf("http txinfo result=%q, want SUCESS", res)
	}

	// --- JSON-RPC :8545 parity ----------------------------------------------
	tip, err := cli.ChainTip(ctx)
	if err != nil {
		t.Fatal(err)
	}
	blockNumHex := rpcString(t, proc.JSONRPC, "eth_blockNumber", nil)
	if got := parseQuantity(t, blockNumHex); got.Cmp(new(big.Int).SetUint64(tip)) != 0 {
		t.Fatalf("eth_blockNumber=%s (%s), tronlib tip=%d", blockNumHex, got, tip)
	}

	balHex := rpcString(t, proc.JSONRPC, "eth_getBalance", []any{evmAddr(alice()), "latest"})
	if got := parseQuantity(t, balHex); got.Cmp(big.NewInt(int64(tolBal))) != 0 {
		t.Fatalf("eth_getBalance=%s (%s), tronlib=%v", balHex, got, int64(tolBal))
	}

	// eth_call balanceOf(bob): selector 0x70a08231 + padded address word.
	bobWord := fmt.Sprintf("%064s", strings.TrimPrefix(evmAddr(bob()), "0x"))
	bobWord = strings.ReplaceAll(bobWord, " ", "0")
	callHex := rpcString(t, proc.JSONRPC, "eth_call", []any{
		map[string]any{"from": evmAddr(alice()), "to": evmAddr(tokenAddr), "data": "0x70a08231" + bobWord},
		"latest",
	})
	callVal := parseQuantity(t, callHex)
	if callVal.String() != "2000000" {
		t.Fatalf("eth_call balanceOf(bob)=%s, want 2000000 (2 whole tokens)", callVal)
	}

	receiptRaw := rpcCall(t, proc.JSONRPC, "eth_getTransactionReceipt", []any{"0x" + rec.TxID})
	var receipt map[string]any
	if err := json.Unmarshal(receiptRaw, &receipt); err != nil {
		t.Fatal(err)
	}
	if st, _ := receipt["status"].(string); st != "0x1" {
		t.Fatalf("receipt status=%q, want 0x1 (receipt %v)", st, receipt)
	}
	if bn := parseQuantity(t, fmt.Sprint(receipt["blockNumber"])); bn.Cmp(new(big.Int).SetUint64(transferBlock)) != 0 {
		t.Fatalf("receipt blockNumber=%v, want %d", receipt["blockNumber"], transferBlock)
	}
	logs, _ := receipt["logs"].([]any)
	if len(logs) == 0 {
		t.Fatalf("receipt has no logs: %v", receipt)
	}
	firstLog, _ := logs[0].(map[string]any)
	if la, _ := firstLog["address"].(string); !strings.EqualFold(la, evmAddr(tokenAddr)) {
		t.Fatalf("receipt log address=%q, want token %s", la, evmAddr(tokenAddr))
	}

	// eth_getLogs for the Transfer signature across the whole chain.
	sigHash := sha3.NewLegacyKeccak256()
	sigHash.Write([]byte("Transfer(address,address,uint256)"))
	transferSig := "0x" + hex.EncodeToString(sigHash.Sum(nil))
	logsRaw := rpcCall(t, proc.JSONRPC, "eth_getLogs", []any{
		map[string]any{"fromBlock": "0x0", "toBlock": "latest",
			"address": evmAddr(tokenAddr), "topics": []string{transferSig}},
	})
	var ethLogs []map[string]any
	if err := json.Unmarshal(logsRaw, &ethLogs); err != nil {
		t.Fatalf("eth_getLogs decode: %v (%s)", err, logsRaw)
	}
	found := false
	for _, l := range ethLogs {
		if th, _ := l["transactionHash"].(string); strings.EqualFold(th, "0x"+rec.TxID) {
			found = true
		}
	}
	if !found {
		t.Fatalf("eth_getLogs did not return transfer %s: %v", rec.TxID, ethLogs)
	}

	// --- evm_snapshot / evm_revert -------------------------------------------
	balBefore := balanceOf(t, cli, alice())
	snapHex := rpcString(t, proc.JSONRPC, "evm_snapshot", nil)
	snapID := parseQuantity(t, snapHex)

	gift, err := cli.Account(alice()).TransferTRX(ctx, bob(), tronlib.TRX(1))
	if err != nil {
		t.Fatal(err)
	}
	signedGift, err := gift.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedGift)
	balMid := balanceOf(t, cli, alice())
	if balMid >= balBefore {
		t.Fatalf("balance after gift %v, want < before %v", balMid, balBefore)
	}

	var reverted bool
	if err := json.Unmarshal(rpcCall(t, proc.JSONRPC, "evm_revert", []any{snapHex}), &reverted); err != nil || !reverted {
		t.Fatalf("evm_revert(%s) -> %v err=%v", snapID, reverted, err)
	}
	if got := balanceOf(t, cli, alice()); got != balBefore {
		t.Fatalf("balance after revert = %v, want exact pre-transfer %v", got, balBefore)
	}
	t.Logf("snapshot/revert restored exact balance %v SUN", balBefore)
}
