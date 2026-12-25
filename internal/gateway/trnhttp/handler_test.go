package trnhttp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/types/known/anypb"

	"golang.org/x/crypto/sha3"
	"google.golang.org/protobuf/proto"
)

var (
	ownerAddr = tron.MustParseHex("41" + strings.Repeat("11", 20))
	toAddr    = tron.MustParseHex("41" + strings.Repeat("22", 20))
	otherAddr = tron.MustParseHex("41" + strings.Repeat("33", 20))
)

func setup(t *testing.T) (*backend.FakeBackend, http.Handler) {
	t.Helper()
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	t.Cleanup(func() { fake.Events().Close() })
	fake.Accounts[ownerAddr] = &core.Account{Address: ownerAddr.Bytes(), Balance: 1000}
	fake.Rewards[ownerAddr] = 777
	fake.Params = []*core.ChainParameters_ChainParameter{{Key: "getEnergyFee", Value: 420}}
	return fake, NewHandler(fake)
}

func do(t *testing.T, h http.Handler, method, url, body string) (int, []byte, map[string]any) {
	t.Helper()
	var r *http.Request
	if body != "" {
		r = httptest.NewRequest(method, url, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
	} else {
		r = httptest.NewRequest(method, url, nil)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	b := rec.Body.Bytes()
	m := map[string]any{}
	_ = json.Unmarshal(b, &m)
	return rec.Code, b, m
}

func TestGetAccount(t *testing.T) {
	_, h := setup(t)
	code, _, m := do(t, h, "GET", "/wallet/getaccount?address="+ownerAddr.Hex(), "")
	if code != 200 || m["address"] != ownerAddr.Hex() || m["balance"] != float64(1000) {
		t.Fatalf("hex getaccount: code=%d body=%v", code, m)
	}
	code, _, m = do(t, h, "GET", "/wallet/getaccount?visible=true&address="+ownerAddr.Base58(), "")
	if code != 200 || m["address"] != ownerAddr.Base58() {
		t.Fatalf("visible getaccount: code=%d body=%v want %s", code, m, ownerAddr.Base58())
	}
	code, b, _ := do(t, h, "GET", "/wallet/getaccount?address="+otherAddr.Hex(), "")
	if code != 200 || strings.TrimSpace(string(b)) != "{}" {
		t.Fatalf("missing getaccount: code=%d body=%s", code, b)
	}
	// POST form.
	code, _, m = do(t, h, "POST", "/wallet/getaccount", `{"address":"`+ownerAddr.Hex()+`"}`)
	if code != 200 || m["balance"] != float64(1000) {
		t.Fatalf("POST getaccount: code=%d body=%v", code, m)
	}
}

func TestGetNowBlockAndSolidity(t *testing.T) {
	_, h := setup(t)
	for _, u := range []string{"/wallet/getnowblock", "/walletsolidity/getnowblock"} {
		code, _, m := do(t, h, "GET", u, "")
		if code != 200 || m["blockID"] == nil || m["block_header"] == nil {
			t.Fatalf("%s: code=%d body=%v", u, code, m)
		}
	}
}

func TestCreateTransactionVisible(t *testing.T) {
	_, h := setup(t)
	body := `{"owner_address":"` + ownerAddr.Base58() + `","to_address":"` + toAddr.Base58() + `","amount":100,"visible":true}`
	code, b, m := do(t, h, "POST", "/wallet/createtransaction", body)
	if code != 200 {
		t.Fatalf("code=%d body=%s", code, b)
	}
	rawHex, _ := m["raw_data_hex"].(string)
	raw, err := hex.DecodeString(rawHex)
	if err != nil {
		t.Fatalf("raw_data_hex: %v (%s)", err, rawHex)
	}
	wantID := hex.EncodeToString(sha256raw(raw))
	if m["txID"] != wantID {
		t.Fatalf("txID=%v want %s body=%s", m["txID"], wantID, b)
	}
	rd, _ := m["raw_data"].(map[string]any)
	contracts, _ := rd["contract"].([]any)
	if len(contracts) != 1 {
		t.Fatalf("contracts=%v body=%s", contracts, b)
	}
	c0, _ := contracts[0].(map[string]any)
	param, _ := c0["parameter"].(map[string]any)
	val, _ := param["value"].(map[string]any)
	if val["owner_address"] != ownerAddr.Base58() {
		t.Fatalf("owner_address=%v want %s body=%s", val["owner_address"], ownerAddr.Base58(), b)
	}
	if val["to_address"] != toAddr.Base58() {
		t.Fatalf("to_address=%v want %s", val["to_address"], toAddr.Base58())
	}
	if m["visible"] != true {
		t.Fatalf("visible=%v body=%s", m["visible"], b)
	}
}

func sha256raw(b []byte) []byte { h := sha256.Sum256(b); return h[:] }

func TestTriggerFunctionSelector(t *testing.T) {
	fake, h := setup(t)
	parameter := strings.Repeat("00", 31) + "0a"
	sel := sha3.NewLegacyKeccak256()
	sel.Write([]byte("transfer(address,uint256)"))
	wantData := append(append([]byte{}, sel.Sum(nil)[:4]...), mustHex(t, parameter)...)

	var createData []byte
	fake.CreateFunc = func(ctx context.Context, typ core.Transaction_Contract_ContractType, msg proto.Message, opts backend.BuildTxOpts) (*core.Transaction, tron.TxID, error) {
		createData = append([]byte(nil), msg.(*core.TriggerSmartContract).GetData()...)
		// Fake only fills head defaults on its default path, not via CreateFunc.
		if opts.RefBlockID.IsZero() {
			opts.RefBlockID = fake.GenesisID
		}
		if opts.TimestampMs == 0 {
			opts.TimestampMs = 1_700_000_000_000
		}
		return backend.BuildTransaction(typ, msg, opts)
	}
	body := `{"owner_address":"` + ownerAddr.Hex() + `","contract_address":"` + toAddr.Hex() +
		`","function_selector":"transfer(address,uint256)","parameter":"` + parameter + `","call_value":0}`
	code, b, m := do(t, h, "POST", "/wallet/triggersmartcontract", body)
	if code != 200 {
		t.Fatalf("triggersmartcontract code=%d body=%s", code, b)
	}
	if string(createData) == "" && len(createData) == 0 {
		t.Fatalf("CreateFunc not called; body=%s", b)
	}
	if hex.EncodeToString(createData) != hex.EncodeToString(wantData) {
		t.Fatalf("trigger data=%x want %x", createData, wantData)
	}
	res, _ := m["result"].(map[string]any)
	if res == nil || res["result"] != true {
		t.Fatalf("trigger result=%v body=%s", m["result"], b)
	}

	var constData []byte
	var constOpts backend.CallOpts
	fake.ConstantFunc = func(ctx context.Context, r *core.TriggerSmartContract, opts backend.CallOpts) (*backend.SimResult, error) {
		constData = append([]byte(nil), r.GetData()...)
		constOpts = opts
		return backend.NewSimResult(nil, []byte{0x01}, 10, 0, nil, core.Transaction_Result_SUCCESS, ""), nil
	}
	code, b, m = do(t, h, "POST", "/walletsolidity/triggerconstantcontract", body)
	if code != 200 {
		t.Fatalf("triggerconstant code=%d body=%s", code, b)
	}
	if hex.EncodeToString(constData) != hex.EncodeToString(wantData) {
		t.Fatalf("constant data=%x want %x", constData, wantData)
	}
	if !constOpts.Solid {
		t.Fatalf("solidity constant opts=%+v", constOpts)
	}

	// estimateenergy goes through Estimate:true.
	code, b, m = do(t, h, "POST", "/wallet/estimateenergy", body)
	if code != 200 || !constOpts.Estimate {
		t.Fatalf("estimate code=%d body=%s opts=%+v", code, b, constOpts)
	}
	if _, ok := m["energy_required"]; !ok {
		t.Fatalf("estimate body=%s", b)
	}
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBroadcast(t *testing.T) {
	fake, h := setup(t)
	code, b, m := do(t, h, "POST", "/wallet/createtransaction",
		`{"owner_address":"`+ownerAddr.Hex()+`","to_address":"`+toAddr.Hex()+`","amount":5}`)
	if code != 200 {
		t.Fatalf("create code=%d body=%s", code, b)
	}
	txID := m["txID"].(string)
	code, b, m = do(t, h, "POST", "/wallet/broadcasttransaction", string(b))
	if code != 200 || m["result"] != true || m["txid"] != txID {
		t.Fatalf("broadcasttransaction code=%d body=%s want txid %s", code, b, txID)
	}
	if len(fake.Broadcasts()) != 1 {
		t.Fatalf("broadcasts=%d", len(fake.Broadcasts()))
	}

	// broadcasthex with a fresh tx (different amount => different id).
	tx, id, err := fake.CreateTransaction(context.Background(), core.Transaction_Contract_TransferContract,
		&core.TransferContract{OwnerAddress: ownerAddr.Bytes(), ToAddress: toAddr.Bytes(), Amount: 9}, backend.BuildTxOpts{})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := proto.Marshal(tx)
	if err != nil {
		t.Fatal(err)
	}
	code, b, m = do(t, h, "POST", "/wallet/broadcasthex", `{"transaction":"`+hex.EncodeToString(raw)+`"}`)
	if code != 200 || m["result"] != true || m["txid"] != id.Hex() || m["code"] != "SUCCESS" {
		t.Fatalf("broadcasthex code=%d body=%s", code, b)
	}
	txStr, _ := m["transaction"].(string)
	if txStr == "" || !strings.Contains(txStr, "raw_data") {
		t.Fatalf("broadcasthex transaction=%q", txStr)
	}
}

func TestTxInfoByBlockNumBareArray(t *testing.T) {
	fake, h := setup(t)
	tid, _ := tron.ParseTxIDHex(strings.Repeat("ab", 32))
	fake.Infos[tid] = &core.TransactionInfo{Id: tid.Bytes(), BlockNumber: 1, Fee: 123}
	code, b, _ := do(t, h, "GET", "/wallet/gettransactioninfobyblocknum?num=1", "")
	if code != 200 || !strings.HasPrefix(strings.TrimSpace(string(b)), "[") {
		t.Fatalf("code=%d body=%s", code, b)
	}
	var arr []map[string]any
	if err := json.Unmarshal(b, &arr); err != nil || len(arr) != 1 {
		t.Fatalf("arr err=%v body=%s", err, b)
	}
	// Solidity at a height beyond solid prints {}.
	code, b, _ = do(t, h, "GET", "/walletsolidity/gettransactioninfobyblocknum?num=999", "")
	if code != 200 || strings.TrimSpace(string(b)) != "{}" {
		t.Fatalf("solid missing code=%d body=%s", code, b)
	}
}

func TestFollowerErrorShape(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeFollower)
	defer fake.Events().Close()
	fake.Fail["CreateTransaction"] = backend.Errorf(backend.ErrUnsupportedInFollowerMode, "create is not available in follower mode")
	h := NewHandler(fake)
	code, b, m := do(t, h, "POST", "/wallet/createtransaction",
		`{"owner_address":"`+ownerAddr.Hex()+`","to_address":"`+toAddr.Hex()+`","amount":1}`)
	if code != 200 {
		t.Fatalf("code=%d body=%s", code, b)
	}
	errStr, _ := m["Error"].(string)
	if !strings.Contains(errStr, "follower") {
		t.Fatalf("Error=%q body=%s", errStr, b)
	}
}

func TestSmoke(t *testing.T) {
	_, h := setup(t)
	// getreward hand JSON.
	code, _, m := do(t, h, "GET", "/wallet/getreward?address="+ownerAddr.Hex(), "")
	if code != 200 || m["reward"] != float64(777) {
		t.Fatalf("getreward code=%d body=%v", code, m)
	}
	// getblockbynum missing => {}.
	code, b, _ := do(t, h, "GET", "/wallet/getblockbynum?num=9999", "")
	if code != 200 || strings.TrimSpace(string(b)) != "{}" {
		t.Fatalf("getblockbynum missing code=%d body=%s", code, b)
	}
	// getblockbynum present (genesis = 0).
	code, _, m = do(t, h, "GET", "/wallet/getblockbynum?num=0", "")
	if code != 200 || m["blockID"] == nil {
		t.Fatalf("getblockbynum 0 code=%d body=%v", code, m)
	}
	// Derived energy price.
	code, _, m = do(t, h, "GET", "/wallet/getenergyprices", "")
	if code != 200 || m["prices"] != "0:420" {
		t.Fatalf("getenergyprices code=%d body=%v", code, m)
	}
	// Unknown endpoint => 404 JSON Error.
	code, b, _ = do(t, h, "GET", "/wallet/nosuchendpoint", "")
	if code != 404 || !strings.Contains(string(b), `"Error"`) {
		t.Fatalf("unknown code=%d body=%s", code, b)
	}
	// getblock with numeric id_or_num.
	code, _, m = do(t, h, "GET", "/wallet/getblock?id_or_num=0", "")
	if code != 200 || m["blockID"] == nil {
		t.Fatalf("getblock code=%d body=%v", code, m)
	}
}

func TestBuildersSmoke(t *testing.T) {
	fake, h := setup(t)
	_ = fake
	cases := []string{
		"/wallet/freezebalancev2|{\"owner_address\":\"" + ownerAddr.Hex() + "\",\"frozen_balance\":100,\"resource\":\"BANDWIDTH\"}",
		"/wallet/withdrawbalance|{\"owner_address\":\"" + ownerAddr.Hex() + "\"}",
		"/wallet/createwitness|{\"owner_address\":\"" + ownerAddr.Base58() + "\",\"url\":\"https://example.com\",\"visible\":true}",
		"/wallet/votewitnessaccount|{\"owner_address\":\"" + ownerAddr.Hex() + "\",\"votes\":[]}",
	}
	for _, tc := range cases {
		parts := strings.SplitN(tc, "|", 2)
		code, b, m := do(t, h, "POST", parts[0], parts[1])
		if code != 200 || m["txID"] == nil {
			t.Fatalf("%s code=%d body=%s", parts[0], code, b)
		}
		if m["Error"] != nil {
			t.Fatalf("%s error body=%s", parts[0], b)
		}
	}
}

func TestDeployContract(t *testing.T) {
	_, h := setup(t)
	body := `{"owner_address":"` + ownerAddr.Hex() + `","bytecode":"60806040","parameter":"1234","abi":"[]","call_value":7,"fee_limit":1000}`
	code, b, m := do(t, h, "POST", "/wallet/deploycontract", body)
	if code != 200 || m["txID"] == nil || m["contract_address"] == nil {
		t.Fatalf("deploy code=%d body=%s", code, b)
	}
	rd, _ := m["raw_data"].(map[string]any)
	contracts, _ := rd["contract"].([]any)
	c0, _ := contracts[0].(map[string]any)
	param, _ := c0["parameter"].(map[string]any)
	val, _ := param["value"].(map[string]any)
	nc, _ := val["new_contract"].(map[string]any)
	if nc["bytecode"] != "608060401234" {
		t.Fatalf("bytecode=%v body=%s", nc["bytecode"], b)
	}
}

// P2-11: /wallet/getblock strips transactions unless detail=true
// (java-tron Wallet.getBlock); other block reads keep them, and the
// backend's block is never mutated by stripping.
func TestGetBlockDetailFlag(t *testing.T) {
	fake, h := setup(t)
	anyMsg, err := anypb.New(&core.TransferContract{OwnerAddress: ownerAddr.Bytes(), ToAddress: toAddr.Bytes(), Amount: 5})
	if err != nil {
		t.Fatal(err)
	}
	tx := &core.Transaction{RawData: &core.TransactionRaw{
		Timestamp: 1_700_000_003_000, Expiration: 1_700_000_063_000,
		Contract: []*core.Transaction_Contract{{Type: core.Transaction_Contract_TransferContract, Parameter: anyMsg}},
	}}
	blk1 := &core.Block{
		BlockHeader:  &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: 1, Timestamp: 1_700_000_003_000}},
		Transactions: []*core.Transaction{tx},
	}
	fake.Blocks = append(fake.Blocks, blk1)

	// detail omitted -> no transactions key.
	code, _, m := do(t, h, "GET", "/wallet/getblock?id_or_num=1", "")
	if code != 200 || m["transactions"] != nil {
		t.Fatalf("getblock no-detail code=%d body=%v", code, m)
	}
	// detail=false explicitly (POST body) -> still stripped.
	code, _, m = do(t, h, "POST", "/wallet/getblock", `{"id_or_num":"1","detail":false}`)
	if code != 200 || m["transactions"] != nil {
		t.Fatalf("getblock detail=false code=%d body=%v", code, m)
	}
	// detail=true -> transactions present.
	code, _, m = do(t, h, "GET", "/wallet/getblock?id_or_num=1&detail=true", "")
	txs, _ := m["transactions"].([]any)
	if code != 200 || len(txs) != 1 {
		t.Fatalf("getblock detail=true code=%d txs=%v body=%v", code, txs, m)
	}
	// getblockbynum is a different endpoint and keeps transactions.
	code, _, m = do(t, h, "GET", "/wallet/getblockbynum?num=1", "")
	if code != 200 || m["transactions"] == nil {
		t.Fatalf("getblockbynum code=%d body=%v, want transactions", code, m)
	}
	// Stripping must not mutate the backend's shared block.
	if len(fake.Blocks[1].GetTransactions()) != 1 {
		t.Fatal("backend block mutated by detail stripping")
	}
}

// P1-4 HTTP parity: omitted consume_user_resource_percent defaults to 100
// at the servlet layer; an explicit value (including 0) is preserved.
func TestDeployContractPercentParity(t *testing.T) {
	_, h := setup(t)
	percentOf := func(body string) any {
		t.Helper()
		code, b, m := do(t, h, "POST", "/wallet/deploycontract", body)
		if code != 200 || m["txID"] == nil {
			t.Fatalf("deploy code=%d body=%s", code, b)
		}
		rd, _ := m["raw_data"].(map[string]any)
		contracts, _ := rd["contract"].([]any)
		c0, _ := contracts[0].(map[string]any)
		param, _ := c0["parameter"].(map[string]any)
		val, _ := param["value"].(map[string]any)
		nc, _ := val["new_contract"].(map[string]any)
		return nc["consume_user_resource_percent"]
	}
	base := `{"owner_address":"` + ownerAddr.Hex() + `","bytecode":"60806040","abi":"[]","fee_limit":1000`
	if got := percentOf(base + `}`); got != float64(100) {
		t.Fatalf("omitted percent=%v, want 100", got)
	}
	if got := percentOf(base + `,"consume_user_resource_percent":30}`); got != float64(30) {
		t.Fatalf("explicit 30 percent=%v, want 30", got)
	}
	// Explicit 0 ("developer pays all") must not become 100; proto3 JSON
	// omits zero fields, so absent-or-0 both prove preservation.
	if got := percentOf(base + `,"consume_user_resource_percent":0}`); got != nil && got != float64(0) {
		t.Fatalf("explicit 0 percent=%v, want 0/absent", got)
	}
}
