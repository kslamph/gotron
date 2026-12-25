package trnhttp

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// Expected values come from the proto contracts and from java-tron's HTTP
// servlets (named per test), not from this gateway's output.

const (
	headNum  = 120
	solidNum = 110
	// big is 2^53+1: it does not survive a float64 round trip.
	big = int64(9007199254740993)
)

// argsBackend records the arguments FakeBackend ignores.
type argsBackend struct {
	*backend.FakeBackend
	accountSolid bool
	resourceType int32
	timestamp    int64
}

func (a *argsBackend) GetAccount(ctx context.Context, addr tron.Address, solid bool) (*core.Account, error) {
	a.accountSolid = solid
	return a.FakeBackend.GetAccount(ctx, addr, solid)
}

func (a *argsBackend) GetCanDelegatedMaxSize(ctx context.Context, addr tron.Address, typ int32, solid bool) (int64, error) {
	a.resourceType = typ
	return a.FakeBackend.GetCanDelegatedMaxSize(ctx, addr, typ, solid)
}

func (a *argsBackend) GetCanWithdrawUnfreezeAmount(ctx context.Context, addr tron.Address, ts int64, solid bool) (int64, error) {
	a.timestamp = ts
	return a.FakeBackend.GetCanWithdrawUnfreezeAmount(ctx, addr, ts, solid)
}

var (
	solidTx  = tron.TxID(bytes.Repeat([]byte{0xa1}, 32))
	headTx   = tron.TxID(bytes.Repeat([]byte{0xb2}, 32))
	witness  = tron.MustParseHex("41" + strings.Repeat("44", 20))
	missTxID = strings.Repeat("cd", 32)
)

func transfer(t *testing.T, amount int64) *core.Transaction {
	t.Helper()
	p, err := anypb.New(&core.TransferContract{OwnerAddress: ownerAddr.Bytes(), ToAddress: toAddr.Bytes(), Amount: amount})
	if err != nil {
		t.Fatal(err)
	}
	return &core.Transaction{RawData: &core.TransactionRaw{
		RefBlockBytes: []byte{0xab, 0xcd}, Timestamp: 1_700_000_000_111, Expiration: 1_700_000_060_222,
		Contract: []*core.Transaction_Contract{{Type: core.Transaction_Contract_TransferContract, Parameter: p}},
	}}
}

func rawID(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return sha256raw(b)
}

// blockID is java-tron's BlockCapsule.BlockId: the header hash with the height
// written over the first eight bytes.
func blockID(t *testing.T, b *core.Block) string {
	t.Helper()
	h := rawID(t, b.BlockHeader.RawData)
	return fmt.Sprintf("%016x", b.BlockHeader.RawData.Number) + hex.EncodeToString(h[8:])
}

// chain seeds heights 0..headNum with solid height solidNum.
func chain(t *testing.T) (*argsBackend, http.Handler) {
	t.Helper()
	fake, _ := setup(t)
	fake.Blocks = nil
	for n := int64(0); n <= headNum; n++ {
		fake.Blocks = append(fake.Blocks, &core.Block{
			BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{
				Number: n, Timestamp: big + n, WitnessAddress: witness.Bytes(),
			}},
			Transactions: []*core.Transaction{transfer(t, n+1)},
		})
	}
	fake.SolidHeight = solidNum
	fake.Txs[solidTx], fake.Txs[headTx] = transfer(t, big), transfer(t, 7)
	fake.Infos[solidTx] = &core.TransactionInfo{Id: solidTx.Bytes(), BlockNumber: solidNum, Fee: big, BlockTimeStamp: 31}
	fake.Infos[headTx] = &core.TransactionInfo{Id: headTx.Bytes(), BlockNumber: headNum, Fee: 17, BlockTimeStamp: 32}
	a := &argsBackend{FakeBackend: fake}
	return a, NewHandler(a)
}

func decodeNum(t *testing.T, b []byte) any {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		t.Fatalf("bad JSON %q: %v", b, err)
	}
	return v
}

// wantJSON requires status 200 and exactly the JSON document want.
func wantJSON(t *testing.T, h http.Handler, method, url, body, want string) {
	t.Helper()
	code, b, _ := do(t, h, method, url, body)
	if code != 200 || !reflect.DeepEqual(decodeNum(t, b), decodeNum(t, []byte(want))) {
		t.Errorf("%s %s %s: code=%d\n got %s\nwant %s", method, url, body, code, b, want)
	}
}

// wantError requires java-tron's error shape: status 200, only an Error key.
func wantError(t *testing.T, h http.Handler, method, url, body, detail string) {
	t.Helper()
	code, b, m := do(t, h, method, url, body)
	msg, _ := m["Error"].(string)
	if code != 200 || len(m) != 1 || msg == "" || !strings.Contains(msg, detail) {
		t.Errorf("%s %s %s: code=%d body=%s, want Error containing %q", method, url, body, code, b, detail)
	}
}

// wantNoData accepts {} or an Error, for input where java-tron's servlets differ
// between the two.
func wantNoData(t *testing.T, h http.Handler, url string) {
	t.Helper()
	code, b, m := do(t, h, "GET", url, "")
	if code != 200 || string(b) != `{}` && (len(m) != 1 || m["Error"] == nil) {
		t.Errorf("%s: code=%d body=%s, want {} or Error", url, code, b)
	}
}

type blockJSON struct {
	BlockID string `json:"blockID"`
	Header  struct {
		Raw struct {
			Number    int64  `json:"number"`
			Timestamp int64  `json:"timestamp"`
			Witness   string `json:"witness_address"`
		} `json:"raw_data"`
	} `json:"block_header"`
	Transactions []any `json:"transactions"`
}

func getBlockJSON(t *testing.T, h http.Handler, method, url, body string) blockJSON {
	t.Helper()
	code, b, _ := do(t, h, method, url, body)
	var v blockJSON
	if err := json.Unmarshal(b, &v); err != nil || code != 200 {
		t.Fatalf("%s %s %s: code=%d body=%s err=%v", method, url, body, code, b, err)
	}
	return v
}

// GetNowBlockServlet, GetBlockByNumServlet, GetBlockByIdServlet, GetBlockServlet.
func TestReadsSingleBlock(t *testing.T) {
	a, h := chain(t)
	id := func(n int) string { return blockID(t, a.Blocks[n]) }
	cases := []struct {
		method, url, body string
		num               int64
		txs               int
	}{
		{"GET", "/wallet/getnowblock", "", headNum, 1},
		{"GET", "/walletsolidity/getnowblock", "", solidNum, 1},
		{"GET", "/wallet/getblockbynum?num=115", "", 115, 1},
		{"POST", "/wallet/getblockbynum", `{"num":115}`, 115, 1},
		{"GET", "/walletsolidity/getblockbynum?num=109", "", 109, 1},
		{"GET", "/wallet/getblockbynum", "", 0, 1},
		{"POST", "/wallet/getblockbynum", `{}`, 0, 1},
		{"GET", "/wallet/getblockbyid?value=" + id(7), "", 7, 1},
		{"POST", "/wallet/getblockbyid", `{"value":"` + id(8) + `"}`, 8, 1},
		{"GET", "/wallet/getblock", "", headNum, 0},
		{"GET", "/walletsolidity/getblock", "", solidNum, 0},
		{"POST", "/wallet/getblock", `{"detail":true}`, headNum, 1},
		{"GET", "/wallet/getblock?id_or_num=5", "", 5, 0},
		{"GET", "/wallet/getblock?id_or_num=%2B5", "", 5, 0},
		{"POST", "/wallet/getblock", `{"id_or_num":"6","detail":true}`, 6, 1},
		{"GET", "/walletsolidity/getblock?id_or_num=110&detail=true", "", 110, 1},
		{"GET", "/wallet/getblock?id_or_num=" + id(9), "", 9, 0},
		{"POST", "/wallet/getblock", `{"id_or_num":"` + id(10) + `","detail":true}`, 10, 1},
	}
	for _, c := range cases {
		v := getBlockJSON(t, h, c.method, c.url, c.body)
		raw := v.Header.Raw
		if raw.Number != c.num || raw.Timestamp != big+c.num || raw.Witness != witness.Hex() ||
			v.BlockID != id(int(c.num)) || len(v.Transactions) != c.txs {
			t.Errorf("%s %s %s: got %+v, want height %d with %d txs", c.method, c.url, c.body, v, c.num, c.txs)
		}
	}
	for _, v := range []blockJSON{
		getBlockJSON(t, h, "GET", "/wallet/getnowblock?visible=true", ""),
		getBlockJSON(t, h, "POST", "/wallet/getblockbynum", `{"num":3,"visible":true}`),
		getBlockJSON(t, h, "GET", "/wallet/getblock?id_or_num=3&visible=true", ""),
	} {
		if v.Header.Raw.Witness != witness.Base58() {
			t.Errorf("visible witness_address=%q, want %s", v.Header.Raw.Witness, witness.Base58())
		}
	}
}

func TestReadsBlockMissingAndInvalid(t *testing.T) {
	a, h := chain(t)
	unknown := "0000000000000005" + strings.Repeat("ab", 24)
	for _, u := range []string{
		"/wallet/getblockbynum?num=121",
		"/wallet/getblockbynum?num=-1",
		"/walletsolidity/getblockbynum?num=111",
		"/wallet/getblockbyid?value=" + unknown,
		"/wallet/getblock?id_or_num=121",
		"/walletsolidity/getblock?id_or_num=111",
		"/wallet/getblock?id_or_num=" + unknown,
	} {
		wantJSON(t, h, "GET", u, "", `{}`)
	}
	before := len(a.Calls())
	wantError(t, h, "GET", "/wallet/getblockbynum?num=abc", "", "")
	wantError(t, h, "POST", "/wallet/getblockbynum", `{"num":"1x"}`, "")
	wantNoData(t, h, "/wallet/getblockbyid")
	wantError(t, h, "GET", "/wallet/getblockbyid?value="+strings.Repeat("zz", 32), "", "")
	// Not a Long (WalletUtil.isLong) and not a 64-digit hash (Wallet.getBlock).
	for _, s := range []string{"nothex", "0x10", "1.5", "1e2", "-", "12a", strings.Repeat("zz", 32)} {
		wantError(t, h, "GET", "/wallet/getblock?id_or_num="+s, "", "legal block hash")
	}
	if got := a.Calls()[before:]; len(got) != 0 {
		t.Errorf("invalid input reached the backend: %v", got)
	}
}

func heights(t *testing.T, h http.Handler, method, url, body string) []int64 {
	t.Helper()
	code, b, _ := do(t, h, method, url, body)
	var v struct {
		Block []blockJSON `json:"block"`
	}
	if err := json.Unmarshal(b, &v); err != nil || code != 200 || strings.Contains(string(b), `"Error"`) {
		t.Fatalf("%s %s %s: code=%d body=%s err=%v", method, url, body, code, b, err)
	}
	var out []int64
	for _, blk := range v.Block {
		out = append(out, blk.Header.Raw.Number)
	}
	return out
}

func span(from, to int64) []int64 {
	var out []int64
	for n := from; n <= to; n++ {
		out = append(out, n)
	}
	return out
}

// GetBlockByLimitNextServlet and GetBlockByLatestNumServlet: [startNum,endNum),
// at most 100 blocks, ascending; anything else prints no blocks.
func TestReadsBlockRanges(t *testing.T) {
	a, h := chain(t)
	cases := []struct {
		method, url, body string
		want              []int64
	}{
		{"GET", "/wallet/getblockbylimitnext?startNum=3&endNum=6", "", span(3, 5)},
		{"POST", "/wallet/getblockbylimitnext", `{"startNum":4,"endNum":5}`, span(4, 4)},
		{"POST", "/wallet/getblockbylimitnext", `{"endNum":2}`, span(0, 1)},
		{"GET", "/wallet/getblockbylimitnext?startNum=10&endNum=110", "", span(10, 109)},
		{"GET", "/wallet/getblockbylimitnext?startNum=118&endNum=200", "", span(118, headNum)},
		{"GET", "/wallet/getblockbylatestnum?num=1", "", span(headNum, headNum)},
		{"POST", "/wallet/getblockbylatestnum", `{"num":3}`, span(118, headNum)},
		{"GET", "/wallet/getblockbylatestnum?num=99", "", span(22, headNum)},
	}
	for _, c := range cases {
		if got := heights(t, h, c.method, c.url, c.body); !slices.Equal(got, c.want) {
			t.Errorf("%s %s %s: heights=%v want %v", c.method, c.url, c.body, got, c.want)
		}
	}
	for _, u := range []string{"/wallet/getblockbylimitnext?startNum=1&endNum=2&visible=true", "/wallet/getblockbylatestnum?num=2&visible=true"} {
		contains(t, h, "GET", u, "", `"witness_address":"`+witness.Base58()+`"`)
	}
	// Valid ranges with nothing in them: either empty form is acceptable.
	for _, u := range []string{"/wallet/getblockbylimitnext?startNum=500&endNum=501", "/wallet/getblockbylimitnext?startNum=-1&endNum=3"} {
		_, b, _ := do(t, h, "GET", u, "")
		if s := string(b); s != `{}` && s != `{"block":[]}` {
			t.Errorf("%s: body=%s want no blocks", u, s)
		}
	}
	before := len(a.Calls())
	for _, u := range []string{
		"getblockbylimitnext?startNum=5&endNum=5", "getblockbylimitnext?startNum=6&endNum=5",
		"getblockbylimitnext?startNum=0&endNum=101", "getblockbylimitnext?startNum=-5&endNum=0",
		"getblockbylatestnum?num=0", "getblockbylatestnum?num=-3",
	} {
		wantJSON(t, h, "GET", "/wallet/"+u, "", `{}`)
	}
	wantError(t, h, "GET", "/wallet/getblockbylimitnext?startNum=x&endNum=3", "", "")
	wantError(t, h, "GET", "/wallet/getblockbylimitnext?startNum=1&endNum=y", "", "")
	wantError(t, h, "POST", "/wallet/getblockbylimitnext", `{"startNum":"x","endNum":3}`, "")
	wantError(t, h, "GET", "/wallet/getblockbylatestnum?num=z", "", "")
	if got := a.Calls()[before:]; len(got) != 0 {
		t.Errorf("rejected range reached the backend: %v", got)
	}
	wantJSON(t, h, "GET", "/wallet/getblockbylatestnum?num=101", "", `{}`)

	// Short chain: asking for more blocks than exist returns them all.
	a.Blocks = a.Blocks[:4]
	if got := heights(t, h, "GET", "/wallet/getblockbylatestnum?num=50", ""); !slices.Equal(got, span(0, 3)) {
		t.Errorf("short chain heights=%v want 0..3", got)
	}
}

// GetTransactionByIdServlet, GetTransactionInfoByIdServlet,
// GetTransactionInfoByBlockNumServlet.
func TestReadsTransactions(t *testing.T) {
	a, h := chain(t)
	for _, c := range []struct {
		method, url, body, owner string
		id                       tron.TxID
		amount                   int64
	}{
		{"GET", "/wallet/gettransactionbyid?value=" + solidTx.Hex(), "", ownerAddr.Hex(), solidTx, big},
		{"GET", "/walletsolidity/gettransactionbyid?value=" + solidTx.Hex(), "", ownerAddr.Hex(), solidTx, big},
		{"POST", "/wallet/gettransactionbyid", `{"value":"` + headTx.Hex() + `","visible":true}`, ownerAddr.Base58(), headTx, 7},
	} {
		code, b, _ := do(t, h, c.method, c.url, c.body)
		s := string(b)
		if code != 200 ||
			!strings.Contains(s, fmt.Sprintf(`"amount":%d,`, c.amount)) && !strings.Contains(s, fmt.Sprintf(`"amount":%d}`, c.amount)) ||
			!strings.Contains(s, `"owner_address":"`+c.owner+`"`) ||
			!strings.Contains(s, hex.EncodeToString(rawID(t, a.Txs[c.id].RawData))) {
			t.Errorf("%s %s: code=%d body=%s", c.method, c.url, code, s)
		}
	}
	solidInfo := fmt.Sprintf(`{"id":"%s","fee":%d,"blockNumber":110,"blockTimeStamp":31}`, solidTx.Hex(), big)
	headInfo := fmt.Sprintf(`{"id":"%s","fee":17,"blockNumber":120,"blockTimeStamp":32}`, headTx.Hex())
	for _, c := range []struct{ method, url, body, want string }{
		{"GET", "/wallet/gettransactioninfobyid?value=" + headTx.Hex(), "", headInfo},
		{"POST", "/walletsolidity/gettransactioninfobyid", `{"value":"` + solidTx.Hex() + `"}`, solidInfo},
		{"GET", "/walletsolidity/gettransactionbyid?value=" + headTx.Hex(), "", `{}`},
		{"GET", "/walletsolidity/gettransactioninfobyid?value=" + headTx.Hex(), "", `{}`},
		{"GET", "/wallet/gettransactionbyid?value=" + missTxID, "", `{}`},
		{"GET", "/wallet/gettransactioninfobyid?value=" + missTxID, "", `{}`},
		{"GET", "/wallet/gettransactioninfobyblocknum?num=120", "", `[` + headInfo + `]`},
		{"POST", "/walletsolidity/gettransactioninfobyblocknum", `{"num":110}`, `[` + solidInfo + `]`},
	} {
		wantJSON(t, h, c.method, c.url, c.body, c.want)
	}
	_, b, _ := do(t, h, "GET", "/walletsolidity/gettransactioninfobyblocknum?num=120", "")
	if s := string(b); s != `{}` && s != `[]` {
		t.Errorf("unsolidified receipts on solidity: %s", s)
	}
	before := len(a.Calls())
	for _, e := range []string{"gettransactionbyid", "gettransactioninfobyid"} {
		wantNoData(t, h, "/wallet/"+e)
		wantError(t, h, "GET", "/wallet/"+e+"?value="+strings.Repeat("zz", 32), "", "")
	}
	wantError(t, h, "GET", "/wallet/gettransactioninfobyblocknum", "", "")
	wantError(t, h, "GET", "/wallet/gettransactioninfobyblocknum?num=q", "", "")
	if got := a.Calls()[before:]; len(got) != 0 {
		t.Errorf("invalid input reached the backend: %v", got)
	}
}

// GetTransactionSignWeightServlet and GetTransactionApprovedListServlet read a
// JSON transaction. The hex "value" forms are a gotron extension.
func TestReadsRequestTransaction(t *testing.T) {
	a, h := chain(t)
	var got *core.Transaction
	a.SignWeightFunc = func(_ context.Context, tx *core.Transaction) (*api.TransactionSignWeight, error) {
		got = tx
		return &api.TransactionSignWeight{CurrentWeight: big, ApprovedList: [][]byte{toAddr.Bytes()}}, nil
	}
	a.ApprovedListFunc = func(_ context.Context, tx *core.Transaction) (*api.TransactionApprovedList, error) {
		got = tx
		return &api.TransactionApprovedList{ApprovedList: [][]byte{otherAddr.Bytes()}}, nil
	}
	want := transfer(t, big)
	raw, err := proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	other, err := proto.Marshal(transfer(t, 7))
	if err != nil {
		t.Fatal(err)
	}
	jsonTx := func(owner, to, visible string) string {
		return fmt.Sprintf(`{%s"raw_data":{"contract":[{"type":"TransferContract","parameter":{"type_url":"type.googleapis.com/protocol.TransferContract","value":{"owner_address":"%s","to_address":"%s","amount":%d}}}],"ref_block_bytes":"abcd","timestamp":1700000000111,"expiration":1700000060222}}`,
			visible, owner, to, big)
	}
	plain := jsonTx(ownerAddr.Hex(), toAddr.Hex(), "")
	visible := jsonTx(ownerAddr.Base58(), toAddr.Base58(), `"visible":true,`)
	hexBody := `{"value":"` + hex.EncodeToString(raw) + `"}`
	for _, e := range []struct{ name, key, plain, visible string }{
		{"getsignweight", "current_weight", toAddr.Hex(), toAddr.Base58()},
		{"gettransactionsignweight", "current_weight", toAddr.Hex(), toAddr.Base58()},
		{"getapprovedlist", "approved_list", otherAddr.Hex(), otherAddr.Base58()},
		{"gettransactionapprovedlist", "approved_list", otherAddr.Hex(), otherAddr.Base58()},
	} {
		for _, c := range []struct{ method, query, body, addr string }{
			{"POST", "", plain, e.plain},
			{"POST", "", visible, e.visible},
			{"POST", "", hexBody, e.plain},
			{"GET", "?value=" + hex.EncodeToString(raw), "", e.plain},
		} {
			got = nil
			body := contains(t, h, c.method, "/wallet/"+e.name+c.query, c.body, `"`+c.addr+`"`, e.key)
			if e.key == "current_weight" && !strings.Contains(body, fmt.Sprintf(`"current_weight":%d`, big)) {
				t.Errorf("%s: weight lost precision: %s", e.name, body)
			}
			if !proto.Equal(got, want) {
				t.Errorf("%s %s %q: backend got %v, want %v", c.method, e.name, c.body, got, want)
			}
		}
		// java-tron reads the POST body; a query parameter must not replace it.
		got = nil
		contains(t, h, "POST", "/wallet/"+e.name+"?value="+hex.EncodeToString(other), plain, e.key)
		if !proto.Equal(got, want) {
			t.Errorf("%s body with query value: backend got %v, want %v", e.name, got, want)
		}
		got = nil
		for _, c := range []struct{ method, query, body string }{
			{"POST", "", ""},
			{"GET", "", ""},
			{"POST", "", `{"raw_data":`},
			{"POST", "", `not json`},
			{"POST", "", strings.Replace(plain, `"abcd"`, `"zz"`, 1)},
			{"GET", "?value=zz", ""},
			{"GET", "?value=ffffff", ""},
		} {
			wantError(t, h, c.method, "/wallet/"+e.name+c.query, c.body, "")
		}
		if got != nil {
			t.Errorf("%s: invalid input reached the backend: %v", e.name, got)
		}
	}
}

// Each account-style servlet: GET parameter and POST body, address format
// selected by visible, exact proto fields in the reply.
func TestReadsAccountsAndContracts(t *testing.T) {
	a, h := chain(t)
	o, to := ownerAddr, toAddr
	a.Accounts[o] = &core.Account{Address: o.Bytes(), Balance: big}
	a.Resources[o] = &api.AccountResourceMessage{FreeNetUsed: 2, FreeNetLimit: 3, EnergyLimit: big}
	a.Nets[o] = &api.AccountNetMessage{FreeNetUsed: 4, NetLimit: big}
	a.Delegated[[2]tron.Address{o, to}] = &api.DelegatedResourceList{DelegatedResource: []*core.DelegatedResource{
		{From: o.Bytes(), To: to.Bytes(), FrozenBalanceForBandwidth: 5, FrozenBalanceForEnergy: big},
	}}
	a.DelegatedIndex[o] = &core.DelegatedResourceAccountIndex{
		Account: o.Bytes(), FromAccounts: [][]byte{to.Bytes()}, ToAccounts: [][]byte{otherAddr.Bytes()},
	}
	a.CanDelegate[o], a.UnfreezeCount[o], a.WithdrawAmount[o] = big, 31, big+2
	a.Contracts[o] = &core.SmartContract{OriginAddress: to.Bytes(), ContractAddress: o.Bytes(), CallValue: big, Name: "plain"}
	a.ContractInfos[o] = &core.SmartContractDataWrapper{
		SmartContract: &core.SmartContract{OriginAddress: to.Bytes(), Name: "wrapped"}, Runtimecode: []byte{0xbe, 0xef},
	}
	a.Rewards[o], a.Brokerages[o] = big, 20

	// In want, {o}, {to} and {x} are the three addresses in the request format.
	cases := []struct {
		name string
		args [][2]string // request fields; values may use the placeholders
		want string
	}{
		{"getaccount", [][2]string{{"address", "{o}"}}, `{"address":"{o}","balance":9007199254740993}`},
		{"getaccountresource", [][2]string{{"address", "{o}"}}, `{"freeNetUsed":2,"freeNetLimit":3,"EnergyLimit":9007199254740993}`},
		{"getaccountnet", [][2]string{{"address", "{o}"}}, `{"freeNetUsed":4,"NetLimit":9007199254740993}`},
		{"getdelegatedresourcev2", [][2]string{{"fromAddress", "{o}"}, {"toAddress", "{to}"}},
			`{"delegatedResource":[{"from":"{o}","to":"{to}","frozen_balance_for_bandwidth":5,"frozen_balance_for_energy":9007199254740993}]}`},
		{"getdelegatedresourceaccountindexv2", [][2]string{{"value", "{o}"}}, `{"account":"{o}","fromAccounts":["{to}"],"toAccounts":["{x}"]}`},
		{"getcandelegatedmaxsize", [][2]string{{"owner_address", "{o}"}, {"type", "1"}}, `{"max_size":9007199254740993}`},
		{"getavailableunfreezecount", [][2]string{{"owner_address", "{o}"}}, `{"count":31}`},
		{"getcanwithdrawunfreezeamount", [][2]string{{"owner_address", "{o}"}, {"timestamp", "9007199254740995"}}, `{"amount":9007199254740995}`},
		{"getcontract", [][2]string{{"value", "{o}"}}, `{"origin_address":"{to}","contract_address":"{o}","call_value":9007199254740993,"name":"plain"}`},
		{"getcontractinfo", [][2]string{{"value", "{o}"}}, `{"smart_contract":{"origin_address":"{to}","name":"wrapped"},"runtimecode":"beef"}`},
		{"getreward", [][2]string{{"address", "{o}"}}, `{"reward":9007199254740993}`},
		{"getbrokerage", [][2]string{{"address", "{o}"}}, `{"brokerage":20}`},
	}
	for _, visible := range []bool{false, true} {
		format := func(x tron.Address) string {
			if visible {
				return x.Base58()
			}
			return x.Hex()
		}
		r := strings.NewReplacer("{o}", format(o), "{to}", format(to), "{x}", format(otherAddr))
		for _, c := range cases {
			query := fmt.Sprintf("?visible=%t", visible)
			fields := []string{fmt.Sprintf(`"visible":%t`, visible)}
			for _, kv := range c.args {
				query += "&" + kv[0] + "=" + r.Replace(kv[1])
				fields = append(fields, fmt.Sprintf(`"%s":"%s"`, kv[0], r.Replace(kv[1])))
			}
			for _, m := range []struct{ method, url, body string }{
				{"GET", "/wallet/" + c.name + query, ""},
				{"POST", "/wallet/" + c.name, "{" + strings.Join(fields, ",") + "}"},
			} {
				a.resourceType, a.timestamp = 0, 0
				wantJSON(t, h, m.method, m.url, m.body, r.Replace(c.want))
				if c.name == "getcandelegatedmaxsize" && a.resourceType != 1 {
					t.Errorf("%s %s: resource type=%d want 1", m.method, c.name, a.resourceType)
				}
				if c.name == "getcanwithdrawunfreezeamount" && a.timestamp != big+2 {
					t.Errorf("%s %s: timestamp=%d want %d", m.method, c.name, a.timestamp, big+2)
				}
			}
		}
	}
	for _, c := range []struct {
		url   string
		solid bool
	}{{"/wallet/getaccount", false}, {"/walletsolidity/getaccount", true}} {
		do(t, h, "GET", c.url+"?address="+o.Hex(), "")
		if a.accountSolid != c.solid {
			t.Errorf("%s: solid=%t want %t", c.url, a.accountSolid, c.solid)
		}
	}

	before := len(a.Calls())
	for _, c := range cases {
		key := c.args[0][0]
		// Non-hex characters fail ByteArray.fromHexString in every servlet.
		wantError(t, h, "GET", "/wallet/"+c.name+"?"+key+"=41zz", "", "")
		wantNoData(t, h, "/wallet/"+c.name)
		// getreward and getbrokerage detect the format from the 41 prefix
		// (Util.getAddress), so hex is valid there even when visible.
		if c.name != "getreward" && c.name != "getbrokerage" {
			wantNoData(t, h, "/wallet/"+c.name+"?visible=true&"+key+"="+o.Hex())
		}
	}
	wantError(t, h, "GET", "/wallet/getdelegatedresourcev2?fromAddress="+o.Hex()+"&toAddress=41zz", "", "")
	wantError(t, h, "GET", "/wallet/getcandelegatedmaxsize?type=x&owner_address="+o.Hex(), "", "")
	wantError(t, h, "GET", "/wallet/getcanwithdrawunfreezeamount?timestamp=x&owner_address="+o.Hex(), "", "")
	if got := a.Calls()[before:]; len(got) != 0 {
		t.Errorf("invalid input reached the backend: %v", got)
	}
}

// ListNodes, GetChainParameters, GetNodeInfo, ListWitnesses, ListProposals,
// GetProposalById and the asset issue servlets.
func TestReadsNodeAndLists(t *testing.T) {
	a, h := chain(t)
	a.Info = &core.NodeInfo{BeginSyncNum: big, Block: "head-id", SolidityBlock: "solid-id"}
	a.Nodes = []*api.Node{{Address: &api.Address{Host: []byte("ab"), Port: 18888}}}
	a.Params = []*core.ChainParameters_ChainParameter{
		{Key: "getCreateAccountFee", Value: 11}, {Key: "getEnergyFee", Value: big}, {Key: "getTransactionFee", Value: 1234},
	}
	a.Witnesses = []*core.Witness{{Address: witness.Bytes(), VoteCount: big, Url: "http://w", TotalMissed: 2}}
	a.Proposals = []*core.Proposal{
		{ProposalId: 4, ProposerAddress: toAddr.Bytes(), CreateTime: 40},
		{ProposalId: big, ProposerAddress: ownerAddr.Bytes(), ExpirationTime: 51},
	}
	for i, name := range []string{"aaa", "bbb", "ccc", "ddd"} {
		a.Assets = append(a.Assets, &core.AssetIssueContract{
			Id: fmt.Sprint(1000001 + i), OwnerAddress: ownerAddr.Bytes(), Name: []byte(name), TotalSupply: big + int64(i),
		})
	}
	asset := func(i int, visible bool) string {
		name, owner := hex.EncodeToString(a.Assets[i].Name), ownerAddr.Hex()
		if visible {
			name, owner = string(a.Assets[i].Name), ownerAddr.Base58()
		}
		return fmt.Sprintf(`{"id":"%d","owner_address":"%s","name":"%s","total_supply":%d}`, 1000001+i, owner, name, big+int64(i))
	}
	list := func(idx ...int) string {
		var s []string
		for _, i := range idx {
			s = append(s, asset(i, false))
		}
		return `{"assetIssue":[` + strings.Join(s, ",") + `]}`
	}
	p4 := `{"proposal_id":4,"proposer_address":"` + toAddr.Hex() + `","create_time":40}`
	pBig := `{"proposal_id":9007199254740993,"proposer_address":"` + ownerAddr.Hex() + `","expiration_time":51}`
	wit := func(addr string) string {
		return `{"witnesses":[{"address":"` + addr + `","voteCount":9007199254740993,"url":"http://w","totalMissed":2}]}`
	}
	for _, c := range []struct{ method, url, body, want string }{
		{"GET", "/wallet/listnodes", "", `{"nodes":[{"address":{"host":"6162","port":18888}}]}`},
		{"GET", "/wallet/getchainparameters", "", `{"chainParameter":[{"key":"getCreateAccountFee","value":11},{"key":"getEnergyFee","value":9007199254740993},{"key":"getTransactionFee","value":1234}]}`},
		{"GET", "/wallet/getenergyprices", "", `{"prices":"0:9007199254740993"}`},
		{"GET", "/wallet/getbandwidthprices", "", `{"prices":"0:1234"}`},
		{"GET", "/wallet/listwitnesses", "", wit(witness.Hex())},
		{"GET", "/wallet/listwitnesses?visible=true", "", wit(witness.Base58())},
		{"GET", "/wallet/listproposals", "", `{"proposals":[` + p4 + `,` + pBig + `]}`},
		{"GET", "/wallet/getproposalbyid?id=4", "", p4},
		{"POST", "/wallet/getproposalbyid", `{"id":9007199254740993}`, pBig},
		{"GET", "/wallet/getproposalbyid?id=5", "", `{}`},
		{"GET", "/wallet/getassetissuebyid?value=1000002", "", asset(1, false)},
		{"POST", "/wallet/getassetissuebyid", `{"value":"1000003","visible":true}`, asset(2, true)},
		{"GET", "/wallet/getassetissuebyid?value=9", "", `{}`},
		{"GET", "/wallet/getassetissuebyname?value=" + hex.EncodeToString([]byte("ccc")), "", asset(2, false)},
		{"POST", "/wallet/getassetissuebyname", `{"value":"bbb","visible":true}`, asset(1, true)},
		{"GET", "/wallet/getassetissuebyname?visible=true&value=zzz", "", `{}`},
		{"GET", "/wallet/getassetissuelist", "", list(0, 1, 2, 3)},
		{"GET", "/wallet/getpaginatedassetissuelist?offset=1&limit=2", "", list(1, 2)},
		{"POST", "/wallet/getpaginatedassetissuelist", `{"offset":3,"limit":5}`, list(3)},
		{"GET", "/wallet/getpaginatedassetissuelist?offset=4&limit=1", "", `{}`},
		{"GET", "/wallet/getpaginatedassetissuelist?offset=9&limit=1", "", `{}`},
	} {
		wantJSON(t, h, c.method, c.url, c.body, c.want)
	}
	// GetNodeInfoServlet may print zero fields too; check the seeded ones.
	_, b, _ := do(t, h, "GET", "/wallet/getnodeinfo", "")
	info, _ := decodeNum(t, b).(map[string]any)
	for k, want := range map[string]any{"beginSyncNum": json.Number("9007199254740993"), "block": "head-id", "solidityBlock": "solid-id"} {
		if info[k] != want {
			t.Errorf("getnodeinfo %s=%v want %v (%s)", k, info[k], want, b)
		}
	}
	before := len(a.Calls())
	for _, u := range []string{"getproposalbyid", "getproposalbyid?id=x"} {
		wantError(t, h, "GET", "/wallet/"+u, "", "")
	}
	wantNoData(t, h, "/wallet/getassetissuebyid")
	wantNoData(t, h, "/wallet/getassetissuebyname")
	if got := a.Calls()[before:]; len(got) != 0 {
		t.Errorf("invalid input reached the backend: %v", got)
	}
	wantError(t, h, "GET", "/wallet/getpaginatedassetissuelist?offset=x&limit=1", "", "")
	wantError(t, h, "GET", "/wallet/getpaginatedassetissuelist?offset=1&limit=y", "", "")
}

// Every read maps backend failures the same way: a missing item prints {}, a
// domain error prints {"Error":...}, anything else is an opaque 500.
func TestReadsBackendErrors(t *testing.T) {
	a, h := chain(t)
	o := ownerAddr.Hex()
	id := blockID(t, a.Blocks[1])
	cases := []struct{ path, method string }{
		{"getnodeinfo", "NodeInfo"},
		{"listnodes", "ListNodes"},
		{"getchainparameters", "ChainParameters"},
		{"getenergyprices", "ChainParameters"},
		{"getbandwidthprices", "ChainParameters"},
		{"getnowblock", "NowBlock"},
		{"getblock", "NowBlock"},
		{"getblock?id_or_num=1", "BlockByNum"},
		{"getblock?id_or_num=" + id, "BlockByID"},
		{"getblockbynum?num=1", "BlockByNum"},
		{"getblockbyid?value=" + id, "BlockByID"},
		{"getblockbylimitnext?startNum=1&endNum=2", "BlocksByRange"},
		{"getblockbylatestnum?num=1", "NowBlock"},
		{"getblockbylatestnum?num=1", "BlocksByRange"},
		{"gettransactionbyid?value=" + solidTx.Hex(), "TransactionByID"},
		{"gettransactioninfobyid?value=" + solidTx.Hex(), "TransactionInfoByID"},
		{"gettransactioninfobyblocknum?num=1", "TransactionInfosByBlockNum"},
		{"getaccount?address=" + o, "GetAccount"},
		{"getaccountresource?address=" + o, "GetAccountResource"},
		{"getaccountnet?address=" + o, "GetAccountNet"},
		{"getdelegatedresourcev2?fromAddress=" + o + "&toAddress=" + o, "GetDelegatedResourceV2"},
		{"getdelegatedresourceaccountindexv2?value=" + o, "GetDelegatedResourceAccountIndexV2"},
		{"getcandelegatedmaxsize?owner_address=" + o, "GetCanDelegatedMaxSize"},
		{"getavailableunfreezecount?owner_address=" + o, "GetAvailableUnfreezeCount"},
		{"getcanwithdrawunfreezeamount?owner_address=" + o, "GetCanWithdrawUnfreezeAmount"},
		{"getcontract?value=" + o, "GetContract"},
		{"getcontractinfo?value=" + o, "GetContractInfo"},
		{"getassetissuebyid?value=1", "GetAssetIssueByID"},
		{"getassetissuebyname?value=61", "ListAssetIssues"},
		{"getassetissuelist", "ListAssetIssues"},
		{"getpaginatedassetissuelist?offset=0&limit=1", "ListAssetIssues"},
		{"listwitnesses", "ListWitnesses"},
		{"listproposals", "ListProposals"},
		{"getproposalbyid?id=1", "GetProposalByID"},
		{"getreward?address=" + o, "GetReward"},
		{"getbrokerage?address=" + o, "GetBrokerage"},
	}
	fail := func(method string, err error) {
		a.Update(func() {
			clear(a.Fail)
			a.Fail[method] = err
		})
	}
	opaque := func(u string) {
		t.Helper()
		code, b, m := do(t, h, "GET", u, "")
		if code != 500 || m["Error"] == nil || strings.Contains(string(b), "/private/detail") {
			t.Errorf("%s internal error: code=%d body=%s", u, code, b)
		}
	}
	upstream := backend.Errorf(backend.ErrUpstream, "upstream-boom")
	internal := errors.New("open /private/detail")
	for _, c := range cases {
		u := "/wallet/" + c.path
		fail(c.method, backend.Errorf(backend.ErrNotFound, "gone"))
		wantJSON(t, h, "GET", u, "", `{}`)
		fail(c.method, upstream)
		wantError(t, h, "GET", u, "", "upstream-boom")
		fail(c.method, internal)
		opaque(u)
	}
	// The solidity receipt lookup first checks the block is solid.
	fail("BlockByNum", upstream)
	wantError(t, h, "GET", "/walletsolidity/gettransactioninfobyblocknum?num=1", "", "upstream-boom")

	// Signature queries are not lookups: not-found stays an error.
	raw, err := proto.Marshal(transfer(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ name, method string }{
		{"getsignweight", "GetTransactionSignWeight"},
		{"getapprovedlist", "GetTransactionApprovedList"},
	} {
		u := "/wallet/" + c.name + "?value=" + hex.EncodeToString(raw)
		fail(c.method, backend.Errorf(backend.ErrNotFound, "no-account"))
		wantError(t, h, "GET", u, "", "no-account")
		fail(c.method, internal)
		opaque(u)
	}
}
