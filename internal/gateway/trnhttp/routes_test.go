package trnhttp

import (
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// expect runs one request and checks the status and exact body.
func expect(t *testing.T, h http.Handler, method, url, body string, wantCode int, want string) {
	t.Helper()
	code, b, _ := do(t, h, method, url, body)
	if code != wantCode || string(b) != want {
		t.Errorf("%s %s %s: code=%d body=%s, want %d %s", method, url, body, code, b, wantCode, want)
	}
}

// contains runs one request expecting 200 and every substring in the body.
func contains(t *testing.T, h http.Handler, method, url, body string, want ...string) string {
	t.Helper()
	code, b, _ := do(t, h, method, url, body)
	for _, s := range want {
		if code != 200 || !strings.Contains(string(b), s) {
			t.Errorf("%s %s %s: code=%d body=%s, want %q", method, url, body, code, b, s)
		}
	}
	return string(b)
}

const (
	noSuchEndpoint = `{"Error":"unknown endpoint: `
	zeroTxID       = "0000000000000000000000000000000000000000000000000000000000000000"
)

func fullOnly(t *testing.T, h http.Handler, name string) {
	t.Helper()
	expect(t, h, "GET", "/walletsolidity/"+name, "", 404, noSuchEndpoint+name+`"}`)
}

func TestGetAccountBalance(t *testing.T) {
	fake, h := setup(t)
	const url = "/wallet/getaccountbalance"
	req := func(addr string, visible bool, extra string) string {
		return `{"account_identifier":{"address":"` + addr + `"}` + extra + `,"visible":` + strconv.FormatBool(visible) + `}`
	}
	contains(t, h, "POST", url, req(ownerAddr.Hex(), false, ""), `"balance":1000`, `"block_identifier":{`)
	contains(t, h, "POST", url, req(ownerAddr.Base58(), true, ""), `"balance":1000`)
	// Unknown account: head identifier and a zero balance, as over gRPC.
	contains(t, h, "POST", url, req(otherAddr.Hex(), false, ""), `"balance":0`, `"block_identifier":{`)
	head, err := fake.NowBlock(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	historical := `,"block_identifier":{"number":` + strconv.FormatInt(head.GetBlockHeader().GetRawData().GetNumber()+5, 10) + `}`
	expect(t, h, "POST", url, req(ownerAddr.Hex(), false, historical), 200,
		`{"Error":"historical account balance at non-head block is not available"}`)
	mismatch := `,"block_identifier":{"number":` + strconv.FormatInt(head.GetBlockHeader().GetRawData().GetNumber(), 10) +
		`,"hash":"` + zeroTxID + `"}`
	contains(t, h, "POST", url, req(ownerAddr.Hex(), false, mismatch), `"Error":`, "number and hash do not match")
	contains(t, h, "POST", url, `{}`, `"Error":`)
	expect(t, h, "GET", url, "", 405, `{"Error":"method not allowed"}`)
	fullOnly(t, h, "getaccountbalance")
}

func TestValidateAddress(t *testing.T) {
	_, h := setup(t)
	const url = "/wallet/validateaddress"
	ok := func(format string) string { return `{"result":true,"message":"` + format + `"}` }
	const invalid = `{"result":false,"message":"Invalid address"}`
	for _, visible := range []string{"false", "true"} {
		q := url + "?visible=" + visible + "&address="
		expect(t, h, "GET", q+ownerAddr.Hex(), "", 200, ok("Hex string format"))
		expect(t, h, "GET", q+ownerAddr.Base58(), "", 200, ok("Base58check format"))
	}
	expect(t, h, "POST", url, `{"address":"`+base64.StdEncoding.EncodeToString(ownerAddr.Bytes())+`"}`, 200, ok("Base64 format"))
	expect(t, h, "GET", url+"?address=0x"+strings.Repeat("11", 20), "", 200, invalid)
	expect(t, h, "GET", url+"?address=42"+strings.Repeat("11", 20), "", 200, invalid)
	expect(t, h, "GET", url+"?address=abc", "", 200, `{"result":false,"message":"Length error"}`)
	expect(t, h, "GET", url, "", 200, invalid)
	expect(t, h, "POST", url, `{}`, 200, invalid)
	expect(t, h, "POST", url, `nope`, 200, "")
	fullOnly(t, h, "validateaddress")
}

func TestGetTransactionCountByBlockNum(t *testing.T) {
	fake, h := setup(t)
	head, err := fake.NowBlock(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	num := head.GetBlockHeader().GetRawData().GetNumber()
	for _, b := range fake.Blocks {
		if b.GetBlockHeader().GetRawData().GetNumber() == num {
			b.Transactions = []*core.Transaction{{}, {}}
		}
	}
	n := strconv.FormatInt(num, 10)
	for _, p := range []string{"/wallet/", "/walletsolidity/"} {
		url := p + "gettransactioncountbyblocknum"
		expect(t, h, "GET", url+"?num=999999", "", 200, `{"count":0}`)
		expect(t, h, "POST", url, `{"num":999999}`, 200, `{"count":0}`)
		contains(t, h, "GET", url, "", `"Error":`)
		contains(t, h, "POST", url, `nope`, `"Error":`)
	}
	expect(t, h, "GET", "/wallet/gettransactioncountbyblocknum?num="+n, "", 200, `{"count":2}`)
}

func TestGetAssetIssueByAccount(t *testing.T) {
	fake, h := setup(t)
	fake.Assets = []*core.AssetIssueContract{{Id: "1000001", OwnerAddress: ownerAddr.Bytes(), Name: []byte("tok")}}
	const url = "/wallet/getassetissuebyaccount"
	contains(t, h, "GET", url+"?address="+ownerAddr.Hex(), "", `"assetIssue":[`, `"owner_address":"`+ownerAddr.Hex()+`"`)
	contains(t, h, "GET", url+"?visible=true&address="+ownerAddr.Base58(), "", `"owner_address":"`+ownerAddr.Base58()+`"`)
	contains(t, h, "POST", url, `{"address":"`+ownerAddr.Base58()+`","visible":true}`, `"name":"tok"`)
	expect(t, h, "GET", url+"?address="+otherAddr.Hex(), "", 200, `{}`)
	contains(t, h, "GET", url, "", `"Error":`)
	fullOnly(t, h, "getassetissuebyaccount")
}

func TestGetAssetIssueListByName(t *testing.T) {
	fake, h := setup(t)
	fake.Assets = []*core.AssetIssueContract{
		{Id: "1000001", OwnerAddress: ownerAddr.Bytes(), Name: []byte("tok")},
		{Id: "1000002", OwnerAddress: toAddr.Bytes(), Name: []byte("tok")},
		{Id: "1000003", OwnerAddress: toAddr.Bytes(), Name: []byte("other")},
	}
	hexName := hex.EncodeToString([]byte("tok"))
	for _, p := range []string{"/wallet/", "/walletsolidity/"} {
		url := p + "getassetissuelistbyname"
		b := contains(t, h, "GET", url+"?value="+hexName, "", `"id":"1000001"`, `"id":"1000002"`)
		if strings.Contains(b, "1000003") {
			t.Errorf("unexpected asset: %s", b)
		}
		contains(t, h, "GET", url+"?visible=true&value=tok", "", `"name":"tok"`, ownerAddr.Base58())
		contains(t, h, "POST", url, `{"value":"tok","visible":true}`, `"id":"1000002"`)
		expect(t, h, "GET", url+"?visible=true&value=nope", "", 200, `{}`)
		// visible=false takes hex only.
		contains(t, h, "GET", url+"?value=tok", "", `"Error":`)
	}
}

func TestGetPaginatedNowWitnessList(t *testing.T) {
	fake, h := setup(t)
	fake.Witnesses = []*core.Witness{{Address: ownerAddr.Bytes()}, {Address: toAddr.Bytes()}}
	for _, p := range []string{"/wallet/", "/walletsolidity/"} {
		url := p + "getpaginatednowwitnesslist"
		b := contains(t, h, "GET", url+"?offset=1&limit=5", "", toAddr.Hex())
		if strings.Contains(b, ownerAddr.Hex()) {
			t.Errorf("offset ignored: %s", b)
		}
		contains(t, h, "GET", url+"?visible=true&offset=0&limit=1", "", ownerAddr.Base58())
		contains(t, h, "POST", url, `{"offset":0,"limit":1,"visible":true}`, ownerAddr.Base58())
		for _, q := range []string{"?offset=9&limit=1", "?offset=0&limit=0", "?offset=-1&limit=1"} {
			expect(t, h, "GET", url+q, "", 200, `{}`)
		}
		expect(t, h, "POST", url, `{}`, 200, `{}`)
		contains(t, h, "POST", url, `nope`, `"Error":`)
		contains(t, h, "GET", url+"?limit=1", "", `"Error":`)
	}
}

func TestGetPaginatedProposalList(t *testing.T) {
	fake, h := setup(t)
	fake.Proposals = []*core.Proposal{
		{ProposalId: 1, ProposerAddress: ownerAddr.Bytes()},
		{ProposalId: 2, ProposerAddress: toAddr.Bytes()},
	}
	const url = "/wallet/getpaginatedproposallist"
	contains(t, h, "GET", url+"?offset=1&limit=5", "", `"proposal_id":2`, toAddr.Hex())
	contains(t, h, "POST", url, `{"offset":0,"limit":1,"visible":true}`, `"proposal_id":1`, ownerAddr.Base58())
	for _, q := range []string{"?offset=9&limit=1", "?offset=0&limit=0", "?offset=-1&limit=1"} {
		expect(t, h, "GET", url+q, "", 200, `{}`)
	}
	fullOnly(t, h, "getpaginatedproposallist")
}

func TestGetMemoFee(t *testing.T) {
	fake, h := setup(t)
	expect(t, h, "GET", "/wallet/getmemofee", "", 200, `{}`)
	fake.Params = []*core.ChainParameters_ChainParameter{{Key: "getMemoFee", Value: 1000000}}
	for _, method := range []string{"GET", "POST"} {
		contains(t, h, method, "/wallet/getmemofee", "", `"prices":"`, `:1000000"`)
	}
	fullOnly(t, h, "getmemofee")
}

func TestGetTransactionReceiptByID(t *testing.T) {
	fake, h := setup(t)
	id := tron.TxID{1}
	fake.Infos[id] = &core.TransactionInfo{
		Id: id[:], Fee: 7, ContractAddress: ownerAddr.Bytes(),
		Receipt: &core.ResourceReceipt{NetUsage: 268},
	}
	const url = "/wallet/gettransactionreceiptbyid"
	idHex := hex.EncodeToString(id[:])
	const want = `{"Receipt":{"net_usage":268}}`
	expect(t, h, "GET", url+"?value="+idHex, "", 200, want)
	expect(t, h, "GET", url+"?visible=true&value="+idHex, "", 200, want)
	expect(t, h, "POST", url, `{"value":"`+idHex+`","visible":true}`, 200, want)
	expect(t, h, "GET", url+"?value="+zeroTxID, "", 200, `{}`)
	contains(t, h, "GET", url, "", `"Error":`)
	fullOnly(t, h, "gettransactionreceiptbyid")
}
