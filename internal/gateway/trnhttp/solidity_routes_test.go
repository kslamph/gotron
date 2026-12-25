package trnhttp

import (
	"net/http"
	"strings"
	"testing"
)

// The lists follow the surfaces java-tron declares on each HTTP servlet.
func TestSoliditySurface(t *testing.T) {
	_, h := setup(t)
	blocked := []string{
		"listnodes", "getchainparameters",
		"getsignweight", "gettransactionsignweight",
		"getapprovedlist", "gettransactionapprovedlist",
		"getaccountresource", "getaccountnet", "getaccountbalance",
		"getcontract", "getcontractinfo",
		"listproposals", "getproposalbyid", "getpaginatedproposallist",
		"deploycontract", "triggersmartcontract", "broadcasttransaction", "broadcasthex",
		"validateaddress", "getassetissuebyaccount", "getmemofee", "gettransactionreceiptbyid",
	}
	for name := range builderEndpoints {
		blocked = append(blocked, name)
	}
	for _, name := range blocked {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			expect(t, h, method, "/walletsolidity/"+name, "", 404, noSuchEndpoint+name+`"}`)
		}
		// Still a route on the full node.
		if _, b, _ := do(t, h, http.MethodPost, "/wallet/"+name, "{}"); strings.HasPrefix(string(b), noSuchEndpoint) {
			t.Errorf("/wallet/%s: %s", name, b)
		}
	}
	for _, name := range []string{
		"estimateenergy", "triggerconstantcontract", "getnodeinfo", "getenergyprices", "getbandwidthprices",
		"getnowblock", "getblock", "getblockbynum", "getblockbyid", "getblockbylimitnext", "getblockbylatestnum",
		"gettransactionbyid", "gettransactioninfobyid", "gettransactioninfobyblocknum", "gettransactioncountbyblocknum",
		"getaccount", "getaccountbyid", "getdelegatedresourcev2", "getdelegatedresourceaccountindexv2",
		"getcandelegatedmaxsize", "getavailableunfreezecount", "getcanwithdrawunfreezeamount",
		"getassetissuebyid", "getassetissuebyname", "getassetissuelist", "getassetissuelistbyname",
		"getpaginatedassetissuelist", "listwitnesses", "getpaginatednowwitnesslist", "getreward", "getbrokerage",
	} {
		if _, b, _ := do(t, h, http.MethodPost, "/walletsolidity/"+name, "{}"); strings.HasPrefix(string(b), noSuchEndpoint) {
			t.Errorf("/walletsolidity/%s: %s", name, b)
		}
	}
}

// GetBlockByLatestNumServlet answers {} unless 0 < num < 100.
func TestBlockByLatestNumLimit(t *testing.T) {
	_, h := chain(t)
	for _, p := range []string{"/wallet/", "/walletsolidity/"} {
		url := p + "getblockbylatestnum"
		contains(t, h, "GET", url+"?num=99", "", `"block":[`)
		expect(t, h, "GET", url+"?num=100", "", 200, `{}`)
		expect(t, h, "POST", url, `{"num":100}`, 200, `{}`)
	}
}
