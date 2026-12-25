package trnhttp

// Routes mirroring java-tron servlets that the gRPC gateway already backs.

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/gateway/trngrpc"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// fullNodeOnly are the routes java-tron does not serve under /walletsolidity,
// besides the transaction builders (none of which it serves there).
var fullNodeOnly = map[string]bool{
	"listnodes":                  true,
	"getchainparameters":         true,
	"getsignweight":              true,
	"gettransactionsignweight":   true,
	"getapprovedlist":            true,
	"gettransactionapprovedlist": true,
	"getaccountresource":         true,
	"getaccountnet":              true,
	"getaccountbalance":          true,
	"getcontract":                true,
	"getcontractinfo":            true,
	"listproposals":              true,
	"getproposalbyid":            true,
	"getpaginatedproposallist":   true,
	"deploycontract":             true,
	"triggersmartcontract":       true,
	"broadcasttransaction":       true,
	"broadcasthex":               true,
	"validateaddress":            true,
	"getassetissuebyaccount":     true,
	"getmemofee":                 true,
	"gettransactionreceiptbyid":  true,
}

// pageLimitMax is java-tron's WITNESS_/PROPOSAL_COUNT_LIMIT_MAX.
const pageLimitMax = 1000

func (c *req) serveRoute(w http.ResponseWriter) bool {
	switch c.endpoint {
	case "getaccountbalance":
		c.accountBalance(w)
	case "validateaddress":
		c.validateAddress(w)
	case "gettransactioncountbyblocknum":
		c.txCountByBlockNum(w)
	case "getassetissuebyaccount":
		c.assetIssueByAccount(w)
	case "getassetissuelistbyname":
		c.assetIssueListByName(w)
	case "getpaginatednowwitnesslist":
		c.paginatedWitnesses(w)
	case "getpaginatedproposallist":
		c.paginatedProposals(w)
	case "getmemofee":
		v, err := trngrpc.MemoFeePrices(c.r.Context(), c.h.b)
		if err != nil {
			c.writeReadErr(w, err)
			break
		}
		c.marshalMsg(w, v)
	case "gettransactionreceiptbyid":
		c.transactionReceipt(w)
	default:
		return false
	}
	return true
}

// accountBalance is POST only, as in java-tron.
func (c *req) accountBalance(w http.ResponseWriter) {
	if c.r.Method != http.MethodPost {
		writePlain(w, http.StatusMethodNotAllowed, tronjson.ErrorJSON("method not allowed"))
		return
	}
	msg := &core.AccountBalanceRequest{}
	if len(strings.TrimSpace(string(c.body))) > 0 {
		if err := tronjson.UnmarshalMessage(c.body, msg, c.uopts()); err != nil {
			c.writeErr(w, invalidErr("%v", err))
			return
		}
	}
	v, err := trngrpc.AccountBalance(c.r.Context(), c.h.b, msg)
	if errors.Is(err, trngrpc.ErrHistoricalBalance) {
		writePlain(w, http.StatusOK, tronjson.ErrorJSON(err.Error()))
		return
	}
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.marshalMsg(w, v)
}

// validateAddress ignores visible: the input's length picks the format.
func (c *req) validateAddress(w http.ResponseWriter) {
	var input string
	var present bool
	if c.r.Method == http.MethodPost {
		// java-tron writes nothing when the body is not a JSON object.
		if c.fields == nil {
			writePlain(w, http.StatusOK, nil)
			return
		}
		if v := c.fields["address"]; v != nil {
			input, present = stringify(v), true
		}
	} else {
		q := c.r.URL.Query()
		input, present = q.Get("address"), q.Has("address")
	}
	ok, msg := false, "Invalid address"
	if present {
		ok, msg = checkAddress(input)
	}
	c.writeOK(w, []byte(fmt.Sprintf(`{"result":%t,"message":%q}`, ok, msg)))
}

// checkAddress is ValidateAddressServlet.validAddress.
func checkAddress(input string) (bool, string) {
	var raw []byte
	var err error
	var format string
	switch len(input) {
	case 2 * tron.AddressLen:
		format = "Hex string format"
		raw, err = decodeHexBytes(input)
	case 34:
		format = "Base58check format"
		var a tron.Address
		a, err = tron.ParseBase58(input)
		raw = a.Bytes()
	case 28:
		format = "Base64 format"
		raw, err = base64.StdEncoding.DecodeString(input)
	default:
		return false, "Length error"
	}
	if err != nil || len(raw) != tron.AddressLen || !bytes.HasPrefix(raw, []byte{tron.AddressPrefix}) {
		return false, "Invalid address"
	}
	return true, format
}

// txCountByBlockNum prints {"count":n}; a missing block counts 0, as in
// java-tron.
func (c *req) txCountByBlockNum(w http.ResponseWriter) {
	num, present, err := c.fieldInt64("num")
	if err == nil && !present && (c.r.Method == http.MethodGet || c.fields == nil) {
		err = invalidErr("missing parameter num")
	}
	if err != nil {
		c.writeErr(w, err)
		return
	}
	blk, err := c.h.b.BlockByNum(c.r.Context(), num, c.solid)
	if err != nil && !errors.Is(err, backend.ErrNotFound) {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, []byte(fmt.Sprintf(`{"count":%d}`, len(blk.GetTransactions()))))
}

func (c *req) assetIssueByAccount(w http.ResponseWriter) {
	addr, err := c.addrParam("address")
	if err != nil {
		c.writeErr(w, err)
		return
	}
	v, err := trngrpc.AssetIssuesByOwner(c.r.Context(), c.h.b, c.solid, addr)
	if err != nil {
		c.writeReadErr(w, err)
		return
	}
	c.marshalMsg(w, v)
}

// assetIssueListByName takes the plain name when visible, else its hex form.
func (c *req) assetIssueListByName(w http.ResponseWriter) {
	s, ok := c.fieldRaw("value")
	if !ok {
		c.writeErr(w, invalidErr("missing parameter value"))
		return
	}
	name := []byte(s)
	if !c.visible {
		var err error
		if name, err = decodeHexBytes(s); err != nil {
			c.writeErr(w, invalidErr("invalid value: %v", err))
			return
		}
	}
	v, err := trngrpc.AssetIssuesByName(c.r.Context(), c.h.b, c.solid, name)
	if err != nil {
		c.writeReadErr(w, err)
		return
	}
	c.marshalMsg(w, v)
}

// pageParams reads offset and limit: required on GET, zero by default in a
// JSON object POST. ok is false when the response has already been written, including
// java-tron's {} for a negative offset or a non-positive limit.
func (c *req) pageParams(w http.ResponseWriter) (offset, limit int64, ok bool) {
	for _, f := range []struct {
		name string
		dst  *int64
	}{{"offset", &offset}, {"limit", &limit}} {
		n, present, err := c.fieldInt64(f.name)
		if err == nil && !present && (c.r.Method == http.MethodGet || c.fields == nil) {
			err = invalidErr("missing parameter %s", f.name)
		}
		if err != nil {
			c.writeErr(w, err)
			return 0, 0, false
		}
		*f.dst = n
	}
	if offset < 0 || limit <= 0 {
		c.writeOK(w, []byte("{}"))
		return 0, 0, false
	}
	return offset, min(limit, pageLimitMax), true
}

func (c *req) paginatedWitnesses(w http.ResponseWriter) {
	offset, limit, ok := c.pageParams(w)
	if !ok {
		return
	}
	v, err := c.h.b.ListWitnesses(c.r.Context(), c.solid)
	if err != nil {
		c.writeReadErr(w, err)
		return
	}
	c.marshalMsg(w, &api.WitnessList{Witnesses: paginate(v, offset, limit)})
}

func (c *req) paginatedProposals(w http.ResponseWriter) {
	offset, limit, ok := c.pageParams(w)
	if !ok {
		return
	}
	v, err := c.h.b.ListProposals(c.r.Context())
	if err != nil {
		c.writeReadErr(w, err)
		return
	}
	c.marshalMsg(w, &api.ProposalList{Proposals: paginate(v, offset, limit)})
}

func (c *req) transactionReceipt(w http.ResponseWriter) {
	id, err := c.txIDParam("value")
	if err != nil {
		c.writeErr(w, err)
		return
	}
	info, err := c.h.b.TransactionInfoByID(c.r.Context(), id, false)
	if err != nil {
		c.writeReadErr(w, err)
		return
	}
	out, err := tronjson.MarshalTransactionReceipt(info, c.mopts())
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, out)
}
