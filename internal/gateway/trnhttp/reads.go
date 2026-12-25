package trnhttp

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// marshalMsg prints msg with MarshalMessage, or {} on marshal failure via 500.
func (c *req) marshalMsg(w http.ResponseWriter, msg proto.Message) {
	b, err := tronjson.MarshalMessage(msg, c.mopts())
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, b)
}

func (c *req) dispatch(w http.ResponseWriter) {
	ctx := c.r.Context()
	b := c.h.b
	if _, builder := builderEndpoints[c.endpoint]; c.solid && (builder || fullNodeOnly[c.endpoint]) {
		c.unknownEndpoint(w)
		return
	}
	switch c.endpoint {
	// --- node & chain -------------------------------------------------
	case "getnodeinfo":
		v, err := b.NodeInfo(ctx)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, v)

	case "listnodes":
		v, err := b.ListNodes(ctx)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, &api.NodeList{Nodes: v})

	case "getchainparameters":
		v, err := b.ChainParameters(ctx)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, &core.ChainParameters{ChainParameter: v})

	case "getenergyprices":
		c.price(w, backend.EnergyPrice, []string{"getEnergyFee", "EnergyFee"}, 420)

	case "getbandwidthprices":
		c.price(w, backend.BandwidthPrice, []string{"getBandwidthFee", "BandwidthFee", "getTransactionFee"}, 1000)

	case "getnowblock":
		blk, err := b.NowBlock(ctx, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalBlock(w, blk)

	case "getblock":
		c.getBlock(w)

	case "getblockbynum":
		num, err := c.int64Param("num")
		if err != nil {
			// java GET without num reads 0; keep that instead of erroring.
			num = 0
			if _, present := c.fieldRaw("num"); present {
				c.writeErr(w, err)
				return
			}
		}
		blk, err := b.BlockByNum(ctx, num, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalBlock(w, blk)

	case "getblockbyid":
		id, err := c.blockIDParam("value", "id")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		if c.solid {
			above, err := c.aboveSolid(id)
			if err != nil {
				c.writeReadErr(w, err)
				return
			}
			if above {
				c.writeOK(w, []byte("{}"))
				return
			}
		}
		blk, err := b.BlockByID(ctx, id)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalBlock(w, blk)

	case "getblockbylimitnext":
		c.blockByLimitNext(w)

	case "getblockbylatestnum":
		c.blockByLatestNum(w)

	// --- transactions ---------------------------------------------------
	case "gettransactionbyid":
		id, err := c.txIDParam("value")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		tx, err := b.TransactionByID(ctx, id, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		out, err := tronjson.MarshalTransaction(tx, c.mopts())
		if err != nil {
			c.writeErr(w, err)
			return
		}
		c.writeOK(w, out)

	case "gettransactioninfobyid":
		id, err := c.txIDParam("value")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		info, err := b.TransactionInfoByID(ctx, id, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		out, err := tronjson.MarshalTransactionInfo(info, c.mopts())
		if err != nil {
			c.writeErr(w, err)
			return
		}
		c.writeOK(w, out)

	case "gettransactioninfobyblocknum":
		num, err := c.int64Param("num")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		if c.solid {
			if _, err := b.BlockByNum(ctx, num, true); err != nil {
				c.writeReadErr(w, err)
				return
			}
		}
		infos, err := b.TransactionInfosByBlockNum(ctx, num, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		out, err := tronjson.MarshalTransactionInfoList(&api.TransactionInfoList{TransactionInfo: infos}, c.mopts())
		if err != nil {
			c.writeErr(w, err)
			return
		}
		c.writeOK(w, out)

	case "gettransactionsignweight", "getsignweight":
		tx, err := c.requestTx()
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetTransactionSignWeight(ctx, tx)
		if err != nil {
			c.writeErr(w, err)
			return
		}
		out, err := tronjson.MarshalTransactionSignWeight(v, c.mopts())
		if err != nil {
			c.writeErr(w, err)
			return
		}
		c.writeOK(w, out)

	case "gettransactionapprovedlist", "getapprovedlist":
		tx, err := c.requestTx()
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetTransactionApprovedList(ctx, tx)
		if err != nil {
			c.writeErr(w, err)
			return
		}
		out, err := tronjson.MarshalTransactionApprovedList(v, c.mopts())
		if err != nil {
			c.writeErr(w, err)
			return
		}
		c.writeOK(w, out)

	// --- accounts & resources -------------------------------------------
	case "getaccount":
		addr, err := c.addrParam("address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetAccount(ctx, addr, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		out, err := tronjson.MarshalAccount(v, c.mopts())
		if err != nil {
			c.writeErr(w, err)
			return
		}
		c.writeOK(w, out)

	case "getaccountbyid":
		c.accountByID(w)

	case "getaccountresource":
		addr, err := c.addrParam("address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetAccountResource(ctx, addr)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, v)

	case "getaccountnet":
		addr, err := c.addrParam("address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetAccountNet(ctx, addr)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, v)

	case "getdelegatedresourcev2":
		from, err := c.addrParam("fromAddress", "from_address", "from")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		to, err := c.addrParam("toAddress", "to_address", "to")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetDelegatedResourceV2(ctx, from, to, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, v)

	case "getdelegatedresourceaccountindexv2":
		addr, err := c.addrParam("value", "address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetDelegatedResourceAccountIndexV2(ctx, addr, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, v)

	case "getcandelegatedmaxsize":
		addr, err := c.addrParam("owner_address", "ownerAddress", "address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		typ, _, terr := c.fieldInt64("type")
		if terr != nil {
			c.writeErr(w, terr)
			return
		}
		v, err := b.GetCanDelegatedMaxSize(ctx, addr, int32(typ), c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, &api.CanDelegatedMaxSizeResponseMessage{MaxSize: v})

	case "getavailableunfreezecount":
		addr, err := c.addrParam("owner_address", "ownerAddress", "address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetAvailableUnfreezeCount(ctx, addr, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, &api.GetAvailableUnfreezeCountResponseMessage{Count: v})

	case "getcanwithdrawunfreezeamount":
		addr, err := c.addrParam("owner_address", "ownerAddress", "address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		ts, _, terr := c.fieldInt64("timestamp")
		if terr != nil {
			c.writeErr(w, terr)
			return
		}
		v, err := b.GetCanWithdrawUnfreezeAmount(ctx, addr, ts, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, &api.CanWithdrawUnfreezeAmountResponseMessage{Amount: v})

	case "getcontract":
		addr, err := c.addrParam("value", "address", "contract_address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetContract(ctx, addr)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, v)

	case "getcontractinfo":
		addr, err := c.addrParam("value", "address", "contract_address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetContractInfo(ctx, addr)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, v)

	case "getassetissuebyid":
		s, ok := c.fieldRaw("value", "id_or_num", "id")
		if !ok {
			c.writeErr(w, invalidErr("missing parameter value"))
			return
		}
		v, err := b.GetAssetIssueByID(ctx, strings.TrimSpace(s), c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, v)

	case "getassetissuebyname":
		s, ok := c.fieldRaw("value", "name")
		if !ok {
			c.writeErr(w, invalidErr("missing parameter value"))
			return
		}
		assets, err := b.ListAssetIssues(ctx, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		// visible=false callers hex-encode the name bytes (java servlet), so
		// match either the plain name or its hex form.
		hexName := ""
		if decoded, derr := decodeHexBytes(s); derr == nil {
			hexName = string(decoded)
		}
		for _, a := range assets {
			if string(a.GetName()) == s || (hexName != "" && string(a.GetName()) == hexName) {
				c.marshalMsg(w, a)
				return
			}
		}
		c.writeOK(w, []byte("{}"))

	case "getassetissuelist":
		assets, err := b.ListAssetIssues(ctx, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, &api.AssetIssueList{AssetIssue: assets})

	case "getpaginatedassetissuelist":
		assets, err := b.ListAssetIssues(ctx, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		offset, _, oerr := c.fieldInt64("offset")
		if oerr != nil {
			c.writeErr(w, oerr)
			return
		}
		limit, _, lerr := c.fieldInt64("limit")
		if lerr != nil {
			c.writeErr(w, lerr)
			return
		}
		page := paginate(assets, offset, limit)
		c.marshalMsg(w, &api.AssetIssueList{AssetIssue: page})

	case "listwitnesses":
		v, err := b.ListWitnesses(ctx, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, &api.WitnessList{Witnesses: v})

	case "listproposals":
		v, err := b.ListProposals(ctx)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, &api.ProposalList{Proposals: v})

	case "getproposalbyid":
		id, err := c.int64Param("value", "id")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetProposalByID(ctx, id)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, v)

	case "getreward":
		addr, err := c.addrParam("address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetReward(ctx, addr, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.writeOK(w, []byte(fmt.Sprintf(`{"reward":%d}`, v)))

	case "getbrokerage":
		addr, err := c.addrParam("address")
		if err != nil {
			c.writeErr(w, err)
			return
		}
		v, err := b.GetBrokerage(ctx, addr, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.writeOK(w, []byte(fmt.Sprintf(`{"brokerage":%d}`, v)))

	default:
		if c.serveBuilder(w) {
			return
		}
		if c.serveSpecial(w) {
			return
		}
		if c.serveRoute(w) {
			return
		}
		c.unknownEndpoint(w)
	}
}

func (c *req) unknownEndpoint(w http.ResponseWriter) {
	writePlain(w, http.StatusNotFound, tronjson.ErrorJSON("unknown endpoint: "+c.endpoint))
}

func (c *req) marshalBlock(w http.ResponseWriter, blk *core.Block) {
	out, err := tronjson.MarshalBlock(blk, c.mopts())
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, out)
}

func (c *req) marshalBlockList(w http.ResponseWriter, blocks []*core.Block) {
	if len(blocks) == 0 {
		c.writeOK(w, []byte("{}"))
		return
	}
	out, err := tronjson.MarshalBlockList(&api.BlockList{Block: blocks}, c.mopts())
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, out)
}

// price answers the solidity routes with the backend's price history. The
// /wallet routes report the current chain parameter, or def when it is unset,
// as a one-entry "0:<fee>" history.
func (c *req) price(w http.ResponseWriter, kind backend.PriceKind, keys []string, def int64) {
	if c.solid {
		v, err := c.h.b.PriceHistory(c.r.Context(), kind, true)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalMsg(w, &api.PricesResponseMessage{Prices: v})
		return
	}
	params, err := c.h.b.ChainParameters(c.r.Context())
	if err != nil {
		c.writeReadErr(w, err)
		return
	}
	fee := def
	for _, k := range keys {
		found := false
		for _, p := range params {
			if p.GetKey() == k {
				fee = p.GetValue()
				found = true
				break
			}
		}
		if found {
			break
		}
	}
	c.marshalMsg(w, &api.PricesResponseMessage{Prices: fmt.Sprintf("0:%d", fee)})
}

// blockDetail reports the java-tron BlockReq.detail flag for /wallet/getblock:
// false/omitted (the default) strips transactions (Wallet.getBlock clears
// them unless detail=true).
func (c *req) blockDetail() bool {
	s, ok := c.fieldRaw("detail")
	if !ok {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "1":
		return true
	}
	return false
}

// marshalBlockDetail marshals a /wallet/getblock answer, stripping
// transactions unless detail=true. The block is cloned first: backend
// blocks may be shared (follower mode) and must not be mutated.
func (c *req) marshalBlockDetail(w http.ResponseWriter, blk *core.Block) {
	if !c.blockDetail() && blk != nil && len(blk.GetTransactions()) > 0 {
		if cp, ok := proto.Clone(blk).(*core.Block); ok {
			cp.Transactions = nil
			blk = cp
		}
	}
	c.marshalBlock(w, blk)
}

func (c *req) getBlock(w http.ResponseWriter) {
	ctx := c.r.Context()
	s, ok := c.fieldRaw("id_or_num", "idOrNum")
	if !ok || strings.TrimSpace(s) == "" {
		blk, err := c.h.b.NowBlock(ctx, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalBlockDetail(w, blk)
		return
	}
	s = strings.TrimSpace(s)
	// Integer => by number (java WalletUtil.isLong), else 64-hex => by id.
	if n, err := parseInt64Str(s); err == nil && isDecimal(s) {
		blk, err := c.h.b.BlockByNum(ctx, n, c.solid)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		c.marshalBlockDetail(w, blk)
		return
	}
	id, err := tron.ParseBlockIDHex(s)
	if err != nil {
		c.writeErr(w, invalidErr("id must be legal block hash"))
		return
	}
	if c.solid {
		above, err := c.aboveSolid(id)
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		// java-tron Wallet.getBlock rejects such a hash rather than missing.
		if above {
			c.writeErr(w, invalidErr("id must be legal block hash"))
			return
		}
	}
	blk, err := c.h.b.BlockByID(ctx, id)
	if err != nil {
		c.writeReadErr(w, err)
		return
	}
	c.marshalBlockDetail(w, blk)
}

// solidHeight is the height of the newest solidified block.
func (c *req) solidHeight() (int64, error) {
	blk, err := c.h.b.NowBlock(c.r.Context(), true)
	if err != nil {
		return 0, err
	}
	return blk.GetBlockHeader().GetRawData().GetNumber(), nil
}

// aboveSolid reports whether the height embedded in id is past the solidified
// head. BlockByID has no solid view, so solid reads check this first.
func (c *req) aboveSolid(id tron.BlockID) (bool, error) {
	solid, err := c.solidHeight()
	if err != nil {
		return false, err
	}
	return id.Height() > uint64(solid), nil
}

func isDecimal(s string) bool {
	if s == "" {
		return false
	}
	for i, ch := range s {
		if ch >= '0' && ch <= '9' {
			continue
		}
		if i == 0 && (ch == '-' || ch == '+') {
			continue
		}
		return false
	}
	return true
}

func (c *req) blockByLimitNext(w http.ResponseWriter) {
	start, _, serr := c.fieldInt64("startNum")
	end, _, eerr := c.fieldInt64("endNum")
	if serr != nil || eerr != nil {
		c.writeErr(w, serrOr(serr, eerr))
		return
	}
	// java servlet: out-of-range limits print {} rather than an error.
	if end <= start || start < 0 || end-start > backend.MaxBlockRange {
		c.writeOK(w, []byte("{}"))
		return
	}
	// The range is cut before the read, so an upstream is never asked for
	// unsolidified heights.
	if c.solid {
		solid, err := c.solidHeight()
		if err != nil {
			c.writeReadErr(w, err)
			return
		}
		if start > solid {
			c.writeOK(w, []byte("{}"))
			return
		}
		end = min(end, solid+1)
	}
	blocks, err := c.h.b.BlocksByRange(c.r.Context(), start, end)
	if err != nil {
		if errors.Is(err, backend.ErrInvalidArgument) {
			c.writeOK(w, []byte("{}"))
			return
		}
		c.writeReadErr(w, err)
		return
	}
	c.marshalBlockList(w, blocks)
}

func (c *req) blockByLatestNum(w http.ResponseWriter) {
	num, _, err := c.fieldInt64("num")
	if err != nil {
		c.writeErr(w, err)
		return
	}
	// GetBlockByLatestNumServlet: 0 < num < 100.
	if num <= 0 || num >= backend.MaxBlockRange {
		c.writeOK(w, []byte("{}"))
		return
	}
	headBlk, err := c.h.b.NowBlock(c.r.Context(), c.solid)
	if err != nil {
		c.writeReadErr(w, err)
		return
	}
	head := headBlk.GetBlockHeader().GetRawData().GetNumber()
	start := head - num + 1
	if start < 0 {
		start = 0
	}
	blocks, err := c.h.b.BlocksByRange(c.r.Context(), start, head+1)
	if err != nil {
		if errors.Is(err, backend.ErrInvalidArgument) {
			c.writeOK(w, []byte("{}"))
			return
		}
		c.writeReadErr(w, err)
		return
	}
	c.marshalBlockList(w, blocks)
}

func serrOr(a, b error) error {
	if a != nil {
		return a
	}
	return b
}

func paginate[T any](in []T, offset, limit int64) []T {
	if offset < 0 {
		offset = 0
	}
	if offset >= int64(len(in)) {
		return nil
	}
	out := in[offset:]
	if limit > 0 && limit < int64(len(out)) {
		out = out[:limit]
	}
	return out
}

// requestTx parses a transaction from a POST body (packed JSON), falling back
// to a GET ?value=<hex proto> parameter.
func (c *req) requestTx() (*core.Transaction, error) {
	body := strings.TrimSpace(string(c.body))
	if body != "" && strings.Contains(body, "raw_data") {
		tx, err := tronjson.UnmarshalTransaction(c.body, c.uopts())
		if err != nil {
			return nil, invalidErr("%v", err)
		}
		return tx, nil
	}
	if v, ok := c.fieldRaw("value"); ok {
		raw, err := decodeHexBytes(strings.TrimSpace(v))
		if err != nil {
			return nil, invalidErr("invalid hex transaction: %v", err)
		}
		tx := &core.Transaction{}
		if err := proto.Unmarshal(raw, tx); err != nil {
			return nil, invalidErr("invalid transaction encoding: %v", err)
		}
		return tx, nil
	}
	if body != "" {
		tx, err := tronjson.UnmarshalTransaction(c.body, c.uopts())
		if err != nil {
			return nil, invalidErr("%v", err)
		}
		return tx, nil
	}
	return nil, invalidErr("missing transaction")
}

func (c *req) uopts() tronjson.UnmarshalOptions {
	return tronjson.UnmarshalOptions{Visible: c.visible, MaxBytes: int(c.h.maxBody)}
}
