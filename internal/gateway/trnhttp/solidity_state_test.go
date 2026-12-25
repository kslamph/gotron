package trnhttp

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/gateway/trngrpc"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// stateConn answers every state read with marker in one of its fields.
type stateConn struct {
	grpc.ClientConnInterface
	marker int64
	mu     sync.Mutex
	calls  []string
}

func (c *stateConn) Invoke(_ context.Context, method string, _, reply any, _ ...grpc.CallOption) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, method)
	n := c.marker
	asset := &core.AssetIssueContract{Id: "1000001", Name: []byte("T"), TotalSupply: n}
	var m proto.Message
	switch method[strings.LastIndex(method, "/")+1:] {
	case "ListWitnesses":
		m = &api.WitnessList{Witnesses: []*core.Witness{{Address: ownerAddr.Bytes(), VoteCount: n}}}
	case "GetAssetIssueList":
		m = &api.AssetIssueList{AssetIssue: []*core.AssetIssueContract{asset}}
	case "GetAssetIssueById":
		m = asset
	case "GetDelegatedResourceV2":
		m = &api.DelegatedResourceList{DelegatedResource: []*core.DelegatedResource{{FrozenBalanceForEnergy: n}}}
	case "GetDelegatedResourceAccountIndexV2":
		m = &core.DelegatedResourceAccountIndex{Account: ownerAddr.Bytes(), Timestamp: n}
	case "GetCanDelegatedMaxSize":
		m = &api.CanDelegatedMaxSizeResponseMessage{MaxSize: n}
	case "GetAvailableUnfreezeCount":
		m = &api.GetAvailableUnfreezeCountResponseMessage{Count: n}
	case "GetCanWithdrawUnfreezeAmount":
		m = &api.CanWithdrawUnfreezeAmountResponseMessage{Amount: n}
	case "GetRewardInfo", "GetBrokerageInfo":
		m = &api.NumberMessage{Num: n}
	case "GetBlockByNum":
		m = &core.Block{
			BlockHeader:  &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: n}},
			Transactions: []*core.Transaction{{RawData: &core.TransactionRaw{Timestamp: n}}},
		}
	case "GetTransactionInfoByBlockNum":
		m = &api.TransactionInfoList{TransactionInfo: []*core.TransactionInfo{{BlockNumber: n}}}
	default:
		return fmt.Errorf("unexpected call %s", method)
	}
	proto.Merge(reply.(proto.Message), m)
	return nil
}

// stateless is a follower that holds no state.
func stateless(t *testing.T) *backend.FakeBackend {
	f := backend.NewFakeBackend(backend.ModeFollower)
	t.Cleanup(f.Events().Close)
	for _, m := range []string{
		"GetAccount", "ListWitnesses", "ListAssetIssues", "GetAssetIssueByID", "GetDelegatedResourceV2",
		"GetDelegatedResourceAccountIndexV2", "GetCanDelegatedMaxSize", "GetAvailableUnfreezeCount",
		"GetCanWithdrawUnfreezeAmount", "GetReward", "GetBrokerage",
	} {
		f.Fail[m] = backend.ErrUnsupportedInFollowerMode
	}
	return f
}

func solidityStateURLs() []string {
	a, b := ownerAddr.Hex(), otherAddr.Hex()
	return []string{
		"listwitnesses",
		"getpaginatednowwitnesslist?offset=0&limit=5",
		"getassetissuelist",
		"getpaginatedassetissuelist?offset=0&limit=5",
		"getassetissuebyname?value=T",
		"getassetissuelistbyname?value=54",
		"getassetissuebyid?value=1000001",
		"getdelegatedresourcev2?fromAddress=" + a + "&toAddress=" + b,
		"getdelegatedresourceaccountindexv2?value=" + a,
		"getcandelegatedmaxsize?owner_address=" + a + "&type=1",
		"getavailableunfreezecount?owner_address=" + a,
		"getcanwithdrawunfreezeamount?owner_address=" + a + "&timestamp=9",
		"getreward?address=" + a,
		"getbrokerage?address=" + a,
	}
}

func solidityStateRPCs(ctx context.Context, s *trngrpc.WalletSolidityServer) map[string]func() (proto.Message, error) {
	a := ownerAddr.Bytes()
	name := &api.BytesMessage{Value: []byte("T")}
	addr := &api.BytesMessage{Value: a}
	page := &api.PaginatedMessage{Limit: 5}
	pair := &api.DelegatedResourceMessage{FromAddress: a, ToAddress: otherAddr.Bytes()}
	empty := &api.EmptyMessage{}
	return map[string]func() (proto.Message, error){
		"ListWitnesses": func() (proto.Message, error) { return s.ListWitnesses(ctx, empty) },
		"GetPaginatedNowWitnessList": func() (proto.Message, error) {
			return s.GetPaginatedNowWitnessList(ctx, page)
		},
		"GetAssetIssueList": func() (proto.Message, error) { return s.GetAssetIssueList(ctx, empty) },
		"GetPaginatedAssetIssueList": func() (proto.Message, error) {
			return s.GetPaginatedAssetIssueList(ctx, page)
		},
		"GetAssetIssueByName":     func() (proto.Message, error) { return s.GetAssetIssueByName(ctx, name) },
		"GetAssetIssueListByName": func() (proto.Message, error) { return s.GetAssetIssueListByName(ctx, name) },
		"GetAssetIssueById": func() (proto.Message, error) {
			return s.GetAssetIssueById(ctx, &api.BytesMessage{Value: []byte("1000001")})
		},
		"GetDelegatedResource":   func() (proto.Message, error) { return s.GetDelegatedResource(ctx, pair) },
		"GetDelegatedResourceV2": func() (proto.Message, error) { return s.GetDelegatedResourceV2(ctx, pair) },
		"GetDelegatedResourceAccountIndex": func() (proto.Message, error) {
			return s.GetDelegatedResourceAccountIndex(ctx, addr)
		},
		"GetDelegatedResourceAccountIndexV2": func() (proto.Message, error) {
			return s.GetDelegatedResourceAccountIndexV2(ctx, addr)
		},
		"GetCanDelegatedMaxSize": func() (proto.Message, error) {
			return s.GetCanDelegatedMaxSize(ctx, &api.CanDelegatedMaxSizeRequestMessage{OwnerAddress: a, Type: 1})
		},
		"GetAvailableUnfreezeCount": func() (proto.Message, error) {
			return s.GetAvailableUnfreezeCount(ctx, &api.GetAvailableUnfreezeCountRequestMessage{OwnerAddress: a})
		},
		"GetCanWithdrawUnfreezeAmount": func() (proto.Message, error) {
			return s.GetCanWithdrawUnfreezeAmount(ctx, &api.CanWithdrawUnfreezeAmountRequestMessage{OwnerAddress: a, Timestamp: 9})
		},
		"GetRewardInfo":    func() (proto.Message, error) { return s.GetRewardInfo(ctx, addr) },
		"GetBrokerageInfo": func() (proto.Message, error) { return s.GetBrokerageInfo(ctx, addr) },
	}
}

func TestSolidityStateUsesSolidUpstream(t *testing.T) {
	full, solid := &stateConn{marker: 1111111}, &stateConn{marker: 2222222}
	b := backend.WithUpstreamFallback(stateless(t), api.NewWalletClient(full), api.NewWalletSolidityClient(solid))
	h := NewHandler(b)
	for _, u := range solidityStateURLs() {
		code, body, _ := do(t, h, "GET", "/walletsolidity/"+u, "")
		if code != 200 || !strings.Contains(string(body), "2222222") {
			t.Errorf("/walletsolidity/%s: %d %s", u, code, body)
		}
	}
	rpcs := solidityStateRPCs(context.Background(), trngrpc.NewWalletSolidityServer(b))
	for name, call := range rpcs {
		m, err := call()
		if err != nil || !strings.Contains(fmt.Sprint(m), "2222222") {
			t.Errorf("WalletSolidity/%s: %v %v", name, m, err)
		}
	}
	if len(full.calls) != 0 {
		slices.Sort(full.calls)
		t.Errorf("solidity reads reached the full node: %v", slices.Compact(full.calls))
	}
	for _, u := range solidityStateURLs() {
		code, body, _ := do(t, h, "GET", "/wallet/"+u, "")
		if code != 200 || !strings.Contains(string(body), "1111111") {
			t.Errorf("/wallet/%s: %d %s", u, code, body)
		}
	}
}

// Without a solidity upstream the state reads fail as getaccount does.
func TestSolidityStateWithoutSolidUpstream(t *testing.T) {
	full := &stateConn{marker: 1111111}
	b := backend.WithUpstreamFallback(stateless(t), api.NewWalletClient(full), nil)
	h := NewHandler(b)
	wantCode, wantBody, _ := do(t, h, "GET", "/walletsolidity/getaccount?address="+ownerAddr.Hex(), "")
	for _, u := range solidityStateURLs() {
		code, body, _ := do(t, h, "GET", "/walletsolidity/"+u, "")
		if code != wantCode || string(body) != string(wantBody) {
			t.Errorf("/walletsolidity/%s: %d %s", u, code, body)
		}
	}
	ctx := context.Background()
	s := trngrpc.NewWalletSolidityServer(b)
	_, want := s.GetAccount(ctx, &core.Account{Address: ownerAddr.Bytes()})
	if want == nil {
		t.Fatal("GetAccount answered without a solidity upstream")
	}
	for name, call := range solidityStateRPCs(ctx, s) {
		if m, err := call(); status.Code(err) != status.Code(want) {
			t.Errorf("WalletSolidity/%s: %v %v", name, m, err)
		}
	}
	if len(full.calls) != 0 {
		slices.Sort(full.calls)
		t.Errorf("solidity reads reached the full node: %v", slices.Compact(full.calls))
	}
}

// Reads by number agree with getnowblock about where the solid view ends, even
// when the solidity upstream is further along.
func TestSolidityByNumberAboveLocalSolid(t *testing.T) {
	const above = 11
	full, solid := &stateConn{marker: above}, &stateConn{marker: above}
	local := stateless(t)
	local.Blocks = []*core.Block{
		{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: above - 1}}},
	}
	local.SolidHeight = above - 1
	for _, m := range []string{"BlockByNum", "TransactionInfosByBlockNum"} {
		local.Fail[m] = backend.ErrNotFound
	}
	b := backend.WithUpstreamFallback(local, api.NewWalletClient(full), api.NewWalletSolidityClient(solid))
	h := NewHandler(b)
	wantJSON(t, h, "GET", "/walletsolidity/getblockbynum?num=11", "", `{}`)
	wantJSON(t, h, "GET", "/walletsolidity/gettransactioncountbyblocknum?num=11", "", `{"count":0}`)
	wantJSON(t, h, "GET", "/walletsolidity/gettransactioninfobyblocknum?num=11", "", `{}`)

	ctx := context.Background()
	s := trngrpc.NewWalletSolidityServer(b)
	num := &api.NumberMessage{Num: above}
	if m, err := s.GetBlockByNum(ctx, num); err != nil || proto.Size(m) != 0 {
		t.Errorf("GetBlockByNum: %v %v", m, err)
	}
	if m, err := s.GetTransactionInfoByBlockNum(ctx, num); err != nil || proto.Size(m) != 0 {
		t.Errorf("GetTransactionInfoByBlockNum: %v %v", m, err)
	}
	if len(full.calls)+len(solid.calls) != 0 {
		t.Errorf("upstream calls: full %v, solidity %v", full.calls, solid.calls)
	}
}

// Receipts of a solid block come only from the solidity upstream, which is
// enough on its own.
func TestSolidityReceiptsByBlockNumUpstream(t *testing.T) {
	const num = 7
	local := stateless(t)
	local.Blocks = []*core.Block{{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: num}}}}
	local.SolidHeight = num
	local.Fail["TransactionInfosByBlockNum"] = backend.ErrUnsupportedInFollowerMode
	ctx := context.Background()
	req := &api.NumberMessage{Num: num}
	const url = "/walletsolidity/gettransactioninfobyblocknum?num=7"
	for _, withFull := range []bool{true, false} {
		full, solid := &stateConn{marker: 1111111}, &stateConn{marker: 2222222}
		var up api.WalletClient
		if withFull {
			up = api.NewWalletClient(full)
		}
		b := backend.WithUpstreamFallback(local, up, api.NewWalletSolidityClient(solid))
		code, body, _ := do(t, NewHandler(b), "GET", url, "")
		if code != 200 || !strings.Contains(string(body), "2222222") {
			t.Errorf("full=%v %s: %d %s", withFull, url, code, body)
		}
		m, err := trngrpc.NewWalletSolidityServer(b).GetTransactionInfoByBlockNum(ctx, req)
		if err != nil || !strings.Contains(fmt.Sprint(m), "2222222") {
			t.Errorf("full=%v GetTransactionInfoByBlockNum: %v %v", withFull, m, err)
		}
		if len(full.calls) != 0 {
			t.Errorf("solidity receipts reached the full node: %v", full.calls)
		}
	}

	full := &stateConn{marker: 1111111}
	b := backend.WithUpstreamFallback(local, api.NewWalletClient(full), nil)
	if _, body, m := do(t, NewHandler(b), "GET", url, ""); m["Error"] == nil {
		t.Errorf("without a solidity upstream: %s", body)
	}
	if m, err := trngrpc.NewWalletSolidityServer(b).GetTransactionInfoByBlockNum(ctx, req); status.Code(err) != codes.Unavailable {
		t.Errorf("without a solidity upstream: %v %v", m, err)
	}
	if len(full.calls) != 0 {
		t.Errorf("solidity receipts reached the full node: %v", full.calls)
	}
}
