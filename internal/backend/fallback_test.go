package backend

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// fakeConn backs real generated clients: replies are keyed by full method
// name; an unlisted method answers with an empty message, as java-tron does.
type fakeConn struct {
	grpc.ClientConnInterface
	mu      sync.Mutex
	calls   []string
	reqs    []proto.Message
	replies map[string]proto.Message
	err     error
}

func (c *fakeConn) Invoke(_ context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, strings.TrimPrefix(method, "/protocol."))
	c.reqs = append(c.reqs, proto.Clone(args.(proto.Message)))
	if c.err != nil {
		return c.err
	}
	if r, ok := c.replies[c.calls[len(c.calls)-1]]; ok {
		proto.Merge(reply.(proto.Message), r)
	}
	return nil
}

type fakeStorage struct {
	forkfetch.StorageUpstream
	calls int
}

func (s *fakeStorage) StorageAt(context.Context, forkfetch.Address, forkfetch.Hash) (forkfetch.Hash, error) {
	s.calls++
	return forkfetch.Hash{31: 7}, nil
}

var allReads = []string{
	"ChainParameters", "PriceHistory", "NowBlock", "BlockByNum", "BlockByID", "BlocksByRange", "TransactionByID",
	"TransactionInfoByID", "TransactionInfosByBlockNum", "GetAccount", "GetAccountByID", "GetAccountResource", "GetAccountNet",
	"GetDelegatedResourceV2", "GetDelegatedResourceAccountIndexV2", "GetCanDelegatedMaxSize",
	"GetAvailableUnfreezeCount", "GetCanWithdrawUnfreezeAmount", "GetContract", "GetContractInfo",
	"GetStorageAt", "GetAssetIssueByID", "ListAssetIssues", "ListWitnesses", "ListProposals",
	"GetProposalByID", "GetReward", "GetBrokerage", "CreateTransaction", "TriggerConstantContract",
	"GetTransactionSignWeight", "GetTransactionApprovedList", "GetLogs",
}

func newLocal(t *testing.T, fail error) *FakeBackend {
	f := NewFakeBackend(ModeFollower)
	t.Cleanup(f.Events().Close)
	for _, m := range allReads {
		if fail != nil {
			f.Fail[m] = fail
		}
	}
	return f
}

func block(num int64) *core.Block {
	return &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: num, Timestamp: 5000 + num}}}
}

var testAddr = tron.Address{0: 0x41, 20: 1}

// reads invokes each fallback-capable method once.
func reads(ctx context.Context, b Backend) map[string]func() error {
	two := func(_ any, err error) error { return err }
	a, id := testAddr, tron.TxID{1}
	return map[string]func() error{
		"ChainParameters":            func() error { return two(b.ChainParameters(ctx)) },
		"PriceHistory":               func() error { return two(b.PriceHistory(ctx, EnergyPrice, false)) },
		"NowBlock":                   func() error { return two(b.NowBlock(ctx, false)) },
		"BlockByNum":                 func() error { return two(b.BlockByNum(ctx, 1, false)) },
		"BlockByID":                  func() error { return two(b.BlockByID(ctx, testRef())) },
		"BlocksByRange":              func() error { return two(b.BlocksByRange(ctx, 1, 3)) },
		"TransactionByID":            func() error { return two(b.TransactionByID(ctx, id, false)) },
		"TransactionInfoByID":        func() error { return two(b.TransactionInfoByID(ctx, id, false)) },
		"TransactionInfosByBlockNum": func() error { return two(b.TransactionInfosByBlockNum(ctx, 1, false)) },
		"GetAccount":                 func() error { return two(b.GetAccount(ctx, a, false)) },
		"GetAccountByID":             func() error { return two(b.GetAccountByID(ctx, []byte("some-id-1"), false)) },
		"GetAccountResource":         func() error { return two(b.GetAccountResource(ctx, a)) },
		"GetAccountNet":              func() error { return two(b.GetAccountNet(ctx, a)) },
		"GetDelegatedResourceV2":     func() error { return two(b.GetDelegatedResourceV2(ctx, a, a, false)) },
		"GetDelegatedResourceAccountIndexV2": func() error {
			return two(b.GetDelegatedResourceAccountIndexV2(ctx, a, false))
		},
		"GetCanDelegatedMaxSize":       func() error { return two(b.GetCanDelegatedMaxSize(ctx, a, 1, false)) },
		"GetAvailableUnfreezeCount":    func() error { return two(b.GetAvailableUnfreezeCount(ctx, a, false)) },
		"GetCanWithdrawUnfreezeAmount": func() error { return two(b.GetCanWithdrawUnfreezeAmount(ctx, a, 9, false)) },
		"GetContract":                  func() error { return two(b.GetContract(ctx, a)) },
		"GetContractInfo":              func() error { return two(b.GetContractInfo(ctx, a)) },
		"GetStorageAt":                 func() error { return two(b.GetStorageAt(ctx, a, tron.Hash{})) },
		"GetAssetIssueByID":            func() error { return two(b.GetAssetIssueByID(ctx, "1000001", false)) },
		"ListAssetIssues":              func() error { return two(b.ListAssetIssues(ctx, false)) },
		"ListWitnesses":                func() error { return two(b.ListWitnesses(ctx, false)) },
		"ListProposals":                func() error { return two(b.ListProposals(ctx)) },
		"GetProposalByID":              func() error { return two(b.GetProposalByID(ctx, 3)) },
		"GetReward":                    func() error { return two(b.GetReward(ctx, a, false)) },
		"GetBrokerage":                 func() error { return two(b.GetBrokerage(ctx, a, false)) },
		"CreateTransaction": func() error {
			_, _, err := b.CreateTransaction(ctx, core.Transaction_Contract_TransferContract, &core.TransferContract{}, BuildTxOpts{})
			return err
		},
		"TriggerConstantContract": func() error {
			return two(b.TriggerConstantContract(ctx, &core.TriggerSmartContract{}, CallOpts{}))
		},
		"GetTransactionSignWeight":   func() error { return two(b.GetTransactionSignWeight(ctx, &core.Transaction{})) },
		"GetTransactionApprovedList": func() error { return two(b.GetTransactionApprovedList(ctx, &core.Transaction{})) },
		"GetLogs":                    func() error { return two(b.GetLogs(ctx, LogQuery{FromBlock: LatestBlock, ToBlock: LatestBlock})) },
	}
}

func TestFallbackRoutesEveryRead(t *testing.T) {
	want := map[string]string{
		"ChainParameters": "Wallet/GetChainParameters", "PriceHistory": "Wallet/GetChainParameters", "NowBlock": "Wallet/GetNowBlock",
		"BlockByNum": "Wallet/GetBlockByNum", "BlockByID": "Wallet/GetBlockById",
		"BlocksByRange": "Wallet/GetBlockByLimitNext", "TransactionByID": "Wallet/GetTransactionById",
		"TransactionInfoByID": "Wallet/GetTransactionInfoById", "TransactionInfosByBlockNum": "Wallet/GetTransactionInfoByBlockNum",
		"GetAccount": "Wallet/GetAccount", "GetAccountByID": "Wallet/GetAccountById", "GetAccountResource": "Wallet/GetAccountResource",
		"GetAccountNet": "Wallet/GetAccountNet", "GetDelegatedResourceV2": "Wallet/GetDelegatedResourceV2",
		"GetDelegatedResourceAccountIndexV2": "Wallet/GetDelegatedResourceAccountIndexV2",
		"GetCanDelegatedMaxSize":             "Wallet/GetCanDelegatedMaxSize",
		"GetAvailableUnfreezeCount":          "Wallet/GetAvailableUnfreezeCount",
		"GetCanWithdrawUnfreezeAmount":       "Wallet/GetCanWithdrawUnfreezeAmount",
		"GetContract":                        "Wallet/GetContract", "GetContractInfo": "Wallet/GetContractInfo",
		"GetAssetIssueByID": "Wallet/GetAssetIssueById", "ListAssetIssues": "Wallet/GetAssetIssueList",
		"ListWitnesses": "Wallet/ListWitnesses", "ListProposals": "Wallet/ListProposals",
		"GetProposalByID": "Wallet/GetProposalById", "GetReward": "Wallet/GetRewardInfo",
		"GetBrokerage": "Wallet/GetBrokerageInfo", "TriggerConstantContract": "Wallet/TriggerConstantContract",
		"GetTransactionSignWeight":   "Wallet/GetTransactionSignWeight",
		"GetTransactionApprovedList": "Wallet/GetTransactionApprovedList",
		"GetLogs":                    "Wallet/GetNowBlock",
	}
	ctx := context.Background()
	for _, name := range allReads {
		conn := &fakeConn{}
		store := &fakeStorage{}
		b := WithUpstreamFallback(newLocal(t, ErrUnsupportedInFollowerMode), api.NewWalletClient(conn), nil, WithStorageUpstream(store))
		_ = reads(ctx, b)[name]()
		switch name {
		case "GetStorageAt":
			if store.calls != 1 {
				t.Errorf("%s: storage calls %d", name, store.calls)
			}
		case "CreateTransaction": // built here; only the missing head is fetched
			if !slices.Equal(conn.calls, []string{"Wallet/GetNowBlock"}) {
				t.Errorf("%s: %v", name, conn.calls)
			}
		default:
			if len(conn.calls) == 0 || conn.calls[0] != want[name] {
				t.Errorf("%s: calls %v", name, conn.calls)
			}
		}

		// With no upstream the same read is explicitly unsupported.
		if name == "CreateTransaction" {
			continue
		}
		bare := WithUpstreamFallback(newLocal(t, ErrUnsupportedInFollowerMode), nil, nil)
		if err := reads(ctx, bare)[name](); !errors.Is(err, ErrUnsupportedInFollowerMode) {
			t.Errorf("%s without upstream: %v", name, err)
		}
		bare = WithUpstreamFallback(newLocal(t, ErrNotFound), nil, nil)
		if err := reads(ctx, bare)[name](); !errors.Is(err, ErrUnsupportedInFollowerMode) {
			t.Errorf("%s miss without upstream: %v", name, err)
		}

		// Other local errors are never forwarded.
		quiet := &fakeConn{}
		strict := WithUpstreamFallback(newLocal(t, ErrContractValidate), api.NewWalletClient(quiet), nil, WithStorageUpstream(&fakeStorage{}))
		if err := reads(ctx, strict)[name](); !errors.Is(err, ErrContractValidate) || len(quiet.calls) != 0 {
			t.Errorf("%s: forwarded %v %v", name, err, quiet.calls)
		}
	}
}

func TestFallbackLocalHit(t *testing.T) {
	local := newLocal(t, nil)
	local.Accounts[testAddr] = &core.Account{Address: testAddr.Bytes(), Balance: 4}
	conn := &fakeConn{}
	b := WithUpstreamFallback(local, api.NewWalletClient(conn), api.NewWalletSolidityClient(conn))
	ctx := context.Background()
	a, err := b.GetAccount(ctx, testAddr, false)
	if err != nil || a.Balance != 4 {
		t.Fatal(a, err)
	}
	for _, solid := range []bool{false, true} {
		if _, err := b.NowBlock(ctx, solid); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.BlockByNum(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	if len(conn.calls) != 0 {
		t.Fatal(conn.calls)
	}
}

func TestFallbackBroadcastStaysLocal(t *testing.T) {
	local := newLocal(t, nil)
	conn := &fakeConn{}
	b := WithUpstreamFallback(local, api.NewWalletClient(conn), api.NewWalletSolidityClient(conn))
	ctx := context.Background()
	tx, id, err := b.CreateTransaction(ctx, core.Transaction_Contract_TransferContract, &core.TransferContract{Amount: 1}, BuildTxOpts{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := b.BroadcastTransaction(ctx, tx)
	if err != nil || !r.Accepted || r.TxID != id || r.PeersNotified != 1 || !r.Ack().Accepted {
		t.Fatal(r, err)
	}
	for _, out := range []struct {
		r   *BroadcastResult
		err error
	}{{Rejected(id, ErrNoPeers), nil}, {nil, ErrNoPeers}, {nil, ErrUnsupportedInFollowerMode}, {nil, ErrNotFound}} {
		local.BroadcastFunc = func(context.Context, *core.Transaction) (*BroadcastResult, error) { return out.r, out.err }
		got, err := b.BroadcastTransaction(ctx, tx)
		if got != out.r || err != out.err {
			t.Fatal(got, err)
		}
	}
	if len(conn.calls) != 0 {
		t.Fatalf("broadcast reached upstream: %v", conn.calls)
	}
}

func TestFallbackSolidRouting(t *testing.T) {
	head, solid := &fakeConn{}, &fakeConn{replies: map[string]proto.Message{
		"WalletSolidity/GetAccount": &core.Account{Address: testAddr.Bytes()},
	}}
	ctx := context.Background()
	local := newLocal(t, ErrNotFound)
	b := WithUpstreamFallback(local, api.NewWalletClient(head), api.NewWalletSolidityClient(solid))
	if _, err := b.GetAccount(ctx, testAddr, true); err != nil {
		t.Fatal(err)
	}
	for _, call := range []func() error{
		func() error { _, err := b.NowBlock(ctx, true); return err },
		func() error { _, err := b.BlockByNum(ctx, 1, true); return err },
		func() error { _, err := b.TransactionByID(ctx, tron.TxID{}, true); return err },
		func() error { _, err := b.TransactionInfoByID(ctx, tron.TxID{}, true); return err },
	} {
		if err := call(); !errors.Is(err, ErrNotFound) {
			t.Fatal(err)
		}
	}
	_, err := b.TriggerConstantContract(ctx, &core.TriggerSmartContract{}, CallOpts{Solid: true})
	if err == nil || len(head.calls) != 0 || len(solid.calls) != 6 {
		t.Fatal(err, head.calls, solid.calls)
	}
	// Never answer a solid read from the head upstream.
	b = WithUpstreamFallback(local, api.NewWalletClient(head), nil)
	if _, err := b.GetAccount(ctx, testAddr, true); !errors.Is(err, ErrUnsupportedInFollowerMode) || len(head.calls) != 0 {
		t.Fatal(err, head.calls)
	}
}

// A height above the local solid block is not solid here, even when the
// solidity upstream has moved further.
func TestFallbackSolidBlockByNumAboveLocalSolid(t *testing.T) {
	ctx := context.Background()
	head := &fakeConn{}
	sol := &fakeConn{replies: map[string]proto.Message{"WalletSolidity/GetBlockByNum": block(11)}}
	local := newLocal(t, nil)
	local.Blocks = []*core.Block{block(10), block(11), block(12)}
	local.SolidHeight = 10
	for _, up := range []api.WalletSolidityClient{api.NewWalletSolidityClient(sol), nil} {
		b := WithUpstreamFallback(local, api.NewWalletClient(head), up)
		if _, err := b.BlockByNum(ctx, 11, true); !errors.Is(err, ErrNotFound) || len(sol.calls)+len(head.calls) != 0 {
			t.Fatal(err, sol.calls, head.calls)
		}
	}
	b := WithUpstreamFallback(local, api.NewWalletClient(head), api.NewWalletSolidityClient(sol))
	// Older than the window, then no local solid block: both are forwarded.
	if _, err := b.BlockByNum(ctx, 3, true); err != nil || len(sol.calls) != 1 {
		t.Fatal(err, sol.calls)
	}
	local.SolidHeight = -1
	if _, err := b.BlockByNum(ctx, 11, true); err != nil || len(sol.calls) != 2 || len(head.calls) != 0 {
		t.Fatal(err, sol.calls, head.calls)
	}
}

func TestFallbackUpstreamFailures(t *testing.T) {
	ctx := context.Background()
	local := newLocal(t, ErrUnsupportedInFollowerMode)
	// java-tron answers a missing object with an empty message.
	b := WithUpstreamFallback(local, api.NewWalletClient(&fakeConn{}), nil)
	calls := reads(ctx, b)
	for _, name := range []string{"NowBlock", "BlockByNum", "BlockByID", "TransactionByID", "TransactionInfoByID",
		"GetAccount", "GetAccountResource", "GetAccountNet", "GetContract", "GetContractInfo", "GetAssetIssueByID", "GetProposalByID"} {
		if err := calls[name](); !errors.Is(err, ErrNotFound) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for code, want := range map[codes.Code]error{
		codes.Unavailable: ErrUpstream, codes.NotFound: ErrUpstream,
		codes.Canceled: context.Canceled, codes.DeadlineExceeded: context.DeadlineExceeded,
	} {
		b := WithUpstreamFallback(local, api.NewWalletClient(&fakeConn{err: status.Error(code, "secret-host")}), nil)
		_, err := b.GetAccount(ctx, testAddr, false)
		if !errors.Is(err, want) || errors.Is(err, ErrNotFound) || strings.Contains(err.Error(), "secret") {
			t.Errorf("%v: %v", code, err)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	conn := &fakeConn{}
	b = WithUpstreamFallback(local, api.NewWalletClient(conn), nil)
	if _, err := b.GetAccount(cancelled, testAddr, false); !errors.Is(err, context.Canceled) || len(conn.calls) != 0 {
		t.Fatal(err, conn.calls)
	}
}

func TestFallbackRequests(t *testing.T) {
	conn := &fakeConn{}
	b := WithUpstreamFallback(newLocal(t, ErrUnsupportedInFollowerMode), api.NewWalletClient(conn), nil)
	_, _ = b.GetProposalByID(context.Background(), 258)
	got := conn.reqs[0].(*api.BytesMessage).Value
	if len(got) != 8 || binary.BigEndian.Uint64(got) != 258 {
		t.Fatalf("%x", got)
	}
}

func TestFallbackBlocksByRange(t *testing.T) {
	ctx := context.Background()
	upstream := &api.BlockList{Block: []*core.Block{block(8), block(9), block(10), block(11)}}
	conn := &fakeConn{replies: map[string]proto.Message{"Wallet/GetBlockByLimitNext": upstream}}
	local := newLocal(t, nil)
	local.Blocks = []*core.Block{block(10), block(11), block(12)}
	b := WithUpstreamFallback(local, api.NewWalletClient(conn), nil)
	for _, c := range []struct {
		start, end int64
		n, calls   int
	}{
		{10, 12, 2, 0}, // fully local
		{11, 20, 2, 0}, // runs past the local head
		{8, 12, 4, 1},  // older than the window
		{20, 22, 4, 2}, // beyond the local head
	} {
		got, err := b.BlocksByRange(ctx, c.start, c.end)
		if err != nil || len(got) != c.n || len(conn.calls) != c.calls {
			t.Errorf("[%d,%d): %d blocks, %v, %v", c.start, c.end, len(got), conn.calls, err)
		}
	}
	for _, r := range [][2]int64{{-1, 2}, {3, 3}, {0, MaxBlockRange + 1}} {
		if _, err := b.BlocksByRange(ctx, r[0], r[1]); !errors.Is(err, ErrInvalidArgument) {
			t.Error(r, err)
		}
	}
}

func TestFallbackCreateTransaction(t *testing.T) {
	for _, cause := range []error{ErrUnsupportedInFollowerMode, ErrNotFound} {
		testFallbackCreateTransaction(t, cause)
	}
}

func testFallbackCreateTransaction(t *testing.T, cause error) {
	local := newLocal(t, nil)
	local.Fail["CreateTransaction"] = cause
	local.Blocks = []*core.Block{block(10), block(11)}
	local.SolidHeight = 10
	b := WithUpstreamFallback(local, nil, nil)
	tx, _, err := b.CreateTransaction(context.Background(), core.Transaction_Contract_TransferContract, &core.TransferContract{}, BuildTxOpts{})
	if err != nil {
		t.Fatal(err)
	}
	ref, _ := tronjson.BlockID(block(10).BlockHeader)
	if string(tx.RawData.RefBlockHash) != string(ref[8:16]) || tx.RawData.Expiration != 5011+DefaultExpirationMs {
		t.Fatal(tx.RawData)
	}
}

func TestFallbackConstantCallAndEstimate(t *testing.T) {
	ctx := context.Background()
	reverted := NewSimResult(nil, errorData(t), 30, 0, nil, core.Transaction_Result_REVERT, "").Extention
	for _, c := range []struct {
		name     string
		estimate bool
		replies  map[string]proto.Message
		energy   int64
		failure  error
		err      error
	}{
		{name: "revert", replies: map[string]proto.Message{"Wallet/TriggerConstantContract": reverted}, energy: 30, failure: ErrContractRevert},
		{name: "rejected", replies: map[string]proto.Message{"Wallet/TriggerConstantContract": &api.TransactionExtention{
			Result: &api.Return{Code: api.Return_CONTRACT_VALIDATE_ERROR, Message: []byte("Contract validate error : no contract")},
		}}, err: ErrContractValidate},
		{name: "out of energy", replies: map[string]proto.Message{
			"Wallet/TriggerConstantContract": NewSimResult(nil, nil, 9, 0, nil, core.Transaction_Result_OUT_OF_ENERGY, "").Extention,
		}, failure: ErrContractExe},
		{name: "estimate", estimate: true, replies: map[string]proto.Message{"Wallet/EstimateEnergy": &api.EstimateEnergyMessage{
			Result: &api.Return{Result: true}, EnergyRequired: 77,
		}}, energy: 77},
		{name: "estimate revert", estimate: true, replies: map[string]proto.Message{
			"Wallet/EstimateEnergy":          &api.EstimateEnergyMessage{Result: &api.Return{Code: api.Return_CONTRACT_EXE_ERROR}},
			"Wallet/TriggerConstantContract": reverted,
		}, energy: 30, failure: ErrContractRevert},
		{name: "estimate unsupported", estimate: true, replies: map[string]proto.Message{
			"Wallet/EstimateEnergy":          &api.EstimateEnergyMessage{Result: &api.Return{Code: api.Return_CONTRACT_VALIDATE_ERROR}},
			"Wallet/TriggerConstantContract": NewSimResult(nil, nil, 5, 0, nil, core.Transaction_Result_SUCCESS, "").Extention,
		}, err: ErrContractValidate},
	} {
		b := WithUpstreamFallback(newLocal(t, ErrUnsupportedInFollowerMode), api.NewWalletClient(&fakeConn{replies: c.replies}), nil)
		r, err := b.TriggerConstantContract(ctx, &core.TriggerSmartContract{}, CallOpts{Estimate: c.estimate})
		if c.err != nil {
			if !errors.Is(err, c.err) {
				t.Errorf("%s: %v", c.name, err)
			}
			continue
		}
		if err != nil || r.EnergyUsed != c.energy || !errors.Is(r.Err(), c.failure) {
			t.Errorf("%s: %+v %v", c.name, r, err)
		}
	}
}

func TestFallbackGetLogs(t *testing.T) {
	emitter := tron.Address{0: 0x41, 1: 9}
	evm := emitter.EVM()
	head := block(200)
	head.Transactions = []*core.Transaction{{}}
	conn := &fakeConn{replies: map[string]proto.Message{
		"Wallet/GetNowBlock":   head,
		"Wallet/GetBlockByNum": head,
		"Wallet/GetTransactionInfoByBlockNum": &api.TransactionInfoList{TransactionInfo: []*core.TransactionInfo{{
			Id: make([]byte, 32), Log: []*core.TransactionInfo_Log{{Address: make([]byte, 20)}, {Address: evm[:]}},
		}}},
	}}
	b := WithUpstreamFallback(newLocal(t, ErrUnsupportedInFollowerMode), api.NewWalletClient(conn), nil)
	got, err := b.GetLogs(context.Background(), LogQuery{FromBlock: LatestBlock, ToBlock: LatestBlock, Addresses: []tron.Address{emitter}})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := tronjson.BlockID(head.BlockHeader)
	if len(got) != 1 || got[0].ContractAddress != emitter || got[0].LogIndex != 1 || got[0].BlockID != id || got[0].Height != 200 {
		t.Fatalf("%+v", got)
	}
	if _, err := b.GetLogs(context.Background(), LogQuery{FromBlock: 0, ToBlock: 100}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}
	// A missing receipt must not read as a block with fewer logs.
	conn.replies["Wallet/GetTransactionInfoByBlockNum"] = &api.TransactionInfoList{}
	if _, err := b.GetLogs(context.Background(), LogQuery{FromBlock: LatestBlock, ToBlock: LatestBlock}); !errors.Is(err, ErrUpstream) {
		t.Fatal(err)
	}
}

func TestFallbackStreamsAndAdminLocal(t *testing.T) {
	local := newLocal(t, nil)
	b := WithUpstreamFallback(local, api.NewWalletClient(&fakeConn{}), nil)
	ctx := context.Background()
	if _, ok := b.Admin(); ok || b.Events() != local.Events() || b.Mode() != ModeFollower {
		t.Fatal("local delegation")
	}
	blocks, err := b.SubscribeBlocks(ctx, eventbus.BlockFilter{})
	if err != nil {
		t.Fatal(err)
	}
	defer blocks.Close()
	b.Events().PublishBlock(eventbus.BlockEvent{Type: eventbus.BlockNew, Block: block(1)})
	if ev := <-blocks.C(); ev.Height != 1 {
		t.Fatal(ev)
	}
}

func TestFallbackAccountByID(t *testing.T) {
	ctx := context.Background()
	reply := func(id string) *fakeConn {
		return &fakeConn{replies: map[string]proto.Message{
			"Wallet/GetAccountById":         &core.Account{Address: testAddr.Bytes(), AccountId: []byte(id)},
			"WalletSolidity/GetAccountById": &core.Account{Address: testAddr.Bytes(), AccountId: []byte(id)},
		}}
	}
	for _, solid := range []bool{false, true} {
		conn := reply("Some-Id-1")
		b := WithUpstreamFallback(newLocal(t, ErrNotFound), api.NewWalletClient(conn), api.NewWalletSolidityClient(conn))
		if a, err := b.GetAccountByID(ctx, []byte("some-id-1"), solid); err != nil || len(a.Address) == 0 {
			t.Fatal(a, err)
		}
		// An upstream that ignores the id must not leak another account.
		conn = reply("other-id-2")
		b = WithUpstreamFallback(newLocal(t, ErrNotFound), api.NewWalletClient(conn), api.NewWalletSolidityClient(conn))
		if a, err := b.GetAccountByID(ctx, []byte("some-id-1"), solid); !errors.Is(err, ErrNotFound) {
			t.Fatal(a, err)
		}
	}
}

// lateReceipts replies with too few receipts until the given call.
type lateReceipts struct {
	fakeConn
	after int
	full  *api.TransactionInfoList
}

func (c *lateReceipts) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if err := c.fakeConn.Invoke(ctx, method, args, reply, opts...); err != nil {
		return err
	}
	if method == api.Wallet_GetTransactionInfoByBlockNum_FullMethodName && len(c.calls) >= c.after {
		proto.Merge(reply.(proto.Message), c.full)
	}
	return nil
}

// Local has a block before the upstream has its receipts. They are waited
// for, and missing ones are an error, never an empty answer.
func TestFallbackWaitsForReceipts(t *testing.T) {
	local := newLocal(t, ErrUnsupportedInFollowerMode)
	delete(local.Fail, "BlockByNum")
	b := block(1)
	b.Transactions = []*core.Transaction{{}, {}}
	local.Blocks = append(local.Blocks[:1], b, block(2))
	full := &api.TransactionInfoList{TransactionInfo: []*core.TransactionInfo{{Id: []byte{1}}, {Id: []byte{2}}}}

	conn := &lateReceipts{after: 3, full: full}
	f := WithUpstreamFallback(local, api.NewWalletClient(conn), nil)
	if got, err := f.TransactionInfosByBlockNum(t.Context(), 1, false); err != nil || len(got) != 2 || len(conn.calls) != 3 {
		t.Errorf("late receipts: %d receipts, %v, %d calls", len(got), err, len(conn.calls))
	}

	conn = &lateReceipts{after: 1000, full: full}
	f = WithUpstreamFallback(local, api.NewWalletClient(conn), nil)
	ctx, cancel := context.WithTimeout(t.Context(), 600*time.Millisecond)
	defer cancel()
	if got, err := f.TransactionInfosByBlockNum(ctx, 1, false); !errors.Is(err, ErrUpstream) {
		t.Errorf("no receipts: %d receipts, %v", len(got), err)
	}
	// A block without transactions, and one local does not hold, need no wait.
	for _, num := range []int64{2, 99} {
		before := len(conn.calls)
		if got, err := f.TransactionInfosByBlockNum(t.Context(), num, false); err != nil || len(got) != 0 || len(conn.calls) != before+1 {
			t.Errorf("block %d: %d receipts, %v", num, len(got), err)
		}
	}
}
