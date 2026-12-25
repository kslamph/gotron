package trngrpc

import (
	"context"
	"encoding/hex"
	"math"
	"net"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func mustAny(t *testing.T, m proto.Message) *anypb.Any {
	t.Helper()
	a, err := anypb.New(m)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func mkTx(t *testing.T, n int64) *core.Transaction {
	t.Helper()
	owner := make([]byte, 21)
	owner[0] = 0x41
	owner[20] = byte(n)
	return &core.Transaction{RawData: &core.TransactionRaw{
		Timestamp:  1_700_000_000_000 + n*3000,
		Expiration: 1_700_000_000_000 + n*3000 + 60_000,
		Contract: []*core.Transaction_Contract{{
			Type: core.Transaction_Contract_TransferContract,
			Parameter: mustAny(t, &core.TransferContract{
				OwnerAddress: owner, ToAddress: owner, Amount: 100 + n,
			}),
		}},
	}}
}

func mkBlock(n int64, txs ...*core.Transaction) *core.Block {
	return &core.Block{
		BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{
			Number: n, Timestamp: 1_700_000_000_000 + n*3000,
			ParentHash: []byte{byte(n)},
		}},
		Transactions: txs,
	}
}

type fixture struct {
	fake     *backend.FakeBackend
	wallet   api.WalletClient
	solidity api.WalletSolidityClient
	database api.DatabaseClient
	addr     tron.Address
	tx1      *core.Transaction // in block 1 (solid)
	tx2      *core.Transaction // in block 2 (above solid)
	srv      *WalletServer
}

func setup(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{}
	addr := tron.MustParseHex("41" + strings.Repeat("11", 20))
	f.addr = addr
	f.tx1 = mkTx(t, 1)
	f.tx2 = mkTx(t, 2)
	blk0 := mkBlock(0)
	blk1 := mkBlock(1, f.tx1)
	blk2 := mkBlock(2, f.tx2)
	id1, err := tronjson.TxID(f.tx1)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := tronjson.TxID(f.tx2)
	if err != nil {
		t.Fatal(err)
	}
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	fake.Blocks = []*core.Block{blk0, blk1, blk2}
	fake.SolidHeight = 1
	fake.Txs[id1] = f.tx1
	fake.Txs[id2] = f.tx2
	fake.Infos[id1] = &core.TransactionInfo{Id: id1.Bytes(), BlockNumber: 1}
	fake.Infos[id2] = &core.TransactionInfo{Id: id2.Bytes(), BlockNumber: 2}
	fake.Accounts[addr] = &core.Account{Address: addr.Bytes(), Balance: 12345}
	fake.Params = []*core.ChainParameters_ChainParameter{{Key: "getEnergyFee", Value: 420}}
	fake.Assets = []*core.AssetIssueContract{
		{Id: "1000001", Name: []byte("AAA"), OwnerAddress: addr.Bytes()},
		{Id: "1000002", Name: []byte("BBB"), OwnerAddress: addr.Bytes()},
		{Id: "1000003", Name: []byte("AAA"), OwnerAddress: []byte{0x41, 9}},
	}
	f.fake = fake
	f.srv = NewWalletServer(fake)

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	RegisterWalletServers(srv, fake)
	RegisterSolidityServer(srv, fake)
	go srv.Serve(lis) //nolint:errcheck
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	f.wallet = api.NewWalletClient(conn)
	f.solidity = api.NewWalletSolidityClient(conn)
	f.database = api.NewDatabaseClient(conn)
	t.Cleanup(func() {
		conn.Close()
		srv.GracefulStop()
		lis.Close()
		fake.Events().Close()
	})
	return f
}

func TestGetAccount(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	acct, err := f.wallet.GetAccount(ctx, &core.Account{Address: f.addr.Bytes()})
	if err != nil || acct.GetBalance() != 12345 {
		t.Fatalf("hit: acct=%v err=%v", acct, err)
	}
	// 20-byte EVM form resolves to the same account.
	acct, err = f.wallet.GetAccount(ctx, &core.Account{Address: f.addr.EVM().Bytes()})
	if err != nil || acct.GetBalance() != 12345 {
		t.Fatalf("evm form: acct=%v err=%v", acct, err)
	}
	// Miss -> empty message, nil gRPC error.
	miss := tron.MustParseHex("41" + strings.Repeat("22", 20))
	acct, err = f.wallet.GetAccount(ctx, &core.Account{Address: miss.Bytes()})
	if err != nil || acct.GetBalance() != 0 {
		t.Fatalf("miss: acct=%v err=%v, want empty", acct, err)
	}
	// Injected unsupported -> codes.Unavailable.
	f.fake.Update(func() { f.fake.Fail["GetAccount"] = backend.ErrUnsupportedInFollowerMode })
	_, err = f.wallet.GetAccount(ctx, &core.Account{Address: f.addr.Bytes()})
	if st, _ := status.FromError(err); st.Code() != codes.Unavailable {
		t.Fatalf("fail: err=%v, want Unavailable", err)
	}
	f.fake.Update(func() { f.fake.Fail["GetAccount"] = nil })
}

func TestBlockExtentions(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	ext, err := f.wallet.GetNowBlock2(ctx, &api.EmptyMessage{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ext.GetBlockid()) != 32 {
		t.Fatalf("blockid len=%d, want 32", len(ext.GetBlockid()))
	}
	if len(ext.GetTransactions()) != 1 || len(ext.Transactions[0].GetTxid()) != 32 {
		t.Fatalf("tx extentions=%v", ext.GetTransactions())
	}
	wantID, _ := tronjson.TxID(f.tx2)
	if got := ext.Transactions[0].GetTxid(); string(got) != string(wantID.Bytes()) {
		t.Fatalf("txid mismatch")
	}
	// GetBlockByNum2 + by number-string + by hex-id.
	ext, err = f.wallet.GetBlockByNum2(ctx, &api.NumberMessage{Num: 1})
	if err != nil || ext.GetBlockHeader().GetRawData().GetNumber() != 1 {
		t.Fatalf("by num2: %v %v", ext, err)
	}
	ext, err = f.wallet.GetBlock(ctx, &api.BlockReq{IdOrNum: "2", Detail: true})
	if err != nil || len(ext.GetTransactions()) != 1 {
		t.Fatalf("by num string: %v %v", ext, err)
	}
	blk1 := mkBlock(1, f.tx1)
	bid, _ := tronjson.BlockID(blk1.GetBlockHeader())
	ext, err = f.wallet.GetBlock(ctx, &api.BlockReq{IdOrNum: bid.Hex(), Detail: false})
	if err != nil || len(ext.GetTransactions()) != 0 {
		t.Fatalf("by hex id (detail=false strips txs): %v %v", ext, err)
	}
	ext2, err := f.wallet.GetBlock(ctx, &api.BlockReq{IdOrNum: bid.Hex(), Detail: true})
	if err != nil || len(ext2.GetTransactions()) != 1 {
		t.Fatalf("by hex id detail: %v %v", ext2, err)
	}
	if _, err = f.wallet.GetBlock(ctx, &api.BlockReq{IdOrNum: "nope"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad IdOrNum: err=%v, want InvalidArgument", err)
	}
}

func TestBlockRanges(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	list, err := f.wallet.GetBlockByLimitNext(ctx, &api.BlockLimit{StartNum: 0, EndNum: 3})
	if err != nil || len(list.GetBlock()) != 3 {
		t.Fatalf("limitnext: %v %v", list, err)
	}
	ext, err := f.wallet.GetBlockByLimitNext2(ctx, &api.BlockLimit{StartNum: 1, EndNum: 3})
	if err != nil || len(ext.GetBlock()) != 2 || len(ext.Block[1].GetBlockid()) != 32 {
		t.Fatalf("limitnext2: %v %v", ext, err)
	}
	latest, err := f.wallet.GetBlockByLatestNum2(ctx, &api.NumberMessage{Num: 2})
	if err != nil || len(latest.GetBlock()) != 2 ||
		latest.Block[0].GetBlockHeader().GetRawData().GetNumber() != 1 ||
		latest.Block[1].GetBlockHeader().GetRawData().GetNumber() != 2 {
		t.Fatalf("latest2: %v %v", latest, err)
	}
	empty, err := f.wallet.GetBlockByLatestNum(ctx, &api.NumberMessage{Num: 0})
	if err != nil || len(empty.GetBlock()) != 0 {
		t.Fatalf("latest0: %v %v", empty, err)
	}
}

func TestBuilders(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	ext, err := f.wallet.CreateTransaction2(ctx, &core.TransferContract{
		OwnerAddress: f.addr.Bytes(), ToAddress: f.addr.Bytes(), Amount: 7,
	})
	if err != nil || ext.GetTransaction() == nil || len(ext.GetTxid()) != 32 || !ext.GetResult().GetResult() {
		t.Fatalf("create2: %v %v", ext, err)
	}
	// In-band builder error: nil gRPC error, Result false CONTRACT_VALIDATE_ERROR.
	f.fake.Update(func() {
		f.fake.Fail["CreateTransaction"] = backend.Errorf(backend.ErrInvalidTransaction, "bad transfer")
	})
	ext, err = f.wallet.CreateTransaction2(ctx, &core.TransferContract{
		OwnerAddress: f.addr.Bytes(), Amount: 7,
	})
	if err != nil || ext.GetResult().GetResult() || ext.GetResult().GetCode() != api.Return_CONTRACT_VALIDATE_ERROR {
		t.Fatalf("create2 err: %v %v", ext, err)
	}
	f.fake.Update(func() { f.fake.Fail["CreateTransaction"] = nil })

	ext, err = f.wallet.FreezeBalanceV2(ctx, &core.FreezeBalanceV2Contract{
		OwnerAddress: f.addr.Bytes(), FrozenBalance: 100,
	})
	if err != nil || ext.GetTransaction() == nil || !ext.GetResult().GetResult() {
		t.Fatalf("freezeV2: %v %v", ext, err)
	}
	ext, err = f.wallet.DeployContract(ctx, &core.CreateSmartContract{
		OwnerAddress: f.addr.Bytes(),
		NewContract:  &core.SmartContract{OriginAddress: f.addr.Bytes()},
	})
	if err != nil || ext.GetTransaction() == nil {
		t.Fatalf("deploy: %v %v", ext, err)
	}
	ext, err = f.wallet.TriggerContract(ctx, &core.TriggerSmartContract{
		OwnerAddress: f.addr.Bytes(), ContractAddress: f.addr.Bytes(), Data: []byte{1},
	})
	if err != nil || ext.GetTransaction() == nil {
		t.Fatalf("trigger: %v %v", ext, err)
	}
}

func TestTriggerConstantAndEstimate(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	req := &core.TriggerSmartContract{OwnerAddress: f.addr.Bytes(), ContractAddress: f.addr.Bytes()}

	var gotOpts []backend.CallOpts
	f.fake.ConstantFunc = func(_ context.Context, _ *core.TriggerSmartContract, opts backend.CallOpts) (*backend.SimResult, error) {
		gotOpts = append(gotOpts, opts)
		return backend.NewSimResult(nil, []byte{9, 9}, 100, 0, nil, core.Transaction_Result_SUCCESS, ""), nil
	}
	ext, err := f.wallet.TriggerConstantContract(ctx, req)
	if err != nil || !ext.GetResult().GetResult() || len(ext.GetConstantResult()) != 1 {
		t.Fatalf("constant ok: %v %v", ext, err)
	}
	// REVERT: Result true, ret FAILED.
	f.fake.ConstantFunc = func(_ context.Context, _ *core.TriggerSmartContract, _ backend.CallOpts) (*backend.SimResult, error) {
		return backend.NewSimResult(nil, nil, 0, 0, nil, core.Transaction_Result_REVERT, ""), nil
	}
	ext, err = f.wallet.TriggerConstantContract(ctx, req)
	if err != nil || !ext.GetResult().GetResult() || ext.GetTransaction().GetRet()[0].GetRet() != core.Transaction_Result_FAILED {
		t.Fatalf("constant revert: %v %v", ext.GetResult(), err)
	}
	// OUT_OF_ENERGY: Result false CONTRACT_EXE_ERROR.
	f.fake.ConstantFunc = func(_ context.Context, _ *core.TriggerSmartContract, _ backend.CallOpts) (*backend.SimResult, error) {
		return backend.NewSimResult(nil, nil, 0, 0, nil, core.Transaction_Result_OUT_OF_ENERGY, "out of energy"), nil
	}
	ext, err = f.wallet.TriggerConstantContract(ctx, req)
	if err != nil || ext.GetResult().GetResult() || ext.GetResult().GetCode() != api.Return_CONTRACT_EXE_ERROR {
		t.Fatalf("constant ooe: %v %v", ext.GetResult(), err)
	}
	// Estimate.
	f.fake.ConstantFunc = func(_ context.Context, _ *core.TriggerSmartContract, opts backend.CallOpts) (*backend.SimResult, error) {
		gotOpts = append(gotOpts, opts)
		return backend.NewSimResult(nil, nil, 42000, 0, nil, core.Transaction_Result_SUCCESS, ""), nil
	}
	msg, err := f.wallet.EstimateEnergy(ctx, req)
	if err != nil || msg.GetEnergyRequired() != 42000 || !msg.GetResult().GetResult() {
		t.Fatalf("estimate: %v %v", msg, err)
	}
	if !gotOpts[len(gotOpts)-1].Estimate {
		t.Fatalf("estimate opt not captured: %+v", gotOpts)
	}
	// Solidity constant call carries Solid=true.
	if _, err = f.solidity.TriggerConstantContract(ctx, req); err != nil {
		t.Fatal(err)
	}
	if !gotOpts[len(gotOpts)-1].Solid {
		t.Fatalf("solid opt not set: %+v", gotOpts[len(gotOpts)-1])
	}
}

func TestBroadcast(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	ret, err := f.wallet.BroadcastTransaction(ctx, f.tx1)
	if err != nil || !ret.GetResult() {
		t.Fatalf("broadcast ok: %v %v", ret, err)
	}
	ret, err = f.wallet.BroadcastTransaction(ctx, &core.Transaction{})
	if err != nil || ret.GetResult() {
		t.Fatalf("broadcast empty: %v %v", ret, err)
	}
	// BroadcastHex on the server object (not a proto RPC).
	raw, err := proto.Marshal(f.tx2)
	if err != nil {
		t.Fatal(err)
	}
	ret, err = f.srv.BroadcastHex(ctx, "0x"+hex.EncodeToString(raw))
	if err != nil || !ret.GetResult() {
		t.Fatalf("BroadcastHex: %v %v", ret, err)
	}
	ret, err = f.srv.BroadcastHex(ctx, "zz")
	if err != nil || ret.GetResult() {
		t.Fatalf("BroadcastHex bad: %v %v", ret, err)
	}
}

func TestAssetsAndPrices(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	list, err := f.wallet.GetAssetIssueList(ctx, &api.EmptyMessage{})
	if err != nil || len(list.GetAssetIssue()) != 3 {
		t.Fatalf("list: %v %v", list, err)
	}
	one, err := f.wallet.GetAssetIssueByName(ctx, &api.BytesMessage{Value: []byte("BBB")})
	if err != nil || one.GetId() != "1000002" {
		t.Fatalf("byName: %v %v", one, err)
	}
	page, err := f.wallet.GetPaginatedAssetIssueList(ctx, &api.PaginatedMessage{Offset: 1, Limit: 1})
	if err != nil || len(page.GetAssetIssue()) != 1 || page.AssetIssue[0].GetId() != "1000002" {
		t.Fatalf("paginated: %v %v", page, err)
	}
	prices, err := f.wallet.GetEnergyPrices(ctx, &api.EmptyMessage{})
	if err != nil || !strings.Contains(prices.GetPrices(), ":420") {
		t.Fatalf("prices: %v %v", prices, err)
	}
}

func TestSolidity(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	ext, err := f.solidity.GetNowBlock2(ctx, &api.EmptyMessage{})
	if err != nil || ext.GetBlockHeader().GetRawData().GetNumber() != 1 {
		t.Fatalf("solid now: %v %v", ext, err)
	}
	ext, err = f.solidity.GetBlockByNum2(ctx, &api.NumberMessage{Num: 2})
	if err != nil || ext.GetBlockid() != nil {
		t.Fatalf("solid above: %v %v, want empty extention", ext, err)
	}
	ext, err = f.wallet.GetBlockByNum2(ctx, &api.NumberMessage{Num: 2})
	if err != nil || len(ext.GetBlockid()) != 32 {
		t.Fatalf("wallet above solid: %v %v", ext, err)
	}
	// Solidity info-by-block-num gates on solid height.
	infos, err := f.solidity.GetTransactionInfoByBlockNum(ctx, &api.NumberMessage{Num: 2})
	if err != nil || len(infos.GetTransactionInfo()) != 0 {
		t.Fatalf("solid infos above: %v %v", infos, err)
	}
	infos, err = f.solidity.GetTransactionInfoByBlockNum(ctx, &api.NumberMessage{Num: 1})
	if err != nil || len(infos.GetTransactionInfo()) != 1 {
		t.Fatalf("solid infos at: %v %v", infos, err)
	}
}

func TestPaginateOverflow(t *testing.T) {
	f := setup(t)
	list, err := f.wallet.GetPaginatedAssetIssueList(context.Background(),
		&api.PaginatedMessage{Offset: 1, Limit: math.MaxInt64})
	if err != nil || len(list.GetAssetIssue()) != 2 {
		t.Fatalf("overflow paginate: %v %v", list, err)
	}
}

func TestNilBackendResults(t *testing.T) {
	f := setup(t)
	f.fake.Update(func() {
		f.fake.BroadcastFunc = func(context.Context, *core.Transaction) (*backend.BroadcastResult, error) { return nil, nil }
		f.fake.ConstantFunc = func(context.Context, *core.TriggerSmartContract, backend.CallOpts) (*backend.SimResult, error) {
			return nil, nil
		}
	})
	ctx := context.Background()
	ret, err := f.wallet.BroadcastTransaction(ctx, f.tx1)
	if err != nil || ret.GetResult() {
		t.Fatalf("nil broadcast: %v %v", ret, err)
	}
	ext, err := f.wallet.TriggerConstantContract(ctx, &core.TriggerSmartContract{})
	if err != nil || ext.GetResult().GetResult() {
		t.Fatalf("nil constant: %v %v", ext, err)
	}
	est, err := f.wallet.EstimateEnergy(ctx, &core.TriggerSmartContract{})
	if err != nil || est.GetResult().GetResult() {
		t.Fatalf("nil estimate: %v %v", est, err)
	}
}

// P1-5: GetAccountBalance never labels the head balance with a historical
// block identifier: nil/head identifiers succeed with the head identifier,
// a mismatched hash is InvalidArgument, a historical height is Unavailable.
func TestGetAccountBalanceBlockIdentifier(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	headBlk := f.fake.Blocks[2]
	headID, err := tronjson.BlockID(headBlk.GetBlockHeader())
	if err != nil {
		t.Fatal(err)
	}
	blk1ID, err := tronjson.BlockID(f.fake.Blocks[1].GetBlockHeader())
	if err != nil {
		t.Fatal(err)
	}
	wrong := make([]byte, 32)
	copy(wrong, headID[:])
	wrong[31] ^= 0xff
	mkReq := func(bi *core.BlockBalanceTrace_BlockIdentifier) *core.AccountBalanceRequest {
		return &core.AccountBalanceRequest{
			AccountIdentifier: &core.AccountIdentifier{Address: f.addr.Bytes()},
			BlockIdentifier:   bi,
		}
	}
	// nil identifier -> head balance labelled with the head block.
	resp, err := f.srv.GetAccountBalance(ctx, mkReq(nil))
	if err != nil {
		t.Fatalf("nil identifier: %v", err)
	}
	if resp.GetBalance() != 12345 || resp.GetBlockIdentifier().GetNumber() != 2 || string(resp.GetBlockIdentifier().GetHash()) != string(headID[:]) {
		t.Fatalf("nil identifier resp=%+v ident=%+v", resp, resp.GetBlockIdentifier())
	}
	// Explicit head number (with and without hash) -> same head answer.
	for _, bi := range []*core.BlockBalanceTrace_BlockIdentifier{
		{Number: 2, Hash: headID[:]},
		{Number: 2},
		{Hash: headID[:]}, // hash-only
	} {
		resp, err := f.srv.GetAccountBalance(ctx, mkReq(bi))
		if err != nil || resp.GetBalance() != 12345 || resp.GetBlockIdentifier().GetNumber() != 2 {
			t.Fatalf("head ident %+v: resp=%+v err=%v", bi, resp, err)
		}
	}
	// Mismatched hash -> InvalidArgument.
	for _, bi := range []*core.BlockBalanceTrace_BlockIdentifier{
		{Number: 2, Hash: wrong},
		{Number: 1, Hash: wrong},
		{Hash: wrong},
	} {
		if _, err := f.srv.GetAccountBalance(ctx, mkReq(bi)); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("mismatched hash %+v: err=%v code=%s, want InvalidArgument", bi, err, status.Code(err))
		}
	}
	// Historical height (matching hash or not supplied) -> Unavailable.
	for _, bi := range []*core.BlockBalanceTrace_BlockIdentifier{
		{Number: 1},
		{Number: 1, Hash: blk1ID[:]},
		{Number: 0, Hash: blk1ID[:]},
	} {
		if _, err := f.srv.GetAccountBalance(ctx, mkReq(bi)); status.Code(err) != codes.Unavailable {
			t.Fatalf("historical %+v: err=%v code=%s, want Unavailable", bi, err, status.Code(err))
		}
	}
}

func TestDatabaseBlockReference(t *testing.T) {
	f := setup(t)
	ref, err := f.database.GetBlockReference(context.Background(), &api.EmptyMessage{})
	if err != nil || ref.GetBlockNum() != 2 || len(ref.GetBlockHash()) != 8 {
		t.Fatalf("ref: %v %v", ref, err)
	}
	head, err := f.database.GetNowBlock(context.Background(), &api.EmptyMessage{})
	if err != nil || head.GetBlockHeader().GetRawData().GetNumber() != 2 {
		t.Fatalf("db now: %v %v", head, err)
	}
}

func TestGetAccountByIDUsesOnlyTheID(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.fake.Accounts[f.addr].AccountId = []byte("Some-Id-1")
	for _, call := range []func(context.Context, *core.Account, ...grpc.CallOption) (*core.Account, error){
		f.wallet.GetAccountById, f.solidity.GetAccountById,
	} {
		a, err := call(ctx, &core.Account{AccountId: []byte("some-id-1")})
		if err != nil || len(a.Address) == 0 {
			t.Fatal(a, err)
		}
		a, err = call(ctx, &core.Account{Address: f.addr.Bytes()})
		if err != nil || len(a.Address) != 0 {
			t.Fatalf("address was used instead of the id: %v %v", a, err)
		}
	}
}
