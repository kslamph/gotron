package trngrpc

// Regression tests for the Wallet and WalletSolidity services. Expected
// behaviour follows java-tron (RpcApiService, Wallet) and the proto contracts.
// Where gotron deliberately differs (package doc: not-found is an empty
// message) that convention is asserted; other known differences are not pinned.

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// argBackend makes answers depend on the arguments FakeBackend ignores, so a
// dropped or swapped argument changes the response.
type argBackend struct{ *backend.FakeBackend }

const solidBalance = 777

func (b argBackend) GetAccount(ctx context.Context, a tron.Address, solid bool) (*core.Account, error) {
	acct, err := b.FakeBackend.GetAccount(ctx, a, solid)
	if err == nil && solid {
		acct.Balance = solidBalance
	}
	return acct, err
}

func (b argBackend) GetAccountByID(ctx context.Context, id []byte, solid bool) (*core.Account, error) {
	acct, err := b.FakeBackend.GetAccountByID(ctx, id, solid)
	if err == nil && solid {
		acct.Balance = solidBalance
	}
	return acct, err
}

func (b argBackend) GetCanDelegatedMaxSize(ctx context.Context, a tron.Address, typ int32, solid bool) (int64, error) {
	n, err := b.FakeBackend.GetCanDelegatedMaxSize(ctx, a, typ, solid)
	return n + int64(typ)*1000, err
}

func (b argBackend) GetCanWithdrawUnfreezeAmount(ctx context.Context, a tron.Address, ts int64, solid bool) (int64, error) {
	n, err := b.FakeBackend.GetCanWithdrawUnfreezeAmount(ctx, a, ts, solid)
	return n + ts, err
}

type regFixture struct {
	*fixture
	w  api.WalletClient
	s  api.WalletSolidityClient
	id tron.Address // second address, distinct from fixture.addr

	blk1, blk2 *core.Block
}

func regAddr(b byte) tron.Address {
	return tron.MustParseHex("41" + strings.Repeat(hex.EncodeToString([]byte{b}), 20))
}

// sha256 of raw_data is the txID; the block ID is sha256 of the raw header with
// the first 8 bytes replaced by the height (java-tron BlockCapsule.BlockId).
func wantTxID(t *testing.T, tx *core.Transaction) []byte {
	t.Helper()
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(tx.GetRawData())
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(raw)
	return h[:]
}

func wantBlockID(t *testing.T, b *core.Block) []byte {
	t.Helper()
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(b.GetBlockHeader().GetRawData())
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(raw)
	binary.BigEndian.PutUint64(h[:8], uint64(b.GetBlockHeader().GetRawData().GetNumber()))
	return h[:]
}

func wantExt(t *testing.T, b *core.Block) *api.BlockExtention {
	t.Helper()
	e := &api.BlockExtention{BlockHeader: b.GetBlockHeader(), Blockid: wantBlockID(t, b)}
	for _, tx := range b.GetTransactions() {
		e.Transactions = append(e.Transactions, &api.TransactionExtention{Transaction: tx, Txid: wantTxID(t, tx)})
	}
	return e
}

// normExt drops the per-transaction result. java-tron's block2Extention sets a
// SUCCESS result on each transaction and gotron does not; neither is pinned.
func normExt(m proto.Message) proto.Message {
	switch v := m.(type) {
	case *api.BlockExtention:
		for _, tx := range v.GetTransactions() {
			tx.Result = nil
		}
	case *api.BlockListExtention:
		for _, b := range v.GetBlock() {
			normExt(b)
		}
	}
	return m
}

// setupReg seeds head (height 2, three txs) and solid (height 1, two txs) data
// that differ, and serves it through argBackend.
func setupReg(t *testing.T) *regFixture {
	t.Helper()
	f := &regFixture{fixture: setup(t), id: regAddr(0x33)}
	fake := f.fake
	f.blk1 = mkBlock(1, f.tx1, mkTx(t, 11))
	f.blk2 = mkBlock(2, f.tx2, mkTx(t, 21), mkTx(t, 22))
	fake.Update(func() {
		fake.Blocks = []*core.Block{fake.Blocks[0], f.blk1, f.blk2}
		for i, b := range []*core.Block{f.blk1, f.blk2} {
			for _, tx := range b.Transactions {
				id := tron.TxID(wantTxID(t, tx))
				fake.Txs[id] = tx
				fake.Infos[id] = &core.TransactionInfo{Id: id.Bytes(), BlockNumber: int64(i + 1), Fee: int64(100 + i)}
			}
		}
		fake.Accounts[f.addr].AccountId = []byte("account-one")
		fake.Info = &core.NodeInfo{BeginSyncNum: 31, CurrentConnectCount: 7}
		fake.Nodes = []*api.Node{{Address: &api.Address{Host: []byte("192.0.2.1"), Port: 18888}}}
		fake.Params = []*core.ChainParameters_ChainParameter{
			{Key: "getCreateAccountFee", Value: 5},
			{Key: "getTransactionFee", Value: 1000},
			{Key: "getEnergyFee", Value: 210},
			{Key: "getMemoFee", Value: 1_000_000},
		}
		fake.Resources[f.addr] = &api.AccountResourceMessage{EnergyLimit: 41, FreeNetLimit: 600}
		fake.Nets[f.addr] = &api.AccountNetMessage{NetUsed: 17, NetLimit: 900}
		fake.Delegated[[2]tron.Address{f.addr, f.id}] = &api.DelegatedResourceList{
			DelegatedResource: []*core.DelegatedResource{{From: f.addr.Bytes(), To: f.id.Bytes(), FrozenBalanceForEnergy: 55}}}
		fake.DelegatedIndex[f.addr] = &core.DelegatedResourceAccountIndex{Account: f.addr.Bytes(), ToAccounts: [][]byte{f.id.Bytes()}}
		fake.CanDelegate[f.addr] = 61
		fake.UnfreezeCount[f.addr] = 29
		fake.WithdrawAmount[f.addr] = 4000
		fake.Contracts[f.addr] = &core.SmartContract{Name: "deploy-record", Bytecode: []byte{1, 2}}
		fake.ContractInfos[f.addr] = &core.SmartContractDataWrapper{Runtimecode: []byte{3, 4}}
		// Ordered by name, as java-tron's paginated asset list is.
		fake.Assets = []*core.AssetIssueContract{
			{Id: "1000001", Name: []byte("AAA"), OwnerAddress: f.addr.Bytes()},
			{Id: "1000002", Name: []byte("BBB"), OwnerAddress: f.id.Bytes()},
			{Id: "1000003", Name: []byte("CCC"), OwnerAddress: f.addr.Bytes()},
			{Id: "1000004", Name: []byte("DDD"), OwnerAddress: f.id.Bytes()},
		}
		// Ordered by descending votes, as java-tron's paginated witness list is.
		for i, votes := range []int64{400, 300, 200, 100} {
			fake.Witnesses = append(fake.Witnesses, &core.Witness{Address: regAddr(byte(0x50 + i)).Bytes(), VoteCount: votes})
			fake.Proposals = append(fake.Proposals, &core.Proposal{ProposalId: int64(i + 1), ProposerAddress: f.addr.Bytes(), ExpirationTime: votes})
		}
		fake.Rewards[f.addr] = 8800
		fake.Brokerages[f.addr] = 20
	})

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	RegisterWalletServers(srv, argBackend{fake})
	RegisterSolidityServer(srv, argBackend{fake})
	go srv.Serve(lis) //nolint:errcheck
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(); srv.Stop() })
	f.w, f.s = api.NewWalletClient(conn), api.NewWalletSolidityClient(conn)
	return f
}

type regCall func() (proto.Message, error)

// bind fixes the request of a generated client method.
func bind[Q any, R proto.Message](m func(context.Context, Q, ...grpc.CallOption) (R, error), q Q) regCall {
	return func() (proto.Message, error) { return m(context.Background(), q) }
}

// readCase is one read RPC: its answer on seeded data and the backend methods
// whose failures it must surface.
type readCase struct {
	name     string
	call     regCall
	want     proto.Message
	backends []string
	// skipNotFound: java-tron does not answer a miss with an empty message.
	skipNotFound bool
}

func readCases(t *testing.T, f *regFixture) []readCase {
	t.Helper()
	w, s, a := f.w, f.s, f.addr.Bytes()
	empty := &api.EmptyMessage{}
	num := func(n int64) *api.NumberMessage { return &api.NumberMessage{Num: n} }
	bytesMsg := func(b []byte) *api.BytesMessage { return &api.BytesMessage{Value: b} }
	acct := &core.Account{Address: a}
	byID := &core.Account{AccountId: []byte("account-one")}
	headAcct := &core.Account{Address: a, AccountId: byID.AccountId, Balance: 12345}
	solidAcct := &core.Account{Address: a, AccountId: byID.AccountId, Balance: solidBalance}
	tx1ID, tx2ID := wantTxID(t, f.tx1), wantTxID(t, f.tx2)
	info := func(id []byte) *core.TransactionInfo { return f.fake.Infos[tron.TxID(id)] }
	infoList := func(b *core.Block) *api.TransactionInfoList {
		ids := [][]byte{}
		for _, tx := range b.Transactions {
			ids = append(ids, wantTxID(t, tx))
		}
		// FakeBackend orders receipts by transaction ID.
		for i := range ids {
			for j := i + 1; j < len(ids); j++ {
				if string(ids[j]) < string(ids[i]) {
					ids[i], ids[j] = ids[j], ids[i]
				}
			}
		}
		l := &api.TransactionInfoList{}
		for _, id := range ids {
			l.TransactionInfo = append(l.TransactionInfo, info(id))
		}
		return l
	}

	assets := f.fake.Assets
	assetList := func(i ...int) *api.AssetIssueList {
		l := &api.AssetIssueList{}
		for _, n := range i {
			l.AssetIssue = append(l.AssetIssue, assets[n])
		}
		return l
	}
	wits := &api.WitnessList{Witnesses: f.fake.Witnesses}
	witPage := &api.WitnessList{Witnesses: f.fake.Witnesses[1:3]}
	page := &api.PaginatedMessage{Offset: 1, Limit: 2}
	deleg := &api.DelegatedResourceMessage{FromAddress: a, ToAddress: f.id.Bytes()}
	delegList := f.fake.Delegated[[2]tron.Address{f.addr, f.id}]
	delegIdx := f.fake.DelegatedIndex[f.addr]
	maxReq := &api.CanDelegatedMaxSizeRequestMessage{OwnerAddress: a, Type: 1}
	maxWant := &api.CanDelegatedMaxSizeResponseMessage{MaxSize: 1061}
	cntReq := &api.GetAvailableUnfreezeCountRequestMessage{OwnerAddress: a}
	cntWant := &api.GetAvailableUnfreezeCountResponseMessage{Count: 29}
	wdReq := &api.CanWithdrawUnfreezeAmountRequestMessage{OwnerAddress: a, Timestamp: 3}
	wdWant := &api.CanWithdrawUnfreezeAmountResponseMessage{Amount: 4003}
	blocks12 := []*core.Block{f.blk1, f.blk2}
	list12 := &api.BlockList{Block: blocks12}
	listExt12 := &api.BlockListExtention{Block: []*api.BlockExtention{wantExt(t, f.blk1), wantExt(t, f.blk2)}}
	blk2NoTx := wantExt(t, f.blk2)
	blk2NoTx.Transactions = nil

	nb, bn, assetsB := []string{"NowBlock"}, []string{"BlockByNum"}, []string{"ListAssetIssues"}
	wit := []string{"ListWitnesses"}
	prop := []string{"ListProposals"}

	cases := []readCase{
		// Accounts: the solidity service must ask for the solid view.
		{name: "GetAccount", call: bind(w.GetAccount, acct), want: headAcct, backends: []string{"GetAccount"}},
		{name: "solidity/GetAccount", call: bind(s.GetAccount, acct), want: solidAcct, backends: []string{"GetAccount"}},
		{name: "GetAccountById", call: bind(w.GetAccountById, byID), want: headAcct, backends: []string{"GetAccountByID"}},
		{name: "solidity/GetAccountById", call: bind(s.GetAccountById, byID), want: solidAcct, backends: []string{"GetAccountByID"}},
		{name: "GetAccountNet", call: bind(w.GetAccountNet, acct), want: f.fake.Nets[f.addr], backends: []string{"GetAccountNet"}},
		{name: "GetAccountResource", call: bind(w.GetAccountResource, acct), want: f.fake.Resources[f.addr], backends: []string{"GetAccountResource"}},

		{name: "GetNodeInfo", call: bind(w.GetNodeInfo, empty), want: f.fake.Info, backends: []string{"NodeInfo"}},
		{name: "ListNodes", call: bind(w.ListNodes, empty), want: &api.NodeList{Nodes: f.fake.Nodes}, backends: []string{"ListNodes"}},
		{name: "GetChainParameters", call: bind(w.GetChainParameters, empty), want: &core.ChainParameters{ChainParameter: f.fake.Params}, backends: []string{"ChainParameters"}},

		// Blocks: head is height 2, solid is height 1.
		{name: "GetNowBlock", call: bind(w.GetNowBlock, empty), want: f.blk2, backends: nb},
		{name: "solidity/GetNowBlock", call: bind(s.GetNowBlock, empty), want: f.blk1, backends: nb},
		{name: "GetNowBlock2", call: bind(w.GetNowBlock2, empty), want: wantExt(t, f.blk2), backends: nb},
		{name: "solidity/GetNowBlock2", call: bind(s.GetNowBlock2, empty), want: wantExt(t, f.blk1), backends: nb},
		{name: "GetBlockByNum", call: bind(w.GetBlockByNum, num(2)), want: f.blk2, backends: bn},
		{name: "solidity/GetBlockByNum", call: bind(s.GetBlockByNum, num(1)), want: f.blk1, backends: bn},
		{name: "GetBlockByNum2", call: bind(w.GetBlockByNum2, num(2)), want: wantExt(t, f.blk2), backends: bn},
		{name: "solidity/GetBlockByNum2", call: bind(s.GetBlockByNum2, num(1)), want: wantExt(t, f.blk1), backends: bn},
		{name: "GetBlockById", call: bind(w.GetBlockById, bytesMsg(wantBlockID(t, f.blk1))), want: f.blk1, backends: []string{"BlockByID"}},
		{name: "GetBlock/num", call: bind(w.GetBlock, &api.BlockReq{IdOrNum: "2", Detail: true}), want: wantExt(t, f.blk2), backends: bn},
		{name: "GetBlock/num no detail", call: bind(w.GetBlock, &api.BlockReq{IdOrNum: "2"}), want: blk2NoTx, backends: bn},
		{name: "GetBlock/id", call: bind(w.GetBlock, &api.BlockReq{IdOrNum: hex.EncodeToString(wantBlockID(t, f.blk2)), Detail: true}), want: wantExt(t, f.blk2), backends: []string{"BlockByID"}},
		{name: "solidity/GetBlock/num", call: bind(s.GetBlock, &api.BlockReq{IdOrNum: "1", Detail: true}), want: wantExt(t, f.blk1), backends: bn},
		// A block exactly at the solid height is solid.
		{name: "solidity/GetBlock/id", call: bind(s.GetBlock, &api.BlockReq{IdOrNum: hex.EncodeToString(wantBlockID(t, f.blk1)), Detail: true}), want: wantExt(t, f.blk1), backends: []string{"BlockByID", "NowBlock"}},
		{name: "GetBlockByLimitNext", call: bind(w.GetBlockByLimitNext, &api.BlockLimit{StartNum: 1, EndNum: 3}), want: list12, backends: []string{"BlocksByRange"}},
		{name: "GetBlockByLimitNext2", call: bind(w.GetBlockByLimitNext2, &api.BlockLimit{StartNum: 1, EndNum: 3}), want: listExt12, backends: []string{"BlocksByRange"}},
		{name: "GetBlockByLatestNum", call: bind(w.GetBlockByLatestNum, num(2)), want: list12, backends: []string{"NowBlock", "BlocksByRange"}},
		{name: "GetBlockByLatestNum2", call: bind(w.GetBlockByLatestNum2, num(2)), want: listExt12, backends: []string{"NowBlock", "BlocksByRange"}},
		// java-tron answers -1 for a missing block.
		{name: "GetTransactionCountByBlockNum", call: bind(w.GetTransactionCountByBlockNum, num(2)), want: num(3), backends: bn, skipNotFound: true},
		{name: "solidity/GetTransactionCountByBlockNum", call: bind(s.GetTransactionCountByBlockNum, num(1)), want: num(2), backends: bn, skipNotFound: true},

		// Transactions.
		{name: "GetTransactionById", call: bind(w.GetTransactionById, bytesMsg(tx2ID)), want: f.tx2, backends: []string{"TransactionByID"}},
		{name: "solidity/GetTransactionById", call: bind(s.GetTransactionById, bytesMsg(tx1ID)), want: f.tx1, backends: []string{"TransactionByID"}},
		{name: "GetTransactionInfoById", call: bind(w.GetTransactionInfoById, bytesMsg(tx2ID)), want: info(tx2ID), backends: []string{"TransactionInfoByID"}},
		{name: "solidity/GetTransactionInfoById", call: bind(s.GetTransactionInfoById, bytesMsg(tx1ID)), want: info(tx1ID), backends: []string{"TransactionInfoByID"}},
		{name: "GetTransactionInfoByBlockNum", call: bind(w.GetTransactionInfoByBlockNum, num(2)), want: infoList(f.blk2), backends: []string{"TransactionInfosByBlockNum"}},
		{name: "solidity/GetTransactionInfoByBlockNum", call: bind(s.GetTransactionInfoByBlockNum, num(1)), want: infoList(f.blk1), backends: []string{"BlockByNum", "TransactionInfosByBlockNum"}},

		{name: "GetContract", call: bind(w.GetContract, bytesMsg(a)), want: f.fake.Contracts[f.addr], backends: []string{"GetContract"}},
		{name: "GetContractInfo", call: bind(w.GetContractInfo, bytesMsg(a)), want: f.fake.ContractInfos[f.addr], backends: []string{"GetContractInfo"}},
		{name: "GetContract/evm address", call: bind(w.GetContract, bytesMsg(f.addr.EVM().Bytes())), want: f.fake.Contracts[f.addr], backends: []string{"GetContract"}},

		{name: "GetAssetIssueByAccount", call: bind(w.GetAssetIssueByAccount, &core.Account{Address: f.id.Bytes()}), want: assetList(1, 3), backends: assetsB},
	}

	// RPCs served identically by both services.
	type client interface {
		GetAssetIssueList(context.Context, *api.EmptyMessage, ...grpc.CallOption) (*api.AssetIssueList, error)
		GetPaginatedAssetIssueList(context.Context, *api.PaginatedMessage, ...grpc.CallOption) (*api.AssetIssueList, error)
		GetAssetIssueByName(context.Context, *api.BytesMessage, ...grpc.CallOption) (*core.AssetIssueContract, error)
		GetAssetIssueListByName(context.Context, *api.BytesMessage, ...grpc.CallOption) (*api.AssetIssueList, error)
		GetAssetIssueById(context.Context, *api.BytesMessage, ...grpc.CallOption) (*core.AssetIssueContract, error)
		ListWitnesses(context.Context, *api.EmptyMessage, ...grpc.CallOption) (*api.WitnessList, error)
		GetPaginatedNowWitnessList(context.Context, *api.PaginatedMessage, ...grpc.CallOption) (*api.WitnessList, error)
		GetDelegatedResourceV2(context.Context, *api.DelegatedResourceMessage, ...grpc.CallOption) (*api.DelegatedResourceList, error)
		GetDelegatedResourceAccountIndexV2(context.Context, *api.BytesMessage, ...grpc.CallOption) (*core.DelegatedResourceAccountIndex, error)
		GetCanDelegatedMaxSize(context.Context, *api.CanDelegatedMaxSizeRequestMessage, ...grpc.CallOption) (*api.CanDelegatedMaxSizeResponseMessage, error)
		GetAvailableUnfreezeCount(context.Context, *api.GetAvailableUnfreezeCountRequestMessage, ...grpc.CallOption) (*api.GetAvailableUnfreezeCountResponseMessage, error)
		GetCanWithdrawUnfreezeAmount(context.Context, *api.CanWithdrawUnfreezeAmountRequestMessage, ...grpc.CallOption) (*api.CanWithdrawUnfreezeAmountResponseMessage, error)
		GetRewardInfo(context.Context, *api.BytesMessage, ...grpc.CallOption) (*api.NumberMessage, error)
		GetBrokerageInfo(context.Context, *api.BytesMessage, ...grpc.CallOption) (*api.NumberMessage, error)
	}
	for prefix, c := range map[string]client{"": w, "solidity/": s} {
		cases = append(cases,
			readCase{name: prefix + "GetAssetIssueList", call: bind(c.GetAssetIssueList, empty), want: assetList(0, 1, 2, 3), backends: assetsB},
			readCase{name: prefix + "GetPaginatedAssetIssueList", call: bind(c.GetPaginatedAssetIssueList, page), want: assetList(1, 2), backends: assetsB},
			readCase{name: prefix + "GetAssetIssueByName", call: bind(c.GetAssetIssueByName, bytesMsg([]byte("CCC"))), want: assets[2], backends: assetsB},
			readCase{name: prefix + "GetAssetIssueListByName", call: bind(c.GetAssetIssueListByName, bytesMsg([]byte("BBB"))), want: assetList(1), backends: assetsB},
			readCase{name: prefix + "GetAssetIssueById", call: bind(c.GetAssetIssueById, bytesMsg([]byte("1000004"))), want: assets[3], backends: []string{"GetAssetIssueByID"}},
			readCase{name: prefix + "ListWitnesses", call: bind(c.ListWitnesses, empty), want: wits, backends: wit},
			readCase{name: prefix + "GetPaginatedNowWitnessList", call: bind(c.GetPaginatedNowWitnessList, page), want: witPage, backends: wit},
			readCase{name: prefix + "GetDelegatedResourceV2", call: bind(c.GetDelegatedResourceV2, deleg), want: delegList, backends: []string{"GetDelegatedResourceV2"}},
			readCase{name: prefix + "GetDelegatedResourceAccountIndexV2", call: bind(c.GetDelegatedResourceAccountIndexV2, bytesMsg(a)), want: delegIdx, backends: []string{"GetDelegatedResourceAccountIndexV2"}},
			readCase{name: prefix + "GetCanDelegatedMaxSize", call: bind(c.GetCanDelegatedMaxSize, maxReq), want: maxWant, backends: []string{"GetCanDelegatedMaxSize"}},
			readCase{name: prefix + "GetAvailableUnfreezeCount", call: bind(c.GetAvailableUnfreezeCount, cntReq), want: cntWant, backends: []string{"GetAvailableUnfreezeCount"}},
			readCase{name: prefix + "GetCanWithdrawUnfreezeAmount", call: bind(c.GetCanWithdrawUnfreezeAmount, wdReq), want: wdWant, backends: []string{"GetCanWithdrawUnfreezeAmount"}},
			readCase{name: prefix + "GetRewardInfo", call: bind(c.GetRewardInfo, bytesMsg(a)), want: num(8800), backends: []string{"GetReward"}},
			readCase{name: prefix + "GetBrokerageInfo", call: bind(c.GetBrokerageInfo, bytesMsg(a)), want: num(20), backends: []string{"GetBrokerage"}},
		)
	}

	return append(cases,
		readCase{name: "ListProposals", call: bind(w.ListProposals, empty), want: &api.ProposalList{Proposals: f.fake.Proposals}, backends: prop},
		readCase{name: "GetPaginatedProposalList", call: bind(w.GetPaginatedProposalList, page), want: &api.ProposalList{Proposals: f.fake.Proposals[1:3]}, backends: prop},
		// java-tron keys proposals by the 8-byte big-endian ID.
		readCase{name: "GetProposalById", call: bind(w.GetProposalById, bytesMsg(binary.BigEndian.AppendUint64(nil, 3))), want: f.fake.Proposals[2], backends: []string{"GetProposalByID"}},
	)
}

func TestRegressionReads(t *testing.T) {
	f := setupReg(t)
	for _, c := range readCases(t, f) {
		t.Run(c.name, func(t *testing.T) {
			got, err := c.call()
			if err != nil || !proto.Equal(normExt(got), c.want) {
				t.Fatalf("got %v, err %v\nwant %v", got, err, c.want)
			}
			empty := c.want.ProtoReflect().New().Interface()
			for _, method := range c.backends {
				for _, inject := range []struct {
					err  error
					code codes.Code
				}{
					{backend.Errorf(backend.ErrNotFound, "gone"), codes.OK},
					{backend.ErrUnsupportedInFollowerMode, codes.Unavailable},
					{errors.New("disk failure"), codes.Internal},
				} {
					if inject.code == codes.OK && c.skipNotFound {
						continue
					}
					f.fake.Update(func() { f.fake.Fail[method] = inject.err })
					got, err := c.call()
					f.fake.Update(func() { delete(f.fake.Fail, method) })
					if status.Code(err) != inject.code {
						t.Errorf("%s fails with %v: code %v, want %v (got %v)", method, inject.err, status.Code(err), inject.code, got)
					} else if inject.code == codes.OK && !proto.Equal(got, empty) {
						t.Errorf("%s not found: got %v, want empty message", method, got)
					}
				}
			}
		})
	}
}

// Data above the solid height must never come out of WalletSolidity, and a
// miss on a seeded fake is an empty message, not someone else's record.
func TestRegressionEmptyAnswers(t *testing.T) {
	f := setupReg(t)
	other := &core.Account{Address: regAddr(0x77).Bytes()}
	o := &api.BytesMessage{Value: other.Address}
	unknown := &api.BytesMessage{Value: make([]byte, 32)}
	above := &api.BytesMessage{Value: wantTxID(t, f.tx2)}
	proposal := func(v []byte) *api.BytesMessage { return &api.BytesMessage{Value: v} }
	block := func(s string) *api.BlockReq { return &api.BlockReq{IdOrNum: s, Detail: true} }
	name := func(s string) *api.BytesMessage { return &api.BytesMessage{Value: []byte(s)} }

	for name, call := range map[string]regCall{
		"solid block above":     bind(f.s.GetBlockByNum, &api.NumberMessage{Num: 2}),
		"solid block2 above":    bind(f.s.GetBlockByNum2, &api.NumberMessage{Num: 2}),
		"solid GetBlock num":    bind(f.s.GetBlock, block("2")),
		"solid tx above":        bind(f.s.GetTransactionById, above),
		"solid info above":      bind(f.s.GetTransactionInfoById, above),
		"solid infos above":     bind(f.s.GetTransactionInfoByBlockNum, &api.NumberMessage{Num: 2}),
		"negative block":        bind(f.w.GetBlockByNum, &api.NumberMessage{Num: -1}),
		"negative block2":       bind(f.w.GetBlockByNum2, &api.NumberMessage{Num: -1}),
		"block beyond head":     bind(f.w.GetBlockByNum2, &api.NumberMessage{Num: 3}),
		"unknown block id":      bind(f.w.GetBlockById, unknown),
		"unknown tx":            bind(f.w.GetTransactionById, unknown),
		"unknown tx info":       bind(f.w.GetTransactionInfoById, unknown),
		"account":               bind(f.w.GetAccount, other),
		"account net":           bind(f.w.GetAccountNet, other),
		"account resource":      bind(f.w.GetAccountResource, other),
		"contract":              bind(f.w.GetContract, o),
		"contract info":         bind(f.w.GetContractInfo, o),
		"delegation reversed":   bind(f.w.GetDelegatedResourceV2, &api.DelegatedResourceMessage{FromAddress: f.id.Bytes(), ToAddress: f.addr.Bytes()}),
		"delegation index":      bind(f.w.GetDelegatedResourceAccountIndexV2, o),
		"asset by account":      bind(f.w.GetAssetIssueByAccount, other),
		"asset by name":         bind(f.w.GetAssetIssueByName, name("CC")),
		"asset by name, case":   bind(f.w.GetAssetIssueByName, name("ccc")),
		"asset list by name":    bind(f.w.GetAssetIssueListByName, name("CC")),
		"asset by id":           bind(f.w.GetAssetIssueById, name("999")),
		"proposal unknown":      bind(f.w.GetProposalById, proposal(binary.BigEndian.AppendUint64(nil, 99))),
		"proposal not a number": bind(f.w.GetProposalById, proposal([]byte("abc"))),
		"proposals offset=len":  bind(f.w.GetPaginatedProposalList, &api.PaginatedMessage{Offset: 4, Limit: 1}),
		"witnesses offset>len":  bind(f.w.GetPaginatedNowWitnessList, &api.PaginatedMessage{Offset: 40, Limit: 1}),
		"assets offset=len":     bind(f.s.GetPaginatedAssetIssueList, &api.PaginatedMessage{Offset: 4, Limit: 1}),
		"latest zero":           bind(f.w.GetBlockByLatestNum, &api.NumberMessage{Num: 0}),
		"latest negative":       bind(f.w.GetBlockByLatestNum2, &api.NumberMessage{Num: -5}),
	} {
		got, err := call()
		if err != nil || !proto.Equal(got, got.ProtoReflect().New().Interface()) {
			t.Errorf("%s: got %v, err %v; want empty message", name, got, err)
		}
	}

	// The solid gate: whatever a miss is encoded as, it is not the head count.
	n, err := f.s.GetTransactionCountByBlockNum(context.Background(), &api.NumberMessage{Num: 2})
	if err != nil || n.GetNum() > 0 {
		t.Errorf("solid count above solid height: %v %v", n, err)
	}
}

// java-tron's Wallet.getBlock rejects a hash whose height is above the head of
// the view it reads, whether or not such a block exists.
func TestRegressionSolidBlockByID(t *testing.T) {
	f := setupReg(t)
	get := func(id []byte) (*api.BlockExtention, error) {
		return f.s.GetBlock(context.Background(), &api.BlockReq{IdOrNum: hex.EncodeToString(id), Detail: true})
	}
	above := wantBlockID(t, f.blk2)
	unknown := func(height uint64) []byte {
		id := make([]byte, 32)
		binary.BigEndian.PutUint64(id, height)
		id[31] = 0xab // not a decimal number
		return id
	}
	for name, id := range map[string][]byte{"known": above, "unknown": unknown(3), "negative height": unknown(1 << 63)} {
		if got, err := get(id); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s above solid: got %v, err %v; want InvalidArgument", name, got, err)
		}
	}
	for _, height := range []uint64{0, 1} {
		if got, err := get(unknown(height)); err != nil || !proto.Equal(got, &api.BlockExtention{}) {
			t.Errorf("unknown at height %d: got %v, err %v; want empty", height, got, err)
		}
	}
}

// With no solidified block, a hash lookup must not fall back to head data.
func TestRegressionNoSolidBlock(t *testing.T) {
	f := setupReg(t)
	f.fake.Update(func() { f.fake.SolidHeight = -1 })
	got, err := f.s.GetBlock(context.Background(),
		&api.BlockReq{IdOrNum: hex.EncodeToString(wantBlockID(t, f.blk1)), Detail: true})
	if err != nil || !proto.Equal(got, &api.BlockExtention{}) {
		t.Fatalf("got %v, err %v; want empty", got, err)
	}
}

// Rejecting malformed addresses and IDs before the backend is gotron's own
// contract (parseAddress, parseTxID); java-tron mostly answers them as misses.
func TestRegressionInvalidArguments(t *testing.T) {
	f := setupReg(t)
	bad := []byte{0x41, 1, 2, 3, 4}
	b := &api.BytesMessage{Value: bad}
	short := &api.BytesMessage{Value: make([]byte, 31)}
	acct := &core.Account{Address: bad}
	badFrom := &api.DelegatedResourceMessage{FromAddress: bad, ToAddress: f.addr.Bytes()}
	badTo := &api.DelegatedResourceMessage{FromAddress: f.addr.Bytes(), ToAddress: bad}

	calls := map[string]regCall{
		"GetAccount":              bind(f.w.GetAccount, acct),
		"GetAccountNet":           bind(f.w.GetAccountNet, acct),
		"GetAccountResource":      bind(f.w.GetAccountResource, acct),
		"GetAssetIssueByAccount":  bind(f.w.GetAssetIssueByAccount, acct),
		"GetContract":             bind(f.w.GetContract, b),
		"GetContractInfo":         bind(f.w.GetContractInfo, b),
		"GetTransactionById":      bind(f.w.GetTransactionById, short),
		"GetTransactionInfoById":  bind(f.s.GetTransactionInfoById, short),
		"GetBlockById":            bind(f.w.GetBlockById, short),
		"GetBlock negative":       bind(f.w.GetBlock, &api.BlockReq{IdOrNum: "-1"}),
		"GetBlock short id":       bind(f.s.GetBlock, &api.BlockReq{IdOrNum: strings.Repeat("a", 62)}),
		"GetRewardInfo":           bind(f.w.GetRewardInfo, b),
		"GetBrokerageInfo":        bind(f.s.GetBrokerageInfo, b),
		"index V1":                bind(f.w.GetDelegatedResourceAccountIndex, b),
		"index V2":                bind(f.s.GetDelegatedResourceAccountIndexV2, b),
		"delegated V1 from":       bind(f.w.GetDelegatedResource, badFrom),
		"delegated V1 to":         bind(f.s.GetDelegatedResource, badTo),
		"delegated V2 from":       bind(f.w.GetDelegatedResourceV2, badFrom),
		"delegated V2 to":         bind(f.s.GetDelegatedResourceV2, badTo),
		"GetCanDelegatedMaxSize":  bind(f.w.GetCanDelegatedMaxSize, &api.CanDelegatedMaxSizeRequestMessage{OwnerAddress: bad}),
		"GetAvailableUnfreeze":    bind(f.w.GetAvailableUnfreezeCount, &api.GetAvailableUnfreezeCountRequestMessage{OwnerAddress: bad}),
		"GetCanWithdrawUnfreeze":  bind(f.w.GetCanWithdrawUnfreezeAmount, &api.CanWithdrawUnfreezeAmountRequestMessage{OwnerAddress: bad}),
		"GetCanWithdraw no owner": bind(f.s.GetCanWithdrawUnfreezeAmount, &api.CanWithdrawUnfreezeAmountRequestMessage{}),
	}
	for name, call := range calls {
		before := len(f.fake.Calls())
		got, err := call()
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: got %v, err %v; want InvalidArgument", name, got, err)
		}
		if after := f.fake.Calls(); len(after) != before {
			t.Errorf("%s: backend reached with a bad argument: %v", name, after[before:])
		}
	}
}

// Range bounds: [start, end) and at most 100 blocks (java-tron BLOCK_LIMIT_NUM).
func TestRegressionBlockRanges(t *testing.T) {
	f := setupReg(t)
	f.fake.Update(func() {
		blocks := []*core.Block{}
		for n := range int64(150) {
			blocks = append(blocks, mkBlock(n))
		}
		f.fake.Blocks = blocks
	})
	ctx := context.Background()

	check := func(name string, got []int64, err error, code codes.Code, first, count int64) {
		t.Helper()
		// A refused range is an empty reply in java-tron and InvalidArgument
		// here; either way no blocks come back.
		refused := code == codes.InvalidArgument && status.Code(err) == codes.OK
		if status.Code(err) != code && !refused || int64(len(got)) != count {
			t.Errorf("%s: %d blocks, err %v; want %d blocks, %v", name, len(got), err, count, code)
			return
		}
		for i, n := range got {
			if n != first+int64(i) {
				t.Errorf("%s: heights %v, want %d from %d", name, got, count, first)
				return
			}
		}
	}
	heights := func(l *api.BlockList) (out []int64) {
		for _, b := range l.GetBlock() {
			out = append(out, b.GetBlockHeader().GetRawData().GetNumber())
		}
		return out
	}
	extHeights := func(l *api.BlockListExtention) (out []int64) {
		for _, b := range l.GetBlock() {
			out = append(out, b.GetBlockHeader().GetRawData().GetNumber())
		}
		return out
	}

	for _, c := range []struct {
		start, end, count int64
		code              codes.Code
	}{
		{10, 13, 3, codes.OK},
		{0, 100, 100, codes.OK},
		{148, 160, 2, codes.OK},
		{0, 101, 0, codes.InvalidArgument},
		{5, 5, 0, codes.InvalidArgument},
		{7, 3, 0, codes.InvalidArgument},
	} {
		req := &api.BlockLimit{StartNum: c.start, EndNum: c.end}
		l, err := f.w.GetBlockByLimitNext(ctx, req)
		check("limit "+req.String(), heights(l), err, c.code, c.start, c.count)
		le, err := f.w.GetBlockByLimitNext2(ctx, req)
		check("limit2 "+req.String(), extHeights(le), err, c.code, c.start, c.count)
	}
	for _, c := range []struct {
		n, first, count int64
		code            codes.Code
	}{
		{1, 149, 1, codes.OK},
		{3, 147, 3, codes.OK},
		{99, 51, 99, codes.OK},
		// java-tron requires num < 100 and answers empty otherwise.
		{100, 0, 0, codes.OK},
		{101, 0, 0, codes.OK},
	} {
		req := &api.NumberMessage{Num: c.n}
		l, err := f.w.GetBlockByLatestNum(ctx, req)
		check("latest "+req.String(), heights(l), err, c.code, c.first, c.count)
		le, err := f.w.GetBlockByLatestNum2(ctx, req)
		check("latest2 "+req.String(), extHeights(le), err, c.code, c.first, c.count)
	}
	// Asking for more than the chain holds starts at genesis.
	f.fake.Update(func() { f.fake.Blocks = f.fake.Blocks[:3] })
	l, err := f.w.GetBlockByLatestNum(ctx, &api.NumberMessage{Num: 50})
	check("short chain", heights(l), err, codes.OK, 0, 3)
}

func TestRegressionPaginationBounds(t *testing.T) {
	f := setupReg(t)
	for _, c := range []struct {
		offset, limit int64
		want          []int64
	}{
		{0, 1, []int64{1}},
		{3, 1, []int64{4}},
		{3, 5, []int64{4}},
		{2, 2, []int64{3, 4}},
		{1, 1<<63 - 1, []int64{2, 3, 4}},
		{1<<63 - 1, 1, nil},
	} {
		l, err := f.w.GetPaginatedProposalList(context.Background(), &api.PaginatedMessage{Offset: c.offset, Limit: c.limit})
		var got []int64
		for _, p := range l.GetProposals() {
			got = append(got, p.ProposalId)
		}
		if err != nil || len(got) != len(c.want) {
			t.Errorf("offset %d limit %d: %v %v, want %v", c.offset, c.limit, got, err, c.want)
			continue
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Errorf("offset %d limit %d: %v, want %v", c.offset, c.limit, got, c.want)
				break
			}
		}
	}
}

// Price RPCs answer "<timestamp>:<price>" from their own chain parameter.
func TestRegressionPrices(t *testing.T) {
	f := setupReg(t)
	e := &api.EmptyMessage{}
	ts := "1700000006000:" // head block timestamp, see prices()
	calls := []struct {
		name  string
		call  regCall
		param string
		want  string
	}{
		{"energy", bind(f.w.GetEnergyPrices, e), "getEnergyFee", ts + "210"},
		{"bandwidth", bind(f.w.GetBandwidthPrices, e), "getTransactionFee", ts + "1000"},
		{"memo", bind(f.w.GetMemoFee, e), "getMemoFee", ts + "1000000"},
		{"solidity energy", bind(f.s.GetEnergyPrices, e), "getEnergyFee", ts + "210"},
		{"solidity bandwidth", bind(f.s.GetBandwidthPrices, e), "getTransactionFee", ts + "1000"},
	}
	for _, c := range calls {
		got, err := c.call()
		if err != nil || got.(*api.PricesResponseMessage).GetPrices() != c.want {
			t.Errorf("%s: %v %v, want %s", c.name, got, err, c.want)
		}
		for _, method := range []string{"ChainParameters", "NowBlock"} {
			for inject, code := range map[error]codes.Code{
				backend.ErrNotFound:                  codes.OK,
				backend.ErrUnsupportedInFollowerMode: codes.Unavailable,
			} {
				f.fake.Update(func() { f.fake.Fail[method] = inject })
				got, err := c.call()
				f.fake.Update(func() { delete(f.fake.Fail, method) })
				if status.Code(err) != code || code == codes.OK && got.(*api.PricesResponseMessage).GetPrices() != "" {
					t.Errorf("%s, %s %v: %v %v", c.name, method, inject, got, err)
				}
			}
		}
	}
	// A chain without the parameter has no price, not another parameter's.
	all := f.fake.Params
	for _, c := range calls {
		f.fake.Update(func() {
			f.fake.Params = nil
			for _, p := range all {
				if p.Key != c.param {
					f.fake.Params = append(f.fake.Params, p)
				}
			}
		})
		got, err := c.call()
		if err != nil || got.(*api.PricesResponseMessage).GetPrices() != "" {
			t.Errorf("%s without %s: %v %v, want empty", c.name, c.param, got, err)
		}
	}
}

// fillScalars gives every scalar field a non-zero value derived from seed.
func fillScalars(m proto.Message, seed byte) {
	r := m.ProtoReflect()
	fields := r.Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		if fd.IsList() || fd.IsMap() {
			continue
		}
		n := int(seed) + i + 1
		switch fd.Kind() {
		case protoreflect.BytesKind:
			r.Set(fd, protoreflect.ValueOfBytes([]byte{0x41, seed, byte(i + 1)}))
		case protoreflect.Int64Kind:
			r.Set(fd, protoreflect.ValueOfInt64(int64(n)))
		case protoreflect.Int32Kind:
			r.Set(fd, protoreflect.ValueOfInt32(int32(n)))
		case protoreflect.EnumKind:
			r.Set(fd, protoreflect.ValueOfEnum(1))
		case protoreflect.BoolKind:
			r.Set(fd, protoreflect.ValueOfBool(true))
		case protoreflect.StringKind:
			r.Set(fd, protoreflect.ValueOfString(strings.Repeat("v", i+1)))
		}
	}
}

type buildCase struct {
	name string
	typ  core.Transaction_Contract_ContractType
	req  proto.Message
	call regCall
}

func build[Q proto.Message, R proto.Message](name string, typ core.Transaction_Contract_ContractType,
	m func(context.Context, Q, ...grpc.CallOption) (R, error), req Q) buildCase {
	fillScalars(req, byte(len(name)))
	return buildCase{name, typ, req, bind(m, req)}
}

var votes = []*core.VoteWitnessContract_Vote{{VoteAddress: []byte{0x41, 1}, VoteCount: 12}}

type buildRecorder struct {
	mu   sync.Mutex
	n    int
	typ  core.Transaction_Contract_ContractType
	msg  proto.Message
	opts backend.BuildTxOpts
	err  error
}

var (
	builtTx = &core.Transaction{RawData: &core.TransactionRaw{Timestamp: 4242, Expiration: 5252}}
	builtID = tron.TxID{9, 8, 7}
)

func (r *buildRecorder) create(_ context.Context, t core.Transaction_Contract_ContractType,
	m proto.Message, o backend.BuildTxOpts) (*core.Transaction, tron.TxID, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.n, r.typ, r.msg, r.opts = r.n+1, t, proto.Clone(m), o
	if r.err != nil {
		return nil, tron.TxID{}, r.err
	}
	return proto.Clone(builtTx).(*core.Transaction), builtID, nil
}

// check asserts the backend got exactly this request once.
func (r *buildRecorder) check(t *testing.T, c buildCase, before int) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.n != before+1 || r.typ != c.typ || !proto.Equal(r.msg, c.req) || !reflect.DeepEqual(r.opts, backend.BuildTxOpts{}) {
		t.Errorf("backend got %d calls, type %v, msg %v, opts %+v; want 1 call, type %v, msg %v",
			r.n-before, r.typ, r.msg, r.opts, c.typ, c.req)
	}
}

var buildErrors = []struct {
	err    error
	ret    api.ReturnResponseCode
	msg    string // java-tron Wallet.CONTRACT_VALIDATE_ERROR prefix
	status codes.Code
}{
	{backend.Errorf(backend.ErrContractValidate, "no OwnerAccount"), api.Return_CONTRACT_VALIDATE_ERROR,
		"Contract validate error : no OwnerAccount", codes.FailedPrecondition},
	{errors.New("disk failure"), api.Return_OTHER_ERROR, "", codes.Internal},
}

// *2-style RPCs: the ContractType is the one RpcApiService passes to
// createTransactionExtention, and build errors are in-band.
func TestRegressionBuildExtention(t *testing.T) {
	f := setupReg(t)
	r := &buildRecorder{}
	f.fake.CreateFunc = r.create
	w := f.w
	cases := []buildCase{
		build("CreateTransaction2", core.Transaction_Contract_TransferContract, w.CreateTransaction2, &core.TransferContract{}),
		build("UpdateAccount2", core.Transaction_Contract_AccountUpdateContract, w.UpdateAccount2, &core.AccountUpdateContract{}),
		build("UpdateSetting", core.Transaction_Contract_UpdateSettingContract, w.UpdateSetting, &core.UpdateSettingContract{}),
		build("UpdateEnergyLimit", core.Transaction_Contract_UpdateEnergyLimitContract, w.UpdateEnergyLimit, &core.UpdateEnergyLimitContract{}),
		build("VoteWitnessAccount2", core.Transaction_Contract_VoteWitnessContract, w.VoteWitnessAccount2, &core.VoteWitnessContract{Votes: votes}),
		build("CreateAssetIssue2", core.Transaction_Contract_AssetIssueContract, w.CreateAssetIssue2, &core.AssetIssueContract{}),
		build("UpdateWitness2", core.Transaction_Contract_WitnessUpdateContract, w.UpdateWitness2, &core.WitnessUpdateContract{}),
		build("CreateAccount2", core.Transaction_Contract_AccountCreateContract, w.CreateAccount2, &core.AccountCreateContract{}),
		build("CreateWitness2", core.Transaction_Contract_WitnessCreateContract, w.CreateWitness2, &core.WitnessCreateContract{}),
		build("TransferAsset2", core.Transaction_Contract_TransferAssetContract, w.TransferAsset2, &core.TransferAssetContract{}),
		build("ParticipateAssetIssue2", core.Transaction_Contract_ParticipateAssetIssueContract, w.ParticipateAssetIssue2, &core.ParticipateAssetIssueContract{}),
		build("FreezeBalance2", core.Transaction_Contract_FreezeBalanceContract, w.FreezeBalance2, &core.FreezeBalanceContract{}),
		build("FreezeBalanceV2", core.Transaction_Contract_FreezeBalanceV2Contract, w.FreezeBalanceV2, &core.FreezeBalanceV2Contract{}),
		build("UnfreezeBalance2", core.Transaction_Contract_UnfreezeBalanceContract, w.UnfreezeBalance2, &core.UnfreezeBalanceContract{}),
		build("UnfreezeBalanceV2", core.Transaction_Contract_UnfreezeBalanceV2Contract, w.UnfreezeBalanceV2, &core.UnfreezeBalanceV2Contract{}),
		build("UnfreezeAsset2", core.Transaction_Contract_UnfreezeAssetContract, w.UnfreezeAsset2, &core.UnfreezeAssetContract{}),
		build("WithdrawBalance2", core.Transaction_Contract_WithdrawBalanceContract, w.WithdrawBalance2, &core.WithdrawBalanceContract{}),
		build("WithdrawExpireUnfreeze", core.Transaction_Contract_WithdrawExpireUnfreezeContract, w.WithdrawExpireUnfreeze, &core.WithdrawExpireUnfreezeContract{}),
		build("DelegateResource", core.Transaction_Contract_DelegateResourceContract, w.DelegateResource, &core.DelegateResourceContract{}),
		build("UnDelegateResource", core.Transaction_Contract_UnDelegateResourceContract, w.UnDelegateResource, &core.UnDelegateResourceContract{}),
		build("CancelAllUnfreezeV2", core.Transaction_Contract_CancelAllUnfreezeV2Contract, w.CancelAllUnfreezeV2, &core.CancelAllUnfreezeV2Contract{}),
		build("UpdateAsset2", core.Transaction_Contract_UpdateAssetContract, w.UpdateAsset2, &core.UpdateAssetContract{}),
		build("ProposalCreate", core.Transaction_Contract_ProposalCreateContract, w.ProposalCreate, &core.ProposalCreateContract{Parameters: map[int64]int64{11: 420}}),
		build("ProposalApprove", core.Transaction_Contract_ProposalApproveContract, w.ProposalApprove, &core.ProposalApproveContract{}),
		build("ProposalDelete", core.Transaction_Contract_ProposalDeleteContract, w.ProposalDelete, &core.ProposalDeleteContract{}),
		build("ExchangeCreate", core.Transaction_Contract_ExchangeCreateContract, w.ExchangeCreate, &core.ExchangeCreateContract{}),
		build("ExchangeInject", core.Transaction_Contract_ExchangeInjectContract, w.ExchangeInject, &core.ExchangeInjectContract{}),
		build("ExchangeWithdraw", core.Transaction_Contract_ExchangeWithdrawContract, w.ExchangeWithdraw, &core.ExchangeWithdrawContract{}),
		build("ExchangeTransaction", core.Transaction_Contract_ExchangeTransactionContract, w.ExchangeTransaction, &core.ExchangeTransactionContract{}),
		build("MarketSellAsset", core.Transaction_Contract_MarketSellAssetContract, w.MarketSellAsset, &core.MarketSellAssetContract{}),
		build("MarketCancelOrder", core.Transaction_Contract_MarketCancelOrderContract, w.MarketCancelOrder, &core.MarketCancelOrderContract{}),
		build("AccountPermissionUpdate", core.Transaction_Contract_AccountPermissionUpdateContract, w.AccountPermissionUpdate, &core.AccountPermissionUpdateContract{
			Owner:   &core.Permission{PermissionName: "owner", Threshold: 2},
			Witness: &core.Permission{PermissionName: "witness", Threshold: 1},
			Actives: []*core.Permission{{PermissionName: "active", Threshold: 3}},
		}),
		build("UpdateBrokerage", core.Transaction_Contract_UpdateBrokerageContract, w.UpdateBrokerage, &core.UpdateBrokerageContract{}),
		build("DeployContract", core.Transaction_Contract_CreateSmartContract, w.DeployContract, &core.CreateSmartContract{NewContract: &core.SmartContract{Name: "c"}}),
		build("TriggerContract", core.Transaction_Contract_TriggerSmartContract, w.TriggerContract, &core.TriggerSmartContract{}),
		build("ClearContractABI", core.Transaction_Contract_ClearABIContract, w.ClearContractABI, &core.ClearABIContract{}),
	}
	want := &api.TransactionExtention{Transaction: builtTx, Txid: builtID.Bytes(),
		Result: &api.Return{Result: true, Code: api.Return_SUCCESS}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r.err = nil
			before := r.n
			got, err := c.call()
			if err != nil || !proto.Equal(got, want) {
				t.Errorf("got %v, err %v; want %v", got, err, want)
			}
			r.check(t, c, before)
			for _, e := range buildErrors {
				r.err = e.err
				m, err := c.call()
				if err != nil {
					t.Errorf("%v surfaced as gRPC error %v, want in-band", e.err, err)
					continue
				}
				ext := m.(*api.TransactionExtention)
				res := ext.GetResult()
				if res.GetResult() || res.GetCode() != e.ret || ext.Transaction != nil || len(ext.Txid) != 0 {
					t.Errorf("%v: %v, want failed %v without transaction", e.err, ext, e.ret)
				}
				if e.msg != "" && string(res.GetMessage()) != e.msg {
					t.Errorf("message %q, want %q", res.GetMessage(), e.msg)
				}
			}
		})
	}
}

// Legacy RPCs return a bare Transaction, so a build error is a gRPC status.
func TestRegressionBuildLegacy(t *testing.T) {
	f := setupReg(t)
	r := &buildRecorder{}
	f.fake.CreateFunc = r.create
	w := f.w
	for _, c := range []buildCase{
		build("CreateTransaction", core.Transaction_Contract_TransferContract, w.CreateTransaction, &core.TransferContract{}),
		build("UpdateAccount", core.Transaction_Contract_AccountUpdateContract, w.UpdateAccount, &core.AccountUpdateContract{}),
		build("VoteWitnessAccount", core.Transaction_Contract_VoteWitnessContract, w.VoteWitnessAccount, &core.VoteWitnessContract{Votes: votes}),
		build("CreateAssetIssue", core.Transaction_Contract_AssetIssueContract, w.CreateAssetIssue, &core.AssetIssueContract{}),
		build("UpdateWitness", core.Transaction_Contract_WitnessUpdateContract, w.UpdateWitness, &core.WitnessUpdateContract{}),
		build("CreateAccount", core.Transaction_Contract_AccountCreateContract, w.CreateAccount, &core.AccountCreateContract{}),
		build("CreateWitness", core.Transaction_Contract_WitnessCreateContract, w.CreateWitness, &core.WitnessCreateContract{}),
		build("TransferAsset", core.Transaction_Contract_TransferAssetContract, w.TransferAsset, &core.TransferAssetContract{}),
		build("ParticipateAssetIssue", core.Transaction_Contract_ParticipateAssetIssueContract, w.ParticipateAssetIssue, &core.ParticipateAssetIssueContract{}),
		build("FreezeBalance", core.Transaction_Contract_FreezeBalanceContract, w.FreezeBalance, &core.FreezeBalanceContract{}),
		build("UnfreezeBalance", core.Transaction_Contract_UnfreezeBalanceContract, w.UnfreezeBalance, &core.UnfreezeBalanceContract{}),
		build("UnfreezeAsset", core.Transaction_Contract_UnfreezeAssetContract, w.UnfreezeAsset, &core.UnfreezeAssetContract{}),
		build("WithdrawBalance", core.Transaction_Contract_WithdrawBalanceContract, w.WithdrawBalance, &core.WithdrawBalanceContract{}),
		build("UpdateAsset", core.Transaction_Contract_UpdateAssetContract, w.UpdateAsset, &core.UpdateAssetContract{}),
		build("SetAccountId", core.Transaction_Contract_SetAccountIdContract, w.SetAccountId, &core.SetAccountIdContract{}),
	} {
		t.Run(c.name, func(t *testing.T) {
			r.err = nil
			before := r.n
			got, err := c.call()
			if err != nil || !proto.Equal(got, builtTx) {
				t.Errorf("got %v, err %v; want %v", got, err, builtTx)
			}
			r.check(t, c, before)
			for _, e := range buildErrors {
				r.err = e.err
				if _, err := c.call(); status.Code(err) != e.status {
					t.Errorf("%v: err %v, want %v", e.err, err, e.status)
				}
			}
		})
	}
}

// The storage market has no ContractType, so nothing can be built for it.
func TestRegressionStorageMarketNotBuilt(t *testing.T) {
	f := setupReg(t)
	r := &buildRecorder{}
	f.fake.CreateFunc = r.create
	for name, call := range map[string]regCall{
		"BuyStorage":      bind(f.w.BuyStorage, &core.BuyStorageContract{Quant: 1}),
		"BuyStorageBytes": bind(f.w.BuyStorageBytes, &core.BuyStorageBytesContract{Bytes: 1}),
		"SellStorage":     bind(f.w.SellStorage, &core.SellStorageContract{StorageBytes: 1}),
	} {
		got, err := call()
		ext, _ := got.(*api.TransactionExtention)
		if err == nil && (ext.GetResult().GetResult() || ext.GetTransaction() != nil) {
			t.Errorf("%s: %v, want failure", name, got)
		}
	}
	if r.n != 0 {
		t.Errorf("backend asked to build %d storage transactions", r.n)
	}
}

func TestRegressionSimulate(t *testing.T) {
	f := setupReg(t)
	req := &core.TriggerSmartContract{OwnerAddress: f.addr.Bytes(), ContractAddress: f.id.Bytes(),
		Data: []byte{1, 2, 3, 4}, CallValue: 5, CallTokenValue: 6, TokenId: 1000001}
	var (
		mu   sync.Mutex
		opts backend.CallOpts
		got  *core.TriggerSmartContract
		fail error
	)
	f.fake.ConstantFunc = func(_ context.Context, r *core.TriggerSmartContract, o backend.CallOpts) (*backend.SimResult, error) {
		mu.Lock()
		defer mu.Unlock()
		opts, got = o, proto.Clone(r).(*core.TriggerSmartContract)
		return backend.NewSimResult(nil, []byte{7, 7}, 31000, 0, nil, core.Transaction_Result_SUCCESS, ""), fail
	}
	for _, c := range []struct {
		name string
		call regCall
		opts backend.CallOpts
	}{
		{"constant", bind(f.w.TriggerConstantContract, req), backend.CallOpts{}},
		{"solidity constant", bind(f.s.TriggerConstantContract, req), backend.CallOpts{Solid: true}},
		{"estimate", bind(f.w.EstimateEnergy, req), backend.CallOpts{Estimate: true}},
		{"solidity estimate", bind(f.s.EstimateEnergy, req), backend.CallOpts{Solid: true, Estimate: true}},
	} {
		fail = nil
		m, err := c.call()
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if opts != c.opts || !proto.Equal(got, req) {
			t.Errorf("%s: backend got %+v %v, want %+v %v", c.name, opts, got, c.opts, req)
		}
		switch v := m.(type) {
		case *api.TransactionExtention:
			if !v.GetResult().GetResult() || len(v.ConstantResult) != 1 || string(v.ConstantResult[0]) != "\x07\x07" || v.EnergyUsed != 31000 {
				t.Errorf("%s: %v", c.name, v)
			}
		case *api.EstimateEnergyMessage:
			if !v.GetResult().GetResult() || v.EnergyRequired != 31000 {
				t.Errorf("%s: %v", c.name, v)
			}
		}

		fail = backend.Errorf(backend.ErrContractValidate, "no contract")
		m, err = c.call()
		var res *api.Return
		switch v := m.(type) {
		case *api.TransactionExtention:
			res = v.GetResult()
		case *api.EstimateEnergyMessage:
			res = v.GetResult()
		}
		if err != nil || res.GetResult() || res.GetCode() != api.Return_CONTRACT_VALIDATE_ERROR ||
			string(res.GetMessage()) != "Contract validate error : no contract" {
			t.Errorf("%s error: %v %v", c.name, res, err)
		}
	}
}

// Signature inspection forwards the transaction and returns the backend's
// verdict untouched.
func TestRegressionSignInspection(t *testing.T) {
	f := setupReg(t)
	weight := &api.TransactionSignWeight{CurrentWeight: 3, ApprovedList: [][]byte{f.addr.Bytes()},
		Result: &api.TransactionSignWeight_Result{Code: api.TransactionSignWeight_Result_NOT_ENOUGH_PERMISSION}}
	approved := &api.TransactionApprovedList{ApprovedList: [][]byte{f.id.Bytes()},
		Result: &api.TransactionApprovedList_Result{Code: api.TransactionApprovedList_Result_SIGNATURE_FORMAT_ERROR}}
	in := func(tx *core.Transaction) error {
		if !proto.Equal(tx, f.tx2) {
			return errors.New("wrong transaction")
		}
		return nil
	}
	f.fake.SignWeightFunc = func(_ context.Context, tx *core.Transaction) (*api.TransactionSignWeight, error) {
		return weight, in(tx)
	}
	f.fake.ApprovedListFunc = func(_ context.Context, tx *core.Transaction) (*api.TransactionApprovedList, error) {
		return approved, in(tx)
	}
	w, err := f.w.GetTransactionSignWeight(context.Background(), f.tx2)
	if err != nil || !proto.Equal(w, weight) {
		t.Errorf("sign weight: %v %v", w, err)
	}
	l, err := f.w.GetTransactionApprovedList(context.Background(), f.tx2)
	if err != nil || !proto.Equal(l, approved) {
		t.Errorf("approved list: %v %v", l, err)
	}
}

// A failed inspection must not read as success: result code 0 means
// ENOUGH_PERMISSION / SUCCESS. java-tron's Wallet reports failures without a
// more specific code as OTHER_ERROR.
func TestRegressionSignInspectionError(t *testing.T) {
	f := setupReg(t)
	for _, c := range []struct {
		name    string
		err     error
		message string
	}{
		{"unsupported", backend.ErrUnsupportedInFollowerMode, backend.ErrUnsupportedInFollowerMode.Error()},
		{"invalid transaction", backend.Errorf(backend.ErrInvalidTransaction, "want exactly one contract"),
			"invalid transaction: want exactly one contract"},
		{"unclassified", errors.New("open /private/detail"), "internal error"},
	} {
		f.fake.Update(func() {
			f.fake.Fail["GetTransactionSignWeight"] = c.err
			f.fake.Fail["GetTransactionApprovedList"] = c.err
		})
		w, err := f.w.GetTransactionSignWeight(context.Background(), f.tx2)
		if err != nil || w.GetResult().GetCode() != api.TransactionSignWeight_Result_OTHER_ERROR ||
			w.GetResult().GetMessage() != c.message {
			t.Errorf("%s: sign weight: %v %v", c.name, w, err)
		}
		l, err := f.w.GetTransactionApprovedList(context.Background(), f.tx2)
		if err != nil || l.GetResult().GetCode() != api.TransactionApprovedList_Result_OTHER_ERROR ||
			l.GetResult().GetMessage() != c.message {
			t.Errorf("%s: approved list: %v %v", c.name, l, err)
		}
	}
}

func TestRegressionBroadcastAndCommon(t *testing.T) {
	f := setupReg(t)
	ctx := context.Background()
	ret, err := f.w.BroadcastTransaction(ctx, f.tx2)
	sent := f.fake.Broadcasts()
	if err != nil || !ret.GetResult() || len(sent) != 1 || !proto.Equal(sent[0], f.tx2) {
		t.Fatalf("broadcast: %v %v sent %v", ret, err, sent)
	}
	// Resubmission is rejected in-band (java-tron DUP_TRANSACTION_ERROR).
	ret, err = f.w.BroadcastTransaction(ctx, f.tx2)
	if err != nil || ret.GetResult() || ret.GetCode() != api.Return_DUP_TRANSACTION_ERROR {
		t.Errorf("duplicate: %v %v", ret, err)
	}
	f.fake.Update(func() { f.fake.Fail["BroadcastTransaction"] = backend.ErrServerBusy })
	ret, err = f.w.BroadcastTransaction(ctx, f.tx1)
	if err != nil || ret.GetResult() || ret.GetCode() != api.Return_SERVER_BUSY {
		t.Errorf("busy: %v %v", ret, err)
	}

	// java-tron rebuilds the transaction from its contract, so only the
	// contract and the txID of what comes back are pinned.
	ext, err := f.w.CreateCommonTransaction(ctx, f.tx1)
	got := ext.GetTransaction().GetRawData().GetContract()
	if err != nil || !ext.GetResult().GetResult() || ext.GetResult().GetCode() != api.Return_SUCCESS ||
		len(got) != 1 || got[0].GetType() != core.Transaction_Contract_TransferContract ||
		!proto.Equal(got[0].GetParameter(), f.tx1.RawData.Contract[0].Parameter) ||
		string(ext.GetTxid()) != string(wantTxID(t, ext.GetTransaction())) {
		t.Errorf("common: %v %v", ext, err)
	}
}
