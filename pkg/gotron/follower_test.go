package gotron

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

// signedBlock builds a witness-signed block on parent.
func signedBlock(t *testing.T, num int64, parent BlockID, txs ...*core.Transaction) (*core.Block, BlockID) {
	t.Helper()
	root := must(follower.TxTrieRoot(txs))
	raw := &core.BlockHeaderRaw{
		Number: num, Timestamp: 1_700_000_000_000 + num*3000, ParentHash: parent.Bytes(),
		TxTrieRoot: root[:], WitnessAddress: aliceKey.Address().Bytes(), Version: 1,
	}
	b := &core.Block{BlockHeader: &core.BlockHeader{RawData: raw}, Transactions: txs}
	id := must(follower.ComputeBlockID(b))
	sig, err := crypto.Sign(crypto.SHA256(must(proto.Marshal(raw))), aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	b.BlockHeader.WitnessSignature = sig[:]
	return b, id
}

var genesisBlock = &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Timestamp: 1}}}

func followerConfig() Config {
	c := DefaultConfig(ModeFollower)
	c.Network = NetworkCustom
	c.P2P.GenesisID = must(follower.ComputeBlockID(genesisBlock)).Hex()
	return c
}

type fakeTransport struct {
	mu      sync.Mutex
	sent    []*core.Transaction
	inbound InboundHandler
}

func (f *fakeTransport) Bind(h InboundHandler) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inbound = h
}

func (f *fakeTransport) BroadcastTransaction(tx *core.Transaction) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, tx)
	return 3, nil
}

func (f *fakeTransport) Peers() []*Peer { return nil }

type fakeFull struct {
	api.UnimplementedWalletServer
	genesis *core.Block
}

func (f fakeFull) GetBlockByNum(_ context.Context, m *api.NumberMessage) (*core.Block, error) {
	if m.Num == 0 {
		return f.genesis, nil
	}
	return &core.Block{}, nil
}

func (f fakeFull) GetAccount(_ context.Context, a *core.Account) (*core.Account, error) {
	return &core.Account{Address: a.Address, Balance: 77}, nil
}

// The one active witness is alice, who signs for herself.
func (fakeFull) ListWitnesses(context.Context, *api.EmptyMessage) (*api.WitnessList, error) {
	return &api.WitnessList{Witnesses: []*core.Witness{{Address: aliceKey.Address().Bytes(), IsJobs: true}}}, nil
}

func fallbackConn(t *testing.T, srv api.WalletServer) grpc.ClientConnInterface {
	t.Helper()
	l := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	api.RegisterWalletServer(s, srv)
	go s.Serve(l)
	t.Cleanup(s.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return l.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func transferTx(t *testing.T, n *Node, amount int64) (*core.Transaction, TxID) {
	t.Helper()
	tx, id, err := n.CreateTransaction(testContext(t), core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: aliceKey.Address().Bytes(), ToAddress: bobKey.Address().Bytes(), Amount: amount,
	}, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return signTx(t, tx, aliceKey), id
}

func TestFollower(t *testing.T) {
	ctx := testContext(t)
	net0 := &fakeTransport{}
	n := startNode(t, followerConfig(), WithP2PTransport(net0))
	blocks := must(n.SubscribeBlocks(ctx, BlockSubOpts{}))
	pending := must(n.SubscribePendingTxs(ctx, TxSubOpts{}))
	if _, err := n.SubscribeLogs(ctx, LogFilter{}); !errors.Is(err, ErrUnsupportedInFollowerMode) {
		t.Fatalf("logs: %v", err)
	}
	if a, ok := n.Admin(); ok || a != nil {
		t.Fatal("follower has admin")
	}
	if _, err := n.NowBlock(ctx); !errors.Is(err, ErrUnsupportedInFollowerMode) {
		t.Fatalf("no block yet: %v", err)
	}
	if net0.inbound == nil {
		t.Fatal("transport not bound")
	}

	b1, id1 := signedBlock(t, 100, BlockID{1})
	b2, id2 := signedBlock(t, 101, id1)
	for _, b := range []*core.Block{b1, b2} {
		if err := net0.inbound.HandleBlock(b); err != nil {
			t.Fatal(err)
		}
	}
	if e := receive(t, blocks.C()); e.BlockID != id1 {
		t.Fatalf("first block %s", e.BlockID.Hex())
	}
	if e := receive(t, blocks.C()); e.BlockID != id2 {
		t.Fatalf("second block %s", e.BlockID.Hex())
	}
	b := must(n.Backend())
	if got := must(n.NowBlock(ctx)); got != b2 {
		t.Fatal("head")
	}
	if got := must(b.BlocksByRange(ctx, 100, 110)); len(got) != 2 {
		t.Fatalf("range %d", len(got))
	}

	// Transactions build from the followed head and go out over P2P.
	gossip, gid := transferTx(t, n, 1)
	net0.inbound.SubmitTransaction(gossip)
	if e := receive(t, pending.C()); e.TxID != gid {
		t.Fatal("pending tx")
	}
	mine, mid := transferTx(t, n, 2)
	r := must(n.Broadcast(ctx, mine))
	if !r.Accepted || r.TxID != mid || r.PeersNotified != 3 || len(net0.sent) != 1 {
		t.Fatalf("broadcast %+v", r)
	}
	if e := receive(t, pending.C()); e.TxID != mid {
		t.Fatal("own tx not published")
	}
	if r := must(n.Broadcast(ctx, &core.Transaction{})); r.Accepted || !errors.Is(r.Err(), ErrContractValidate) {
		t.Fatalf("empty tx %+v", r)
	}

	// Without upstreams, state is unsupported.
	bob := bobKey.Address()
	if _, err := n.GetAccount(ctx, bob); !errors.Is(err, ErrUnsupportedInFollowerMode) {
		t.Fatalf("account: %v", err)
	}
	if _, err := n.SimulateCall(ctx, &core.TriggerSmartContract{ContractAddress: bob.Bytes()}, CallOpts{}); !errors.Is(err, ErrUnsupportedInFollowerMode) {
		t.Fatalf("simulate: %v", err)
	}
	if _, err := b.GetStorageAt(ctx, bob, tron.Hash{}); !errors.Is(err, ErrUnsupportedInFollowerMode) {
		t.Fatalf("storage: %v", err)
	}
}

func TestFollowerFallback(t *testing.T) {
	ctx := testContext(t)
	n := startNode(t, followerConfig(), WithP2PTransport(&fakeTransport{}),
		WithFallbackConns(fallbackConn(t, fakeFull{genesis: genesisBlock}), nil))
	if a := must(n.GetAccount(ctx, bobKey.Address())); a.Balance != 77 {
		t.Fatalf("balance %d", a.Balance)
	}
}

func TestFollowerFallbackWrongChain(t *testing.T) {
	other := &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Timestamp: 2}}}
	n := must(New(followerConfig(), WithP2PTransport(&fakeTransport{}),
		WithFallbackConns(fallbackConn(t, fakeFull{genesis: other}), nil)))
	err := n.Start(testContext(t))
	if !errors.Is(err, ErrChainMismatch) {
		t.Fatalf("start: %v", err)
	}
	if _, err := n.Backend(); !errors.Is(err, ErrStopped) {
		t.Fatalf("after failed start: %v", err)
	}
}

// GetAccountNet is unimplemented upstream, so the read fails there.
func TestFollowerFallbackLogsFailure(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	n := startNode(t, followerConfig(), WithP2PTransport(&fakeTransport{}),
		WithFallbackConns(fallbackConn(t, fakeFull{genesis: genesisBlock}), nil),
		WithLogger(func(format string, args ...any) {
			mu.Lock()
			defer mu.Unlock()
			lines = append(lines, fmt.Sprintf(format, args...))
		}))
	b := must(n.Backend())
	if _, err := b.GetAccountNet(testContext(t), bobKey.Address()); !errors.Is(err, ErrUpstream) {
		t.Fatalf("account net: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	// The duration of a real call varies.
	want := regexp.MustCompile(`^fallback upstream: Wallet/GetAccountNet failed: Unimplemented after \d+(\.\d+)?m?s$`)
	if !slices.ContainsFunc(lines, want.MatchString) {
		t.Fatalf("logged %q, want a line like %q", lines, want)
	}
}

// Without the signer policy, an upstream that is down at startup is verified
// before its first use.
func TestFollowerFallbackLateMismatch(t *testing.T) {
	ctx := testContext(t)
	up := &flakyFull{}
	cfg := followerConfig()
	cfg.P2P.WitnessMode = WitnessRecoveredOnly
	n := startNode(t, cfg, WithP2PTransport(&fakeTransport{}),
		WithFallbackConns(fallbackConn(t, up), nil))
	up.set(&core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Timestamp: 2}}})
	if _, err := n.GetAccount(ctx, bobKey.Address()); !errors.Is(err, ErrChainMismatch) || !errors.Is(err, ErrUpstream) {
		t.Fatalf("wrong-chain data served: %v", err)
	}
}

type flakyFull struct {
	fakeFull
	mu    sync.Mutex
	block *core.Block
}

func (f *flakyFull) set(b *core.Block) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.block = b
}

func (f *flakyFull) GetBlockByNum(context.Context, *api.NumberMessage) (*core.Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.block == nil {
		return nil, errors.New("down")
	}
	return f.block, nil
}

// The real P2P manager dials a configured loopback seed.
func TestFollowerDialsLoopbackSeed(t *testing.T) {
	ctx := testContext(t)
	cfg := followerConfig()
	genesis := must(tron.ParseBlockIDHex(cfg.P2P.GenesisID))
	peer := must(p2p.NewManager(p2p.Config{Network: p2p.Network{Name: "test", ID: 7, Genesis: genesis}}))
	defer peer.Close()
	addr := must(peer.Listen("127.0.0.1:0"))

	cfg.P2P.NetworkID = 7
	cfg.P2P.SeedNodes = []string{addr.String()}
	cfg.P2P.DisableDiscovery = true
	n := startNode(t, cfg)
	pending := must(n.SubscribePendingTxs(ctx, TxSubOpts{}))
	for len(peer.Peers()) == 0 {
		if ctx.Err() != nil {
			t.Fatal("never connected")
		}
		time.Sleep(10 * time.Millisecond)
	}
	nodes := must(must(n.Backend()).ListNodes(ctx))
	for len(nodes) == 0 && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
		nodes = must(must(n.Backend()).ListNodes(ctx))
	}
	info := must(must(n.Backend()).NodeInfo(ctx))
	if p := info.PeerInfoList; len(p) != 1 || p[0].Host != "127.0.0.1" || int(p[0].Port) != addr.(*net.TCPAddr).Port || !p[0].IsActive {
		t.Fatalf("peer list %v", p)
	}
	tx := signTx(t, &core.Transaction{RawData: &core.TransactionRaw{
		Timestamp: 1,
		Contract:  []*core.Transaction_Contract{{Type: core.Transaction_Contract_TransferContract}},
	}}, aliceKey)
	if _, err := peer.BroadcastTransaction(tx); err != nil {
		t.Fatal(err)
	}
	receive(t, pending.C())
}
