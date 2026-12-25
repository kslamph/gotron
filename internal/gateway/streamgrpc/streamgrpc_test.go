package streamgrpc

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
	v1 "github.com/kslamph/gotron/pb/gotron/v1"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func tronAddr(fill byte) tron.Address {
	var a tron.Address
	a[0] = tron.AddressPrefix
	for i := 1; i < len(a); i++ {
		a[i] = fill
	}
	return a
}

func hashOf(fill byte) tron.Hash {
	var h tron.Hash
	for i := range h {
		h[i] = fill
	}
	return h
}

type testServer struct {
	stream v1.StreamServiceClient
	admin  v1.AdminServiceClient
}

func setup(t *testing.T, fake *backend.FakeBackend, reg func(s *grpc.Server, b backend.Backend)) testServer {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	reg(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
		_ = lis.Close()
		fake.Events().Close()
	})
	return testServer{
		stream: v1.NewStreamServiceClient(conn),
		admin:  v1.NewAdminServiceClient(conn),
	}
}

func setupDefault(t *testing.T, fake *backend.FakeBackend) testServer {
	t.Helper()
	return setup(t, fake, Register)
}

func makeBlock(num int64, withTx bool) *core.Block {
	blk := &core.Block{
		BlockHeader: &core.BlockHeader{
			RawData: &core.BlockHeaderRaw{
				Number:    num,
				Timestamp: 1_700_000_000_000 + num*3000,
			},
		},
	}
	if withTx {
		blk.Transactions = []*core.Transaction{{
			RawData: &core.TransactionRaw{Timestamp: 1_700_000_000_000 + num*3000},
		}}
	}
	return blk
}

func publishBlock(fake *backend.FakeBackend, blk *core.Block) {
	num := blk.GetBlockHeader().GetRawData().GetNumber()
	fake.Events().PublishBlock(eventbus.BlockEvent{
		Type:        eventbus.BlockNew,
		Height:      num,
		Block:       blk,
		TimestampMs: blk.GetBlockHeader().GetRawData().GetTimestamp(),
	})
}

func recvBlock(t *testing.T, stream grpc.ServerStreamingClient[v1.BlockStreamEvent]) *v1.BlockStreamEvent {
	t.Helper()
	ev, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv block: %v", err)
	}
	return ev
}

func TestSubscribeBlocksReplayLiveHeaderOnly(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	ts := setupDefault(t, fake)

	blk1 := makeBlock(1, true)
	blk2 := makeBlock(2, true)
	publishBlock(fake, blk1)
	publishBlock(fake, blk2)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := ts.stream.SubscribeBlocks(ctx, &v1.SubscribeBlocksRequest{StartBlock: 1, IncludeTransactions: false})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []int64{1, 2} {
		ev := recvBlock(t, stream)
		if ev.GetHeight() != want {
			t.Fatalf("event %d height=%d want %d", i, ev.GetHeight(), want)
		}
		if len(ev.GetBlock().GetTransactions()) != 0 {
			t.Fatalf("event %d header-only want 0 txs got %d", i, len(ev.GetBlock().GetTransactions()))
		}
		if len(ev.GetBlockId()) != 32 {
			t.Fatalf("event %d BlockId len=%d want 32", i, len(ev.GetBlockId()))
		}
	}
	if len(blk1.GetTransactions()) == 0 {
		t.Fatal("original blk1 was mutated: transactions stripped")
	}
	// Live event.
	publishBlock(fake, makeBlock(3, true))
	ev := recvBlock(t, stream)
	if ev.GetHeight() != 3 {
		t.Fatalf("live height=%d want 3", ev.GetHeight())
	}
	if len(ev.GetBlock().GetTransactions()) != 0 {
		t.Fatal("live event should be header-only")
	}
}

func TestSubscribeBlocksSlowSubscriber(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	ts := setup(t, fake, func(s *grpc.Server, b backend.Backend) {
		srv := NewStreamServiceServer(b)
		srv.blockBuffer = 2
		v1.RegisterStreamServiceServer(s, srv)
	})
	for n := int64(1); n <= 5; n++ {
		publishBlock(fake, makeBlock(n, false))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := ts.stream.SubscribeBlocks(ctx, &v1.SubscribeBlocksRequest{StartBlock: 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	if err == nil {
		t.Fatal("expected error on slow subscriber")
	}
	if got := status.Code(err); got != codes.ResourceExhausted {
		t.Fatalf("code=%v want ResourceExhausted (err=%v)", got, err)
	}
}

func mustBuildTransfer(t *testing.T, fake *backend.FakeBackend, owner, to tron.Address, amount int64) (*core.Transaction, tron.TxID) {
	t.Helper()
	tx, id, err := backend.BuildTransaction(
		core.Transaction_Contract_TransferContract,
		&core.TransferContract{OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), Amount: amount},
		backend.BuildTxOpts{RefBlockID: fake.GenesisID, TimestampMs: 1700000000000})
	if err != nil {
		t.Fatal(err)
	}
	return tx, id
}

// startPublishLoop publishes fn every 10ms until stop is closed, in a
// goroutine; returns a func to stop and wait.
func startPublishLoop(fn func()) (stop func()) {
	ch := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ch:
				return
			case <-tick.C:
				fn()
			}
		}
	}()
	return func() { close(ch); <-done }
}

func TestSubscribePendingTransactionsFiltered(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	ts := setupDefault(t, fake)

	owner := tronAddr(0x11)
	toAddr := tronAddr(0x22)
	other := tronAddr(0x33)

	matchTx, matchID := mustBuildTransfer(t, fake, owner, toAddr, 100)
	wrongAddrTx, _ := mustBuildTransfer(t, fake, owner, other, 101)

	wrongTypeTx, _, err := backend.BuildTransaction(
		core.Transaction_Contract_TransferAssetContract,
		&core.TransferAssetContract{AssetName: []byte("1000001"), OwnerAddress: owner.Bytes(), ToAddress: toAddr.Bytes(), Amount: 100},
		backend.BuildTxOpts{RefBlockID: fake.GenesisID, TimestampMs: 1700000000000})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := ts.stream.SubscribePendingTransactions(ctx, &v1.SubscribePendingTxsRequest{
		ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_TransferContract},
		Addresses:     [][]byte{toAddr.Bytes()},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Non-matching publishes (should be filtered even once registered).
	fake.Events().PublishPendingTx(eventbus.PendingTxEvent{Tx: wrongTypeTx})
	fake.Events().PublishPendingTx(eventbus.PendingTxEvent{Tx: wrongAddrTx})

	stop := startPublishLoop(func() {
		fake.Events().PublishPendingTx(eventbus.PendingTxEvent{Tx: matchTx, TxID: matchID})
	})
	ev, err := stream.Recv()
	stop()
	if err != nil {
		t.Fatalf("Recv pending: %v", err)
	}
	if !bytes.Equal(ev.GetTxId(), matchID.Bytes()) {
		t.Fatalf("TxId=%x want %x", ev.GetTxId(), matchID.Bytes())
	}
	if ev.GetTransaction() == nil {
		t.Fatal("Transaction nil")
	}
}

func TestSubscribePendingTransactionsInvalidAddress(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	ts := setupDefault(t, fake)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := ts.stream.SubscribePendingTransactions(ctx, &v1.SubscribePendingTxsRequest{
		Addresses: [][]byte{{0x01, 0x02}},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code=%v err=%v want InvalidArgument", status.Code(err), err)
	}
}

func TestSubscribeContractLogsFiltered(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	ts := setupDefault(t, fake)

	addrA := tronAddr(0xA1)
	addrB := tronAddr(0xB1)
	t1, t2, t3, t9 := hashOf(0x01), hashOf(0x02), hashOf(0x03), hashOf(0x09)
	txID := tron.TxID(hashOf(0x77))

	mkEv := func(addr tron.Address, topics ...tron.Hash) eventbus.ContractLogEvent {
		raw := make([][32]byte, len(topics))
		for i, h := range topics {
			raw[i] = [32]byte(h)
		}
		return eventbus.ContractLogEvent{
			BlockID: fake.GenesisID, Height: 1, TxID: txID, LogIndex: 7,
			ContractAddress: addr, Topics: raw, Data: []byte{0xde, 0xad},
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := ts.stream.SubscribeContractLogs(ctx, &v1.SubscribeLogsRequest{
		ContractAddresses: [][]byte{addrA.Bytes()},
		Topics: []*v1.TopicFilter{
			{Values: [][]byte{t1.Bytes(), t2.Bytes()}},
			{Values: [][]byte{t3.Bytes()}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	fake.Events().PublishLogs(mkEv(addrB, t1, t3))
	fake.Events().PublishLogs(mkEv(addrA, t9, t3))

	stop := startPublishLoop(func() {
		fake.Events().PublishLogs(mkEv(addrA, t2, t3))
	})
	ev, err := stream.Recv()
	stop()
	if err != nil {
		t.Fatalf("Recv log: %v", err)
	}
	if ev.GetHeight() != 1 || ev.GetLogIndex() != 7 {
		t.Fatalf("height/logIndex=%d/%d want 1/7", ev.GetHeight(), ev.GetLogIndex())
	}
	if !bytes.Equal(ev.GetLog().GetAddress(), addrA.Bytes()) {
		t.Fatalf("log address=%x want %x", ev.GetLog().GetAddress(), addrA.Bytes())
	}
	if len(ev.GetLog().GetTopics()) != 2 ||
		!bytes.Equal(ev.GetLog().GetTopics()[0], t2.Bytes()) ||
		!bytes.Equal(ev.GetLog().GetTopics()[1], t3.Bytes()) {
		t.Fatalf("topics=%x want [%x %x]", ev.GetLog().GetTopics(), t2.Bytes(), t3.Bytes())
	}
	if ev.GetRemoved() {
		t.Fatal("live log marked removed")
	}

	// A reorg's revocation must be distinguishable from a new log.
	revoked := mkEv(addrA, t2, t3)
	revoked.Removed = true
	fake.Events().PublishLogs(revoked)
	for !ev.GetRemoved() { // skip leftovers of the publish loop
		if ev, err = stream.Recv(); err != nil {
			t.Fatalf("Recv removed log: %v", err)
		}
	}
	if ev.GetLogIndex() != 7 || !bytes.Equal(ev.GetTxId(), txID.Bytes()) {
		t.Fatalf("removed log = %v", ev)
	}
}

func TestSubscribeContractLogsInvalidTopic(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	ts := setupDefault(t, fake)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := ts.stream.SubscribeContractLogs(ctx, &v1.SubscribeLogsRequest{
		Topics: []*v1.TopicFilter{{Values: [][]byte{{1, 2}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code=%v err=%v want InvalidArgument", status.Code(err), err)
	}
}

func TestBroadcastStream(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	ts := setupDefault(t, fake)
	owner, to := tronAddr(0x44), tronAddr(0x55)

	tx1, id1 := mustBuildTransfer(t, fake, owner, to, 1000)
	tx2, id2 := mustBuildTransfer(t, fake, owner, to, 2000)
	tx3, id3 := mustBuildTransfer(t, fake, owner, to, 3000)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := ts.stream.BroadcastStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sendRecv := func(tx *core.Transaction) *v1.BroadcastAck {
		t.Helper()
		if err := stream.Send(tx); err != nil {
			t.Fatalf("Send: %v", err)
		}
		ack, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv ack: %v", err)
		}
		return ack
	}
	if ack := sendRecv(tx1); !ack.GetAccepted() || !bytes.Equal(ack.GetTxId(), id1.Bytes()) {
		t.Fatalf("ack1=%v want accepted id1", ack)
	}
	if ack := sendRecv(tx2); !ack.GetAccepted() || !bytes.Equal(ack.GetTxId(), id2.Bytes()) {
		t.Fatalf("ack2=%v want accepted id2", ack)
	}
	if ack := sendRecv(&core.Transaction{}); ack.GetAccepted() || ack.GetErrorMessage() == "" {
		t.Fatalf("invalid ack=%v want rejected with message", ack)
	}
	// Stream stays alive after rejection.
	if ack := sendRecv(tx3); !ack.GetAccepted() || !bytes.Equal(ack.GetTxId(), id3.Bytes()) {
		t.Fatalf("ack3=%v want accepted id3", ack)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("final Recv err=%v want io.EOF", err)
	}
}

type fakeAdmin struct {
	backend.AdminBackend // the controls this service does not expose

	mu       sync.Mutex
	nextID   uint64
	snaps    map[uint64]bool
	offset   int64
	balAddr  tron.Address
	balSun   tron.SUN
	balSet   bool
	paramKey string
	paramVal int64
	paramSet bool
}

func newFakeAdmin() *fakeAdmin { return &fakeAdmin{snaps: map[uint64]bool{}} }

func (a *fakeAdmin) Snapshot(context.Context) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.nextID++
	a.snaps[a.nextID] = true
	return a.nextID, nil
}

func (a *fakeAdmin) Revert(_ context.Context, id uint64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.snaps[id] {
		return backend.Errorf(backend.ErrNotFound, "snapshot %d", id)
	}
	return nil
}

func (a *fakeAdmin) Mine(context.Context, uint64, int64) (*core.Block, error) {
	return &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{
		Number: 42, Timestamp: 1_700_000_000_000,
	}}}, nil
}

func (a *fakeAdmin) SetAccountBalance(_ context.Context, addr tron.Address, bal tron.SUN) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.balAddr, a.balSun, a.balSet = addr, bal, true
	return nil
}

func (a *fakeAdmin) IncreaseTime(_ context.Context, delta int64) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.offset += delta
	return a.offset, nil
}

func (a *fakeAdmin) SetChainParameter(_ context.Context, key string, val int64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.paramKey, a.paramVal, a.paramSet = key, val, true
	return nil
}

func TestAdminDevNet(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	adm := newFakeAdmin()
	fake.AdminControl = adm
	ts := setupDefault(t, fake)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	snap, err := ts.admin.Snapshot(ctx, &v1.SnapshotRequest{})
	if err != nil || snap.GetSnapshotId() != 1 {
		t.Fatalf("Snapshot=%v err=%v want id 1", snap, err)
	}
	mine, err := ts.admin.Mine(ctx, &v1.MineRequest{Blocks: 3, TimestampDeltaMs: 100})
	if err != nil {
		t.Fatalf("Mine: %v", err)
	}
	if mine.GetBlocksMined() != 3 || mine.GetHeight() != 42 || len(mine.GetBlockId()) != 32 {
		t.Fatalf("Mine=%v want {3 42 32bytes}", mine)
	}
	addr := tronAddr(0x66)
	bal, err := ts.admin.SetAccountBalance(ctx, &v1.SetBalanceRequest{Address: addr.Bytes(), BalanceSun: 12345})
	if err != nil {
		t.Fatalf("SetAccountBalance: %v", err)
	}
	if !bytes.Equal(bal.GetAddress(), addr.Bytes()) || bal.GetBalanceSun() != 12345 {
		t.Fatalf("SetBalance resp=%v", bal)
	}
	adm.mu.Lock()
	gotAddr, gotSun, gotSet := adm.balAddr, adm.balSun, adm.balSet
	adm.mu.Unlock()
	if !gotSet || gotAddr != addr || gotSun != tron.SUN(12345) {
		t.Fatalf("recorded balance addr=%v sun=%d set=%v", gotAddr, gotSun, gotSet)
	}
	// Strict 21-byte validation: 20-byte EVM form is rejected here.
	if _, err := ts.admin.SetAccountBalance(ctx, &v1.SetBalanceRequest{Address: addr.EVM().Bytes(), BalanceSun: 1}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("20B SetAccountBalance code=%v err=%v want InvalidArgument", status.Code(err), err)
	}
	it, err := ts.admin.IncreaseTime(ctx, &v1.IncreaseTimeRequest{TimestampDeltaMs: 5000})
	if err != nil || it.GetTimestampMs() != 5000 {
		t.Fatalf("IncreaseTime=%v err=%v want 5000", it, err)
	}
	scp, err := ts.admin.SetChainParameter(ctx, &v1.SetChainParameterRequest{Key: "getMinTransactionFee", Value: 100})
	if err != nil || scp.GetKey() != "getMinTransactionFee" || scp.GetValue() != 100 {
		t.Fatalf("SetChainParameter=%v err=%v", scp, err)
	}
	rev, err := ts.admin.Revert(ctx, &v1.RevertRequest{SnapshotId: 1})
	if err != nil || !rev.GetSuccess() {
		t.Fatalf("Revert=%v err=%v", rev, err)
	}
	if _, err := ts.admin.Revert(ctx, &v1.RevertRequest{SnapshotId: 999}); status.Code(err) != codes.NotFound {
		t.Fatalf("Revert unknown code=%v err=%v want NotFound", status.Code(err), err)
	}
}

func TestAdminFollowerDenied(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeFollower)
	fake.AdminControl = newFakeAdmin() // Admin() is false in follower mode
	ts := setupDefault(t, fake)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := ts.admin.Snapshot(ctx, &v1.SnapshotRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("Snapshot code=%v err=%v want PermissionDenied", status.Code(err), err)
	}
	if _, err := ts.admin.Mine(ctx, &v1.MineRequest{Blocks: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("Mine code=%v err=%v want PermissionDenied", status.Code(err), err)
	}
	if _, err := ts.admin.Revert(ctx, &v1.RevertRequest{SnapshotId: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("Revert code=%v err=%v want PermissionDenied", status.Code(err), err)
	}
	if _, err := ts.admin.SetAccountBalance(ctx, &v1.SetBalanceRequest{Address: tronAddr(0x66).Bytes(), BalanceSun: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("SetAccountBalance code=%v err=%v want PermissionDenied", status.Code(err), err)
	}
	if _, err := ts.admin.IncreaseTime(ctx, &v1.IncreaseTimeRequest{TimestampDeltaMs: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("IncreaseTime code=%v err=%v want PermissionDenied", status.Code(err), err)
	}
	if _, err := ts.admin.SetChainParameter(ctx, &v1.SetChainParameterRequest{Key: "k", Value: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("SetChainParameter code=%v err=%v want PermissionDenied", status.Code(err), err)
	}
}

// Headers are flushed right after the subscription registers on the
// EventBus, before any event is published: a client awaiting Header()
// must unblock promptly even when nothing has been published yet. This
// is the synchronization that prevents live-only subscriptions from
// missing events published while registration is still in flight.
func TestSubscribeHeadersUnblockBeforeEvents(t *testing.T) {
	fake := backend.NewFakeBackend(backend.ModeDevNet)
	ts := setupDefault(t, fake)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	blocks, err := ts.stream.SubscribeBlocks(ctx, &v1.SubscribeBlocksRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blocks.Header(); err != nil {
		t.Fatalf("blocks header: %v", err)
	}

	pending, err := ts.stream.SubscribePendingTransactions(ctx, &v1.SubscribePendingTxsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pending.Header(); err != nil {
		t.Fatalf("pending header: %v", err)
	}

	logs, err := ts.stream.SubscribeContractLogs(ctx, &v1.SubscribeLogsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := logs.Header(); err != nil {
		t.Fatalf("logs header: %v", err)
	}
}
