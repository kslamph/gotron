package follower

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// fakeTransport records broadcasts and fakes a peer count.
type fakeTransport struct {
	mu    sync.Mutex
	peers int
	calls int
	err   error
	last  *core.Transaction
}

func (f *fakeTransport) BroadcastTransaction(tx *core.Transaction) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.last = tx
	if f.err != nil {
		return 0, f.err
	}
	return f.peers, nil
}

func (f *fakeTransport) Peers() []*p2p.Peer {
	f.mu.Lock()
	defer f.mu.Unlock()
	return make([]*p2p.Peer, f.peers)
}

func subscribeBlocks(t *testing.T, bus *eventbus.Bus, start int64) *eventbus.BlockSubscription {
	t.Helper()
	sub, err := bus.SubscribeBlocks(context.Background(), eventbus.BlockFilter{
		StartBlock: start, IncludeTransactions: true, BufferSize: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sub.Close() })
	return sub
}

func recvBlock(t *testing.T, sub *eventbus.BlockSubscription) eventbus.BlockEvent {
	t.Helper()
	select {
	case ev := <-sub.C():
		return ev
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for block event")
		return eventbus.BlockEvent{}
	}
}

// TestEnginePipelineBusAndCache: blocks via OnBlock publish BlockNew /
// equiv on the bus in order; Head/Solid/BlockByNum/BlockByID serve the
// recent cache; mined txs are suppressed from pending afterwards.
func TestEnginePipelineBusAndCache(t *testing.T) {
	ws := defaultWitnesses(6)
	bus := eventbus.New(eventbus.Config{})
	sub := subscribeBlocks(t, bus, 0)
	pendingSub := subscribePending(t, bus)
	eng := NewEngine(Config{WitnessMode: WitnessStrict, Workers: 4}, bus, &fakeTransport{peers: 2})
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()

	cb := newChain(t, ws, 1000)
	anchorTx := signedTransfer(t, 31337, 7, 65)
	anchor := cb.block(ws[0], []*core.Transaction{anchorTx})
	eng.OnBlock(p2p.BlockEvent{ID: blockIDOf(t, anchor), Block: anchor})
	ev := recvBlock(t, sub)
	if ev.Type != eventbus.BlockNew || ev.Height != 1000 || ev.Block != anchor {
		t.Fatalf("first bus event = %+v", ev)
	}
	b1 := cb.block(ws[1], nil)
	eng.OnBlock(p2p.BlockEvent{ID: blockIDOf(t, b1), Block: b1})
	b2 := cb.block(ws[2], nil)
	eng.OnBlock(p2p.BlockEvent{ID: blockIDOf(t, b2), Block: b2})
	if ev := recvBlock(t, sub); ev.Height != 1001 || ev.Type != eventbus.BlockNew {
		t.Fatalf("second event = %+v", ev)
	}
	if ev := recvBlock(t, sub); ev.Height != 1002 {
		t.Fatalf("third event = %+v", ev)
	}
	if head, ok := eng.Head(); !ok || head != b2 {
		t.Fatal("Head() mismatch")
	}
	if _, ok := eng.Solid(); ok {
		t.Fatal("Solid() present before any BlockSolid")
	}
	if got, ok := eng.BlockByNum(1001); !ok || got != b1 {
		t.Fatal("BlockByNum(1001) mismatch")
	}
	if got, ok := eng.BlockByID(blockIDOf(t, anchor)); !ok || got != anchor {
		t.Fatal("BlockByID(anchor) mismatch")
	}
	if _, ok := eng.BlockByNum(9999); ok {
		t.Fatal("BlockByNum(9999) served phantom block")
	}
	// The anchor's tx is mined: gossiping it now must not emit pending.
	eng.OnTransactions(p2p.TxEvent{Txs: []*core.Transaction{anchorTx}})
	fresh := signedTransfer(t, 31338, 8, 65)
	eng.OnTransactions(p2p.TxEvent{Txs: []*core.Transaction{fresh}})
	evs := drainPending(t, pendingSub, 1)
	if evs[0].TxID != txIDOf(t, fresh) {
		t.Fatalf("pending event id %s want fresh %s", evs[0].TxID.Hex(), txIDOf(t, fresh).Hex())
	}
	s := eng.Stats()
	if s.ConnectedPeers != 2 || s.HeadHeight != 1002 || s.BlocksProcessed != 3 ||
		s.PendingVerified != 1 || s.PendingMinedDropped != 1 {
		t.Fatalf("stats = %+v", s)
	}
}

// TestEngineReorgAndSolidityOnBus: fork reorg + solidity events arrive
// on the bus in the contract order (Reorg, BlockNews..., BlockSolid).
func TestEngineReorgAndSolidityOnBus(t *testing.T) {
	ws := defaultWitnesses(4)
	bus := eventbus.New(eventbus.Config{})
	sub := subscribeBlocks(t, bus, 0)
	eng := NewEngine(Config{WitnessMode: WitnessStrict, SolidWitnessThreshold: 2, Workers: 2}, bus, nil)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()

	cb := newChain(t, ws, 1100)
	anchor := cb.block(ws[0], nil)
	eng.OnBlock(p2p.BlockEvent{ID: blockIDOf(t, anchor), Block: anchor})
	a1 := cb.block(ws[1], nil) // 1101 canonical
	a2 := cb.block(ws[2], nil) // 1102 canonical
	eng.OnBlock(p2p.BlockEvent{ID: blockIDOf(t, a1), Block: a1})
	eng.OnBlock(p2p.BlockEvent{ID: blockIDOf(t, a2), Block: a2})
	anchorID := blockIDOf(t, anchor)
	b1 := cb.blockFrom(1101, anchorID, ws[3], nil)
	b2 := cb.blockFrom(1102, blockIDOf(t, b1), ws[0], nil)
	b3 := cb.blockFrom(1103, blockIDOf(t, b2), ws[1], nil)
	eng.OnBlock(p2p.BlockEvent{ID: blockIDOf(t, b1), Block: b1})
	eng.OnBlock(p2p.BlockEvent{ID: blockIDOf(t, b2), Block: b2})
	eng.OnBlock(p2p.BlockEvent{ID: blockIDOf(t, b3), Block: b3})

	var got []eventbus.BlockEvent
	// Anchor..a2 (3 BlockNew) + BlockSolid(1100) [threshold 2: after a2,
	// distinct followers of 1100 are ws1,ws2] ... count precisely below
	// by draining until head 1103 BlockNew seen plus its solids.
	for {
		ev := recvBlock(t, sub)
		got = append(got, ev)
		if ev.Type == eventbus.BlockNew && ev.Height == 1103 {
			// Solidity for 1101/1102 may follow immediately after; give
			// a short settle then drain any ready events non-blockingly.
			time.Sleep(20 * time.Millisecond)
			for {
				select {
				case extra := <-sub.C():
					got = append(got, extra)
					continue
				default:
				}
				goto drained
			}
		}
	}
drained:
	types := make([]string, len(got))
	for i, e := range got {
		types[i] = btypeName(e.Type) + "@" + itoa(e.Height)
	}
	t.Logf("bus events: %v", types)
	// Find the BlockReorg and assert ordering around it.
	reorgIdx := -1
	for i, e := range got {
		if e.Type == eventbus.BlockReorg {
			reorgIdx = i
		}
	}
	if reorgIdx < 0 {
		t.Fatalf("no BlockReorg on bus: %v", types)
	}
	if len(got[reorgIdx].RemovedBlocks) != 2 {
		t.Fatalf("reorg RemovedBlocks = %d, want 2", len(got[reorgIdx].RemovedBlocks))
	}
	// After reorg: BlockNew 1101,1102,1103 in order.
	if reorgIdx+3 >= len(got) ||
		got[reorgIdx+1].Type != eventbus.BlockNew || got[reorgIdx+1].Height != 1101 ||
		got[reorgIdx+2].Type != eventbus.BlockNew || got[reorgIdx+2].Height != 1102 ||
		got[reorgIdx+3].Type != eventbus.BlockNew || got[reorgIdx+3].Height != 1103 {
		t.Fatalf("post-reorg BlockNews wrong: %v", types)
	}
	if s := eng.Stats(); s.Reorgs != 1 {
		t.Fatalf("stats reorgs = %+v", s)
	}
}

func btypeName(e eventbus.BlockEventType) string {
	switch e {
	case eventbus.BlockNew:
		return "NEW"
	case eventbus.BlockSolid:
		return "SOLID"
	case eventbus.BlockReorg:
		return "REORG"
	default:
		return "?"
	}
}

func itoa(h int64) string {
	if h == 0 {
		return "0"
	}
	neg := h < 0
	if neg {
		h = -h
	}
	var buf [20]byte
	i := len(buf)
	for h > 0 {
		i--
		buf[i] = byte('0' + h%10)
		h /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// TestEngineBroadcastValidation: shape/signature validation, ErrNoPeers
// at zero peers, success publishes locally exactly once.
func TestEngineBroadcastValidation(t *testing.T) {
	bus := eventbus.New(eventbus.Config{})
	sub := subscribePending(t, bus)
	ft := &fakeTransport{peers: 0}
	eng := NewEngine(Config{Workers: 2}, bus, ft)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()

	tx := signedTransfer(t, 777001, 3, 68) // trailing bytes allowed
	id, n, err := eng.BroadcastTransaction(context.Background(), tx)
	if !errors.Is(err, ErrNoPeers) || n != 0 || id != txIDOf(t, tx) {
		t.Fatalf("zero peers: id=%s n=%d err=%v", id.Hex(), n, err)
	}
	select {
	case ev := <-sub.C():
		t.Fatalf("local publish on ErrNoPeers: %+v", ev)
	default:
	}
	ft.mu.Lock()
	ft.peers = 3
	ft.mu.Unlock()
	id, n, err = eng.BroadcastTransaction(context.Background(), tx)
	if err != nil || n != 3 || id != txIDOf(t, tx) {
		t.Fatalf("broadcast: id=%s n=%d err=%v", id.Hex(), n, err)
	}
	evs := drainPending(t, sub, 1)
	if evs[0].TxID != id {
		t.Fatalf("local event id %s want %s", evs[0].TxID.Hex(), id.Hex())
	}
	// Gossip of the same tx afterwards is a dedup hit, not a re-emit.
	eng.OnTransactions(p2p.TxEvent{Txs: []*core.Transaction{tx}})
	waitFor(t, "duplicate counted", func() bool { return eng.Stats().PendingDuplicates == 1 })

	// Validation failures.
	noRaw := &core.Transaction{}
	if _, _, err := eng.BroadcastTransaction(context.Background(), noRaw); err == nil {
		t.Error("nil raw_data broadcast accepted")
	}
	short := signedTransfer(t, 777002, 1, 65)
	short.Signature[0] = short.Signature[0][:64]
	if _, _, err := eng.BroadcastTransaction(context.Background(), short); err == nil {
		t.Error("64-byte signature broadcast accepted")
	}
	badSig := signedTransfer(t, 777003, 1, 65)
	for i := range badSig.Signature[0] {
		badSig.Signature[0][i] = 0
	}
	if _, _, err := eng.BroadcastTransaction(context.Background(), badSig); err == nil {
		t.Error("unrecoverable signature broadcast accepted")
	}
	noContract := signedTransfer(t, 777004, 1, 65)
	noContract.RawData.Contract = nil
	if _, _, err := eng.BroadcastTransaction(context.Background(), noContract); err == nil {
		t.Error("contract-less broadcast accepted")
	}
	// Transport error propagates.
	ft.mu.Lock()
	ft.err = errors.New("boom")
	ft.mu.Unlock()
	if _, _, err := eng.BroadcastTransaction(context.Background(), signedTransfer(t, 777005, 1, 65)); err == nil {
		t.Error("transport error swallowed")
	}
	// No transport at all.
	eng2 := NewEngine(Config{}, bus, nil)
	if _, _, err := eng2.BroadcastTransaction(context.Background(), tx); !errors.Is(err, ErrNoPeers) {
		t.Errorf("nil transport err = %v, want ErrNoPeers", err)
	}
}

// TestEngineSuppressLocalPublish.
func TestEngineSuppressLocalPublish(t *testing.T) {
	bus := eventbus.New(eventbus.Config{})
	sub := subscribePending(t, bus)
	eng := NewEngine(Config{SuppressLocalPublish: true}, bus, &fakeTransport{peers: 1})
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()
	tx := signedTransfer(t, 888001, 1, 65)
	if _, n, err := eng.BroadcastTransaction(context.Background(), tx); err != nil || n != 1 {
		t.Fatalf("broadcast n=%d err=%v", n, err)
	}
	select {
	case ev := <-sub.C():
		t.Fatalf("unexpected local publish %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestNewWithManagerNoNetwork: constructing an owned-manager engine
// does no network I/O; Stop without Start is clean.
func TestNewWithManagerNoNetwork(t *testing.T) {
	eng, err := NewWithManager(Config{}, eventbus.New(eventbus.Config{}), p2p.Nile())
	if err != nil {
		t.Fatal(err)
	}
	if eng.Manager() == nil {
		t.Fatal("owned manager is nil")
	}
	// HeadMirror default: genesis until a block is fetched.
	if got := eng.Manager().Head(); got != p2p.Nile().Genesis {
		t.Fatalf("manager head = %s, want genesis", got.Hex())
	}
	eng.Stop()
	eng.Stop() // idempotent
}

// TestEngineStopNoGoroutineLeak: Start/Stop cycles leave no workers.
func TestEngineStopNoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	for i := 0; i < 3; i++ {
		bus := eventbus.New(eventbus.Config{})
		eng := NewEngine(Config{Workers: 4}, bus, &fakeTransport{peers: 1})
		if err := eng.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		tx := signedTransfer(t, uint64(990000+i), 1, 65)
		eng.OnTransactions(p2p.TxEvent{Txs: []*core.Transaction{tx}})
		eng.Stop()
		if err := eng.AddBlock(nil, tron.BlockID{}); !errors.Is(err, ErrStopped) {
			t.Fatalf("AddBlock after Stop err = %v, want ErrStopped", err)
		}
		bus.Close()
	}
	waitFor(t, "goroutines to settle to baseline", func() bool {
		n := runtime.NumGoroutine()
		return n <= before+2
	})
}

// TestEngineAncestorPrependMinesTxs: a block joining silently as the
// head's missing ancestor has its txs marked mined (no pending emit).
func TestEngineAncestorPrependMinesTxs(t *testing.T) {
	ws := defaultWitnesses(3)
	bus := eventbus.New(eventbus.Config{})
	pendingSub := subscribePending(t, bus)
	eng := NewEngine(Config{WitnessMode: WitnessStrict, Workers: 2}, bus, nil)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()
	cb := newChain(t, ws, 1200)
	parentTx := signedTransfer(t, 424243, 4, 65)
	parent := cb.block(ws[0], []*core.Transaction{parentTx}) // 1200
	child := cb.block(ws[1], nil)                            // 1201, parent=1200
	// Child first: bootstraps as anchor. Parent prepends silently.
	if err := eng.AddBlock(child, blockIDOf(t, child)); err != nil {
		t.Fatal(err)
	}
	if err := eng.AddBlock(parent, blockIDOf(t, parent)); err != nil {
		t.Fatal(err)
	}
	if got, ok := eng.BlockByNum(1200); !ok || got != parent {
		t.Fatal("prepended parent not in canonical cache")
	}
	eng.OnTransactions(p2p.TxEvent{Txs: []*core.Transaction{parentTx}})
	waitFor(t, "parent tx mined-dropped", func() bool {
		return eng.Stats().PendingMinedDropped == 1
	})
	select {
	case ev := <-pendingSub.C():
		t.Fatalf("pending emitted for ancestor-mined tx: %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}
}
