package eventbus

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

const recvTimeout = 5 * time.Second

func blockID(h int64) tron.BlockID {
	var sum [32]byte
	sum[0] = byte(h >> 8)
	sum[1] = byte(h)
	return tron.NewBlockID(uint64(h), sum)
}

func blockEv(h int64) BlockEvent {
	return BlockEvent{Type: BlockNew, Height: h, BlockID: blockID(h), Block: sampleBlock(h, 1)}
}

func recvN[T any](t *testing.T, sub *Subscription[T], n int) []T {
	t.Helper()
	out := make([]T, 0, n)
	for len(out) < n {
		select {
		case ev, ok := <-sub.C():
			if !ok {
				t.Fatalf("channel closed after %d/%d events", len(out), n)
			}
			out = append(out, ev)
		case <-time.After(recvTimeout):
			t.Fatalf("timeout after %d/%d events", len(out), n)
		}
	}
	return out
}

func expectNoEvent[T any](t *testing.T, sub *Subscription[T]) {
	t.Helper()
	select {
	case ev, ok := <-sub.C():
		if !ok {
			t.Fatal("channel unexpectedly closed")
		}
		t.Fatalf("unexpected event: %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}
}

func expectClosed[T any](t *testing.T, sub *Subscription[T]) {
	t.Helper()
	deadline := time.After(recvTimeout)
	for {
		select {
		case _, ok := <-sub.C():
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("channel not closed within timeout")
		}
	}
}

func heights(evs []BlockEvent) []int64 {
	out := make([]int64, len(evs))
	for i, ev := range evs {
		out[i] = ev.Height
	}
	return out
}

func assertHeights(t *testing.T, got []BlockEvent, wantFirst, wantLast int64) {
	t.Helper()
	if len(got) == 0 {
		t.Fatal("no events")
	}
	for i, ev := range got {
		want := wantFirst + int64(i)
		if ev.Height != want {
			t.Fatalf("events[%d].Height = %d, want %d (sequence %v)", i, ev.Height, want, heights(got))
		}
	}
	if last := got[len(got)-1].Height; last != wantLast {
		t.Fatalf("last height = %d, want %d (sequence %v)", last, wantLast, heights(got))
	}
}

// --- replay -> live handoff --------------------------------------------------

func TestReplayThenLiveBlocks(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	for h := int64(1); h <= 10; h++ {
		bus.PublishBlock(blockEv(h))
	}
	sub, err := bus.SubscribeBlocks(context.Background(),
		BlockFilter{StartBlock: 5, IncludeTransactions: true, BufferSize: 64})
	if err != nil {
		t.Fatal(err)
	}
	got := recvN(t, sub, 6)
	assertHeights(t, got, 5, 10)
	for _, ev := range got {
		if len(ev.Block.Transactions) != 1 {
			t.Fatalf("height %d: want transactions, got %d", ev.Height, len(ev.Block.Transactions))
		}
	}
	bus.PublishBlock(blockEv(11))
	bus.PublishBlock(blockEv(12))
	assertHeights(t, recvN(t, sub, 2), 11, 12)
}

func TestReplayGaplessConcurrentBlocks(t *testing.T) {
	for trial := 0; trial < 25; trial++ {
		bus := New(Config{RecentBlocksCap: 512})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for h := int64(1); h <= 200; h++ {
				bus.PublishBlock(blockEv(h))
			}
		}()
		sub, err := bus.SubscribeBlocks(context.Background(),
			BlockFilter{StartBlock: 100, BufferSize: 512})
		if err != nil {
			t.Fatal(err)
		}
		got := recvN(t, sub, 101) // exactly 100..200: no gaps, no dups
		assertHeights(t, got, 100, 200)
		wg.Wait()
		sub.Close()
		bus.Close()
	}
}

func TestReplayGaplessConcurrentBlocksFromOne(t *testing.T) {
	for trial := 0; trial < 10; trial++ {
		bus := New(Config{RecentBlocksCap: 512})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for h := int64(1); h <= 200; h++ {
				bus.PublishBlock(blockEv(h))
			}
		}()
		sub, err := bus.SubscribeBlocks(context.Background(),
			BlockFilter{StartBlock: 1, BufferSize: 512})
		if err != nil {
			t.Fatal(err)
		}
		assertHeights(t, recvN(t, sub, 200), 1, 200)
		wg.Wait()
		sub.Close()
		bus.Close()
	}
}

// Regression (review P1): with a non-default ring capacity, the default
// subscription buffer must still hold a full replay — derived from the
// configured capacity, not from a fixed constant.
func TestDefaultBufferHoldsFullReplayCustomRing(t *testing.T) {
	bus := New(Config{RecentBlocksCap: 1024})
	defer bus.Close()
	for h := int64(1); h <= 1024; h++ {
		bus.PublishBlock(blockEv(h))
	}
	sub, err := bus.SubscribeBlocks(context.Background(), BlockFilter{StartBlock: 1})
	if err != nil {
		t.Fatal(err)
	}
	assertHeights(t, recvN(t, sub, 1024), 1, 1024)
}

// Regression (review P1): even with the default ring completely full, a
// live publish landing before the consumer's first receive must not
// displace the first replayed event (buffer has headroom over the ring).
func TestDefaultBufferHeadroomDefaultRing(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	for h := int64(1); h <= DefaultRecentBlocksCap; h++ {
		bus.PublishBlock(blockEv(h))
	}
	sub, err := bus.SubscribeBlocks(context.Background(), BlockFilter{StartBlock: 1})
	if err != nil {
		t.Fatal(err)
	}
	bus.PublishBlock(blockEv(DefaultRecentBlocksCap + 1))
	got := recvN(t, sub, 2)
	if got[0].Height != 1 {
		t.Fatalf("first delivered height = %d, want 1 (replay start displaced)", got[0].Height)
	}
}

func TestLiveTailOnlyNoReplay(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	bus.PublishBlock(blockEv(1))
	bus.PublishBlock(blockEv(2))
	sub, err := bus.SubscribeBlocks(context.Background(), BlockFilter{BufferSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	expectNoEvent(t, sub)
	bus.PublishBlock(blockEv(3))
	assertHeights(t, recvN(t, sub, 1), 3, 3)
}

func TestReplayOlderThanRingStartsAtOldestRetained(t *testing.T) {
	bus := New(Config{RecentBlocksCap: 4})
	defer bus.Close()
	for h := int64(1); h <= 10; h++ {
		bus.PublishBlock(blockEv(h))
	}
	sub, err := bus.SubscribeBlocks(context.Background(),
		BlockFilter{StartBlock: 1, BufferSize: 16})
	if err != nil {
		t.Fatal(err)
	}
	assertHeights(t, recvN(t, sub, 4), 7, 10)
}

func TestHeaderOnlyDeliveryDoesNotMutatePublishedBlock(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	blk := sampleBlock(5, 3)
	ev := BlockEvent{Type: BlockReorg, Height: 5, BlockID: blockID(5), Block: blk,
		RemovedBlocks: []*core.Block{sampleBlock(4, 2)}}
	bus.PublishBlock(ev)
	if len(blk.Transactions) != 3 {
		t.Fatal("publish mutated caller block")
	}
	sub, err := bus.SubscribeBlocks(context.Background(),
		BlockFilter{StartBlock: 5, IncludeTransactions: false, BufferSize: 4})
	if err != nil {
		t.Fatal(err)
	}
	got := recvN(t, sub, 1)[0]
	if len(got.Block.Transactions) != 0 || len(got.RemovedBlocks[0].Transactions) != 0 {
		t.Fatalf("expected header-only, got txs=%d removedTxs=%d", len(got.Block.Transactions), len(got.RemovedBlocks[0].Transactions))
	}
	if len(blk.Transactions) != 3 || len(ev.RemovedBlocks[0].Transactions) != 2 {
		t.Fatal("delivery mutated the shared (ring) block")
	}
}

func TestBlockEventTypeFilterOnBus(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	sub, err := bus.SubscribeBlocks(context.Background(),
		BlockFilter{EventTypes: []BlockEventType{BlockSolid}, BufferSize: 16})
	if err != nil {
		t.Fatal(err)
	}
	bus.PublishBlock(BlockEvent{Type: BlockNew, Height: 1})
	bus.PublishBlock(BlockEvent{Type: BlockSolid, Height: 1, BlockID: blockID(1)})
	bus.PublishBlock(BlockEvent{Type: BlockReorg, Height: 2})
	bus.PublishBlock(BlockEvent{Type: BlockSolid, Height: 2, BlockID: blockID(2)})
	got := recvN(t, sub, 2)
	for _, ev := range got {
		if ev.Type != BlockSolid {
			t.Fatalf("got type %v, want SOLID only", ev.Type)
		}
	}
}

func TestBlockNormalizationFromHeader(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	sub, err := bus.SubscribeBlocks(context.Background(), BlockFilter{BufferSize: 4, IncludeTransactions: true})
	if err != nil {
		t.Fatal(err)
	}
	bus.PublishBlock(BlockEvent{Type: BlockNew, Block: sampleBlock(42, 1)})
	got := recvN(t, sub, 1)[0]
	if got.Height != 42 || got.BlockID.IsZero() || got.BlockID.Height() != 42 {
		t.Fatalf("normalized ev = height %d id %v", got.Height, got.BlockID)
	}
	if got.TimestampMs != 1042 {
		t.Fatalf("TimestampMs = %d, want header ts 1042", got.TimestampMs)
	}
}

// --- pending txs -------------------------------------------------------------

func TestPendingTxExtractionAndFilteringOnBus(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	owner, contractAddr, dest := addr(0x11), addr(0x22), addr(0x33)

	triggerSub, err := bus.SubscribePendingTxs(context.Background(), PendingTxFilter{
		ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_TriggerSmartContract},
		BufferSize:    16})
	if err != nil {
		t.Fatal(err)
	}
	destSub, err := bus.SubscribePendingTxs(context.Background(), PendingTxFilter{
		Addresses:  []tron.Address{dest},
		BufferSize: 16})
	if err != nil {
		t.Fatal(err)
	}

	// Raw publishes: no metadata supplied — bus must extract it.
	bus.PublishPendingTx(PendingTxEvent{Tx: transferTx(t, owner, dest)})
	bus.PublishPendingTx(PendingTxEvent{Tx: triggerTx(t, owner, contractAddr)})
	bus.PublishPendingTx(PendingTxEvent{Tx: freezeV2Tx(t, owner)})
	bus.PublishPendingTx(PendingTxEvent{Tx: delegateTx(t, owner, dest)})

	trig := recvN(t, triggerSub, 1)[0]
	if len(trig.ContractTypes) != 1 || trig.ContractTypes[0] != core.Transaction_Contract_TriggerSmartContract {
		t.Fatalf("trigger types = %v", trig.ContractTypes)
	}
	if !containsAddr(trig.TouchedAddresses, owner) || !containsAddr(trig.TouchedAddresses, contractAddr) {
		t.Fatalf("trigger addrs = %v", trig.TouchedAddresses)
	}
	if trig.TxID.IsZero() || trig.ReceivedAtMs == 0 {
		t.Fatalf("trigger event missing id/time: %+v", trig)
	}
	expectNoEvent(t, triggerSub)

	// destSub: transfer (to=dest) and delegate (receiver=dest).
	got := recvN(t, destSub, 2)
	if got[0].TxID == got[1].TxID {
		t.Fatal("destSub events must be the transfer and the delegate, not duplicates")
	}
	for _, ev := range got {
		if !containsAddr(ev.TouchedAddresses, dest) {
			t.Fatalf("destSub event missing dest addr: %v", ev.TouchedAddresses)
		}
	}
	expectNoEvent(t, destSub)
}

func TestPendingTxFilterMatrixOnBus(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	owner, other := addr(0x11), addr(0x22)
	freezeSub, err := bus.SubscribePendingTxs(context.Background(), PendingTxFilter{
		ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_FreezeBalanceV2Contract},
		Addresses:     []tron.Address{owner, other},
		BufferSize:    8})
	if err != nil {
		t.Fatal(err)
	}
	bus.PublishPendingTx(PendingTxEvent{Tx: freezeV2Tx(t, addr(0x99))})   // wrong owner
	bus.PublishPendingTx(PendingTxEvent{Tx: transferTx(t, owner, other)}) // wrong type
	bus.PublishPendingTx(PendingTxEvent{Tx: freezeV2Tx(t, owner)})        // hit
	recvN(t, freezeSub, 1)
	expectNoEvent(t, freezeSub)
}

// --- logs --------------------------------------------------------------------

func logEv(h int64, c tron.Address, topics ...tron.Hash) ContractLogEvent {
	ev := ContractLogEvent{Height: h, BlockID: blockID(h), TxID: TxIDFor(nil), ContractAddress: c, LogIndex: 0}
	for _, tp := range topics {
		ev.Topics = append(ev.Topics, [32]byte(tp))
	}
	return ev
}

func TestLogReplayThenLiveWithFilters(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	c1, c2 := addr(0x11), addr(0x22)
	t0 := hash(0xA0)
	for h := int64(1); h <= 5; h++ {
		bus.PublishLogs(logEv(h, c1, t0))
	}
	bus.PublishLogs(logEv(3, c2, t0))         // wrong contract
	bus.PublishLogs(logEv(4, c1, hash(0xFF))) // wrong topic
	sub, err := bus.SubscribeLogs(context.Background(), LogFilter{
		StartBlock:        3,
		ContractAddresses: []tron.Address{c1},
		Topics:            [][]tron.Hash{{t0}},
		BufferSize:        64})
	if err != nil {
		t.Fatal(err)
	}
	got := recvN(t, sub, 3) // heights 3,4,5 from c1 with t0
	for i, ev := range got {
		if want := int64(3 + i); ev.Height != want || ev.ContractAddress != c1 {
			t.Fatalf("replay[%d] = h%d addr %v, want h%d c1", i, ev.Height, ev.ContractAddress, want)
		}
	}
	bus.PublishLogs(logEv(6, c2, t0)) // filtered out
	bus.PublishLogs(logEv(6, c1, t0)) // live hit
	live := recvN(t, sub, 1)[0]
	if live.Height != 6 || live.ContractAddress != c1 {
		t.Fatalf("live = %+v", live)
	}
	expectNoEvent(t, sub)
}

func TestLogReplayGaplessConcurrent(t *testing.T) {
	for trial := 0; trial < 10; trial++ {
		bus := New(Config{RecentLogsCap: 512})
		c1 := addr(0x11)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for h := int64(1); h <= 200; h++ {
				bus.PublishLogs(logEv(h, c1))
			}
		}()
		sub, err := bus.SubscribeLogs(context.Background(), LogFilter{StartBlock: 50, BufferSize: 512})
		if err != nil {
			t.Fatal(err)
		}
		got := recvN(t, sub, 151)
		for i, ev := range got {
			if want := int64(50 + i); ev.Height != want {
				t.Fatalf("trial %d idx %d height %d want %d", trial, i, ev.Height, want)
			}
		}
		wg.Wait()
		sub.Close()
		bus.Close()
	}
}

// --- backpressure --------------------------------------------------------------

func TestSlowSubscriberDisconnect(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	slow, err := bus.SubscribeBlocks(context.Background(),
		BlockFilter{BufferSize: 2, Backpressure: BackpressureDisconnectSlow})
	if err != nil {
		t.Fatal(err)
	}
	fast, err := bus.SubscribeBlocks(context.Background(), BlockFilter{BufferSize: 64})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for h := int64(1); h <= 10; h++ {
			bus.PublishBlock(blockEv(h)) // must never stall on slow
		}
	}()
	select {
	case <-done:
	case <-time.After(recvTimeout):
		t.Fatal("publisher blocked on slow subscriber")
	}
	expectClosed(t, slow)
	if !errors.Is(slow.Err(), ErrSlowSubscriber) {
		t.Fatalf("slow.Err() = %v, want ErrSlowSubscriber", slow.Err())
	}
	got := recvN(t, fast, 10)
	assertHeights(t, got, 1, 10)
}

func TestSlowSubscriberDisconnectDuringReplay(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	for h := int64(1); h <= 10; h++ {
		bus.PublishBlock(blockEv(h))
	}
	sub, err := bus.SubscribeBlocks(context.Background(), BlockFilter{
		StartBlock: 1, BufferSize: 2, Backpressure: BackpressureDisconnectSlow})
	if sub != nil || !errors.Is(err, ErrSlowSubscriber) {
		t.Fatalf("subscribe = (%v, %v), want (nil, ErrSlowSubscriber): replay overflow must fail the subscribe call", sub, err)
	}
}

func TestDropOldestKeepsNewest(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	sub, err := bus.SubscribeBlocks(context.Background(), BlockFilter{BufferSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	for h := int64(1); h <= 5; h++ {
		bus.PublishBlock(blockEv(h))
	}
	got := recvN(t, sub, 2)
	if got[0].Height != 4 || got[1].Height != 5 {
		t.Fatalf("drop-oldest retained %v, want [4 5]", heights(got))
	}
	if sub.Err() != nil {
		t.Fatalf("drop-oldest sub must stay alive, Err=%v", sub.Err())
	}
	bus.PublishBlock(blockEv(6))
	assertHeights(t, recvN(t, sub, 1), 6, 6)
}

// --- lifecycle -----------------------------------------------------------------

func TestContextCancellationClosesSubscription(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	ctx, cancel := context.WithCancel(context.Background())
	sub, err := bus.SubscribeBlocks(ctx, BlockFilter{BufferSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	bus.PublishBlock(blockEv(1))
	recvN(t, sub, 1)
	cancel()
	expectClosed(t, sub)
	if !errors.Is(sub.Err(), context.Canceled) {
		t.Fatalf("Err() = %v, want context.Canceled", sub.Err())
	}
	// Publishing after cancellation must not panic or deliver.
	bus.PublishBlock(blockEv(2))
}

func TestSubscribeWithCancelledContextFails(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := bus.SubscribeBlocks(ctx, BlockFilter{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestBusCloseClosesAllSubscriptions(t *testing.T) {
	bus := New(Config{})
	bs, err := bus.SubscribeBlocks(context.Background(), BlockFilter{BufferSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	ts, err := bus.SubscribePendingTxs(context.Background(), PendingTxFilter{BufferSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	ls, err := bus.SubscribeLogs(context.Background(), LogFilter{BufferSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	bus.PublishBlock(blockEv(1))
	bus.Close()
	expectClosed(t, bs)
	expectClosed(t, ts)
	expectClosed(t, ls)
	for name, s := range map[string]error{"blocks": bs.Err(), "txs": ts.Err(), "logs": ls.Err()} {
		if !errors.Is(s, ErrBusClosed) {
			t.Errorf("%s Err() = %v, want ErrBusClosed", name, s)
		}
	}
	// Post-close publishes are no-ops (no panic), subscribes fail.
	bus.PublishBlock(blockEv(2))
	bus.PublishPendingTx(PendingTxEvent{Tx: transferTx(t, addr(1), addr(2))})
	bus.PublishLogs(logEv(2, addr(1)))
	if _, err := bus.SubscribeBlocks(context.Background(), BlockFilter{}); !errors.Is(err, ErrBusClosed) {
		t.Fatalf("subscribe after close err = %v", err)
	}
	bus.Close() // idempotent
}

func TestVoluntaryCloseIdempotentAndStopsDelivery(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	sub, err := bus.SubscribeBlocks(context.Background(), BlockFilter{BufferSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	bus.PublishBlock(blockEv(1))
	sub.Close()
	sub.Close() // idempotent, no double-close panic
	if sub.Err() != nil {
		t.Fatalf("voluntary close Err = %v, want nil", sub.Err())
	}
	got := recvN(t, sub, 1) // buffered event still readable after close
	if got[0].Height != 1 {
		t.Fatalf("buffered = %v", got[0].Height)
	}
	expectClosed(t, sub)
	bus.PublishBlock(blockEv(2)) // not delivered; panics would fail here
}

func TestConcurrentPublishSubscribeCloseRace(t *testing.T) {
	bus := New(Config{RecentBlocksCap: 128, RecentLogsCap: 128})
	var wg sync.WaitGroup
	stop := make(chan struct{})
	// Publishers
	for p := 0; p < 3; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for h := int64(1); ; h++ {
				select {
				case <-stop:
					return
				default:
				}
				bus.PublishBlock(blockEv(h))
				bus.PublishLogs(logEv(h, addr(0x11)))
				bus.PublishPendingTx(PendingTxEvent{Tx: transferTx(t, addr(1), addr(2))})
			}
		}()
	}
	// Churn subscribers: subscribe, drain briefly, close, cancel.
	for i := 0; i < 30; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		bs, err := bus.SubscribeBlocks(ctx, BlockFilter{StartBlock: 1, BufferSize: 4, Backpressure: BackpressureDropOldest})
		if err == nil {
			go func() {
				for range bs.C() {
				}
			}()
			bs.Close()
		}
		ls, err := bus.SubscribeLogs(ctx, LogFilter{BufferSize: 4, Backpressure: BackpressureDisconnectSlow})
		if err == nil {
			go func() {
				for range ls.C() {
				}
			}()
			ls.Close()
		}
		cancel()
	}
	close(stop)
	wg.Wait()
	bus.Close()
}

func TestNoGoroutineLeakAfterClose(t *testing.T) {
	// Warm up, then baseline.
	bus := New(Config{})
	warm, _ := bus.SubscribeBlocks(context.Background(), BlockFilter{})
	warm.Close()
	bus.Close()
	time.Sleep(50 * time.Millisecond)
	runtime.GC()
	before := runtime.NumGoroutine()

	bus = New(Config{})
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		s1, err := bus.SubscribeBlocks(ctx, BlockFilter{BufferSize: 4})
		if err != nil {
			t.Fatal(err)
		}
		s2, err := bus.SubscribePendingTxs(ctx, PendingTxFilter{BufferSize: 4})
		if err != nil {
			t.Fatal(err)
		}
		s3, err := bus.SubscribeLogs(ctx, LogFilter{BufferSize: 4})
		if err != nil {
			t.Fatal(err)
		}
		_ = s1
		_ = s2
		_ = s3
		cancel() // watcher goroutines must exit on their own
	}
	bus.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if n := runtime.NumGoroutine(); n <= before+2 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutines leaked: before=%d now=%d", before, runtime.NumGoroutine())
}

func TestLogReplayIsCanonicalOnly(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	ctx := context.Background()
	live, err := bus.SubscribeLogs(ctx, LogFilter{})
	if err != nil {
		t.Fatal(err)
	}
	log := func(height, index int64, removed bool) ContractLogEvent {
		return ContractLogEvent{Height: height, BlockID: blockID(height), LogIndex: index, Removed: removed}
	}
	bus.PublishLogs(log(1, 0, false), log(2, 0, false), log(2, 1, false))
	bus.PublishLogs(log(2, 1, true), log(2, 0, true))
	bus.PublishLogs(log(2, 0, false))
	if got := len(live.C()); got != 6 {
		t.Fatalf("live got %d events, want 6", got)
	}
	replay, err := bus.SubscribeLogs(ctx, LogFilter{StartBlock: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(replay.C()); got != 2 {
		t.Fatalf("replay got %d events, want 2", got)
	}
	for _, height := range []int64{1, 2} {
		if ev := <-replay.C(); ev.Height != height || ev.LogIndex != 0 || ev.Removed {
			t.Fatalf("replayed %+v", ev)
		}
	}
}

func TestLogSubscribeHookAndFailLogs(t *testing.T) {
	bus := New(Config{})
	defer bus.Close()
	ctx := context.Background()
	first, err := bus.SubscribeLogs(ctx, LogFilter{StartBlock: 7})
	if err != nil {
		t.Fatal(err)
	}
	var starts []int64
	bus.SetLogSubscribeHook(func(start int64) { starts = append(starts, start) })
	if _, err := bus.SubscribeLogs(ctx, LogFilter{}); err != nil {
		t.Fatal(err)
	}
	if len(starts) != 2 || starts[0] != 7 || starts[1] != 0 {
		t.Fatalf("hook calls %v", starts)
	}
	bus.PublishLog(ContractLogEvent{Height: 7})
	bus.FailLogs(ErrLogsInterrupted)
	<-first.Done()
	if !errors.Is(first.Err(), ErrLogsInterrupted) {
		t.Fatalf("err %v", first.Err())
	}
	again, err := bus.SubscribeLogs(ctx, LogFilter{StartBlock: 1})
	if err != nil || len(again.C()) != 0 {
		t.Fatalf("after failure: %v, %d replayed", err, len(again.C()))
	}
}
