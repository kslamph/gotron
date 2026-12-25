package follower

import (
	"context"
	"crypto/sha256"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// waitFor polls cond until true or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func subscribePending(t *testing.T, bus *eventbus.Bus) *eventbus.PendingTxSubscription {
	t.Helper()
	sub, err := bus.SubscribePendingTxs(context.Background(), eventbus.PendingTxFilter{BufferSize: 8192})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sub.Close() })
	return sub
}

func drainPending(t *testing.T, sub *eventbus.PendingTxSubscription, n int) []eventbus.PendingTxEvent {
	t.Helper()
	out := make([]eventbus.PendingTxEvent, 0, n)
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for len(out) < n {
		select {
		case ev, ok := <-sub.C():
			if !ok {
				t.Fatalf("pending subscription closed after %d/%d events", len(out), n)
			}
			out = append(out, ev)
		case <-timer.C:
			t.Fatalf("timeout draining pending txs: got %d/%d", len(out), n)
		}
	}
	return out
}

func signedTransfer(t *testing.T, seed uint64, amount int64, padTo int) *core.Transaction {
	t.Helper()
	priv := keyFromUint(seed)
	raw := makeRawTx(priv.Address(), keyFromUint(seed+100000).Address(), amount, int64(1_700_000_000_000+int64(seed)))
	return signTx(t, priv, raw, padTo)
}

// TestTxPoolSigLengths65And68: 65-byte and 68-byte (trailing ignored)
// signatures verify and publish; malformed/bad signatures are dropped.
func TestTxPoolSigLengths65And68(t *testing.T) {
	bus := eventbus.New(eventbus.Config{})
	sub := subscribePending(t, bus)
	pool := NewTxPool(Config{Workers: 4}, bus)
	pool.Start()
	defer pool.Stop()

	tx65 := signedTransfer(t, 101, 1, 65)
	tx68 := signedTransfer(t, 102, 2, 68)
	if id, ok := pool.Submit(tx65); !ok || id != txIDOf(t, tx65) {
		t.Fatalf("65-byte submit id=%s ok=%v", id.Hex(), ok)
	}
	if id, ok := pool.Submit(tx68); !ok || id != txIDOf(t, tx68) {
		t.Fatalf("68-byte submit ok=%v", ok)
	}
	evs := drainPending(t, sub, 2)
	got := map[string]bool{}
	for _, ev := range evs {
		got[ev.TxID.Hex()] = true
		if ev.Tx == nil || len(ev.ContractTypes) == 0 {
			t.Errorf("published event missing tx/metadata: %+v", ev)
		}
	}
	if !got[txIDOf(t, tx65).Hex()] || !got[txIDOf(t, tx68).Hex()] {
		t.Fatalf("published ids = %v", got)
	}

	// Bad signature (zeroed r/s): shape passes, recovery fails async.
	badSigTx := signedTransfer(t, 103, 3, 65)
	for i := range badSigTx.Signature[0] {
		badSigTx.Signature[0][i] = 0
	}
	if _, ok := pool.Submit(badSigTx); !ok {
		t.Fatal("bad-sig tx not queued (shape should pass, recovery should fail)")
	}
	// Malformed: 64-byte signature, no contract, no signature.
	short := signedTransfer(t, 104, 4, 65)
	short.Signature[0] = short.Signature[0][:64]
	if _, ok := pool.Submit(short); ok {
		t.Error("64-byte signature queued")
	}
	noContract := signedTransfer(t, 105, 5, 65)
	noContract.RawData.Contract = nil
	if _, ok := pool.Submit(noContract); ok {
		t.Error("contract-less tx queued")
	}
	noSig := signedTransfer(t, 106, 6, 65)
	noSig.Signature = nil
	if _, ok := pool.Submit(noSig); ok {
		t.Error("unsigned tx queued")
	}
	// Duplicate of a verified tx: dropped without re-emit.
	if _, ok := pool.Submit(tx65); ok {
		t.Error("duplicate tx re-queued")
	}
	waitFor(t, "invalid==4 (1 recovery + 3 shape)", func() bool {
		return pool.Stats().Invalid == 4
	})
	s := pool.Stats()
	if s.Verified != 2 || s.Duplicates != 1 {
		t.Fatalf("stats = %+v", s)
	}
	select {
	case ev := <-sub.C():
		t.Fatalf("unexpected extra pending event %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestTxPoolBurst1000Race: 1,000 distinct txs from concurrent
// submitters are all verified and published exactly once under -race.
func TestTxPoolBurst1000Race(t *testing.T) {
	bus := eventbus.New(eventbus.Config{})
	sub := subscribePending(t, bus)
	before := runtime.NumGoroutine()
	pool := NewTxPool(Config{Workers: 8, TxQueueCapacity: 4096}, bus)
	pool.Start()

	const n = 1000
	txs := make([]*core.Transaction, n)
	wantIDs := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		txs[i] = signedTransfer(t, uint64(2000+i), int64(i+1), 65)
		wantIDs[txIDOf(t, txs[i]).Hex()] = struct{}{}
	}
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var submitErrs []int
	for w := 0; w < 10; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < n; i += 10 {
				if _, ok := pool.Submit(txs[i]); !ok {
					errMu.Lock()
					submitErrs = append(submitErrs, i)
					errMu.Unlock()
				}
			}
		}(w)
	}
	wg.Wait()
	if len(submitErrs) > 0 {
		t.Fatalf("submits dropped: %v", submitErrs[:min(5, len(submitErrs))])
	}
	evs := drainPending(t, sub, n)
	seen := make(map[string]int, n)
	for _, ev := range evs {
		seen[ev.TxID.Hex()]++
	}
	for id := range wantIDs {
		if seen[id] != 1 {
			t.Fatalf("tx %s published %d times, want exactly 1", id, seen[id])
		}
	}
	pool.Stop()
	s := pool.Stats()
	if s.Verified != n || s.Invalid != 0 || s.QueueDropped != 0 {
		t.Fatalf("burst stats = %+v", s)
	}
	// Workers must be gone after Stop (allow scheduler settling).
	waitFor(t, "worker goroutines to exit", func() bool {
		return runtime.NumGoroutine() <= before+2
	})
	// Submit after stop is a counted drop, not a panic.
	more := signedTransfer(t, 999999, 1, 65)
	if _, ok := pool.Submit(more); ok {
		t.Error("submit after Stop queued")
	}
}

// TestTxPoolMinedDedup: mined tombstones suppress later gossip;
// unmining (reorg) allows redelivery.
func TestTxPoolMinedDedup(t *testing.T) {
	bus := eventbus.New(eventbus.Config{})
	sub := subscribePending(t, bus)
	pool := NewTxPool(Config{Workers: 4}, bus)
	pool.Start()
	defer pool.Stop()

	tx := signedTransfer(t, 4242, 9, 65)
	id := txIDOf(t, tx)
	pool.MarkMined(id)
	if _, ok := pool.Submit(tx); ok {
		t.Error("mined tx queued")
	}
	if s := pool.Stats(); s.MinedDropped != 1 {
		t.Fatalf("stats = %+v", s)
	}
	pool.MarkUnmined(id)
	if _, ok := pool.Submit(tx); !ok {
		t.Error("unmined tx not queued")
	}
	evs := drainPending(t, sub, 1)
	if evs[0].TxID != id {
		t.Fatalf("event id %s want %s", evs[0].TxID.Hex(), id.Hex())
	}
	// LRU bound: capacity 8, inserting 20 ids keeps Seen == 8.
	small := NewTxPool(Config{TxSeenCapacity: 8}, nil)
	for i := 0; i < 20; i++ {
		small.MarkSeen(tronTxID(fmt.Sprintf("id-%d", i)))
	}
	if got := small.Stats().Seen; got != 8 {
		t.Fatalf("LRU seen = %d, want 8", got)
	}
}

func tronTxID(s string) tron.TxID { return tron.TxID(sha256.Sum256([]byte(s))) }

// TestTxPoolMinedWhileQueued: a tx queued before its block arrives must
// not be emitted as pending when workers later process it.
func TestTxPoolMinedWhileQueued(t *testing.T) {
	bus := eventbus.New(eventbus.Config{})
	sub := subscribePending(t, bus)
	pool := NewTxPool(Config{Workers: 2}, bus)
	tx := signedTransfer(t, 515001, 1, 65)
	id := txIDOf(t, tx)
	if _, ok := pool.Submit(tx); !ok {
		t.Fatal("submit before Start not queued")
	}
	pool.MarkMined(id) // block arrives before workers run
	pool.Start()
	defer pool.Stop()
	waitFor(t, "mined drop counted", func() bool { return pool.Stats().MinedDropped == 1 })
	if s := pool.Stats(); s.Verified != 0 {
		t.Fatalf("mined-while-queued tx verified/emitted: %+v", s)
	}
	select {
	case ev := <-sub.C():
		t.Fatalf("pending emitted for mined tx: %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestTxPoolQueueDropRetry: a tx dropped from a full queue is forgotten
// from dedup, so re-gossip after drain succeeds.
func TestTxPoolQueueDropRetry(t *testing.T) {
	bus := eventbus.New(eventbus.Config{})
	sub := subscribePending(t, bus)
	pool := NewTxPool(Config{Workers: 2, TxQueueCapacity: 1}, bus)
	tx1 := signedTransfer(t, 516001, 1, 65)
	tx2 := signedTransfer(t, 516002, 2, 65)
	if _, ok := pool.Submit(tx1); !ok {
		t.Fatal("tx1 not queued")
	}
	if _, ok := pool.Submit(tx2); ok {
		t.Fatal("tx2 queued despite full queue")
	}
	pool.Start()
	defer pool.Stop()
	drainPending(t, sub, 1) // tx1
	if _, ok := pool.Submit(tx2); !ok {
		t.Fatal("tx2 retry after queue drop not queued (dedup tombstone?)")
	}
	evs := drainPending(t, sub, 1)
	if evs[0].TxID != txIDOf(t, tx2) {
		t.Fatalf("retry event id mismatch")
	}
	if s := pool.Stats(); s.QueueDropped != 1 || s.Verified != 2 {
		t.Fatalf("stats = %+v", s)
	}
}
