package p2p

import (
	"testing"
	"time"

	"github.com/kslamph/gotron/pb/core"
)

// P2-16: repeating FETCH_INV_DATA must not make us send without bound.
func TestFetchServingBudget(t *testing.T) {
	s := newFakeServer(t, peerState())
	m := newTestManager(t, Config{})
	p, n := dialFake(t, m, s)

	// A large transaction, so the byte budget is what runs out.
	tx, _ := testTx(1)
	tx.RawData.Data = make([]byte, 900_000)
	if _, err := m.BroadcastTransaction(tx); err != nil {
		t.Fatal(err)
	}
	var inv core.Inventory
	n.expect(t, MsgInventory, &inv)
	id := inv.Ids[0]

	// Repeated ids are served once.
	n.send(t, MsgFetchInvData, &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id, id, id}})
	var got core.Transactions
	n.expect(t, MsgTransactions, &got)
	if len(got.Transactions) != 1 {
		t.Fatalf("served %d copies", len(got.Transactions))
	}
	const requests = 30
	one := &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id}}
	for range requests - 1 {
		n.send(t, MsgFetchInvData, one)
	}
	// An oversized request is dropped whole.
	big := &core.Inventory{Type: core.Inventory_TRX}
	for range maxTrxFetch + 1 {
		big.Ids = append(big.Ids, id)
	}
	n.send(t, MsgFetchInvData, big)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		st := p.Stats()
		if st.ServedTx+st.ThrottledFetches == requests+1 {
			// 8 MB burst over 0.9 MB, plus at most a little refill.
			if st.ServedTx < 8 || st.ServedTx > 12 {
				t.Fatalf("stats %+v", st)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stats %+v err %v", st, p.Err())
		}
	}
}

func TestBucket(t *testing.T) {
	var b bucket
	now := time.Now()
	for i, tc := range []struct {
		after time.Duration
		n     int
		ok    bool
	}{{0, 10, true}, {0, 1, false}, {time.Second, 6, false}, {0, 5, true}, {time.Hour, 11, false}, {0, 10, true}} {
		now = now.Add(tc.after)
		if got := b.take(now, tc.n, 5, 10); got != tc.ok {
			t.Fatalf("step %d: %v", i, got)
		}
	}
}
