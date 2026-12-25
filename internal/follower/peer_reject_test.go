package follower

// Ids do not cover signatures: a bad copy must not stop the genuine data being
// taken from another peer.

import (
	"context"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/internal/p2p/p2ptest"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// dialWirePeer connects m to a new scripted peer.
func dialWirePeer(t *testing.T, m *p2p.Manager, network p2p.Network) *p2ptest.Peer {
	t.Helper()
	p := p2ptest.Listen(t, network, testAnchor)
	if _, err := m.Dial(context.Background(), p.Addr); err != nil {
		t.Fatal(err)
	}
	p.Wait(t)
	return p
}

func wireEngine(t *testing.T) (*Engine, p2p.Network) {
	t.Helper()
	network := p2p.Network{Name: "test", ID: 7, Genesis: tron.NewBlockID(0, [32]byte{31: 2})}
	eng, err := NewWithManager(Config{WitnessMode: WitnessStrict, Workers: 1}, nil, network)
	if err != nil {
		t.Fatal(err)
	}
	eng.TxPool().Start() // not eng.Start: no discovery, no dialling
	t.Cleanup(eng.Stop)
	return eng, network
}

// A peer that announces a block first and sends it with a bad signature must
// not stop the genuine copy being fetched from another peer. The "genuine" case
// is the control for the harness.
func TestBadSignatureDoesNotSuppressBlock(t *testing.T) {
	ws := defaultWitnesses(2)
	genuine := makeBlock(t, testAnchor+1, tron.BlockID{0: 1}, ws[0].addr, ws[0].priv, nil, 0)
	forged := makeBlock(t, testAnchor+1, tron.BlockID{0: 1}, ws[0].addr, ws[1].priv, nil, 0)
	id := blockIDOf(t, genuine)
	if blockIDOf(t, forged) != id {
		t.Fatal("block id should not cover the signature")
	}
	inv := &core.Inventory{Type: core.Inventory_BLOCK, Ids: [][]byte{id.Bytes()}}

	t.Run("genuine", func(t *testing.T) {
		eng, network := wireEngine(t)
		a := dialWirePeer(t, eng.Manager(), network)
		a.Send(t, p2p.MsgInventory, inv)
		if !a.Fetched(3 * time.Second) {
			t.Fatal("block not requested")
		}
		a.Send(t, p2p.MsgBlock, genuine)
		waitFor(t, "head", func() bool { return eng.Stats().HeadHeight == testAnchor+1 })
	})
	t.Run("forged first", func(t *testing.T) {
		eng, network := wireEngine(t)
		a := dialWirePeer(t, eng.Manager(), network)
		b := dialWirePeer(t, eng.Manager(), network)
		a.Send(t, p2p.MsgInventory, inv)
		if !a.Fetched(3 * time.Second) {
			t.Fatal("block not requested")
		}
		a.Send(t, p2p.MsgBlock, forged)
		waitFor(t, "rejection", func() bool { return eng.Stats().InvalidBlocks == 1 })
		b.Send(t, p2p.MsgInventory, inv)
		if !b.Fetched(3 * time.Second) {
			t.Fatalf("genuine block never requested from the honest peer; peers=%d stats=%+v",
				len(eng.Manager().Peers()), eng.Stats())
		}
		b.Send(t, p2p.MsgBlock, genuine)
		waitFor(t, "head", func() bool { return eng.Stats().HeadHeight == testAnchor+1 })
	})
}

// The same for a pending transaction: the id covers raw_data only.
func TestBadSignatureDoesNotSuppressTx(t *testing.T) {
	ws := defaultWitnesses(1)
	genuine := signTx(t, ws[0].priv, makeRawTx(ws[0].addr, ws[0].addr, 1, 1_700_000_000_000), 0)
	forged := &core.Transaction{RawData: genuine.RawData, Signature: [][]byte{make([]byte, 65)}}
	id := txIDOf(t, genuine)
	inv := &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id.Bytes()}}

	eng, network := wireEngine(t)
	a := dialWirePeer(t, eng.Manager(), network)
	b := dialWirePeer(t, eng.Manager(), network)
	a.Send(t, p2p.MsgInventory, inv)
	if !a.Fetched(3 * time.Second) {
		t.Fatal("tx not requested")
	}
	a.Send(t, p2p.MsgTransactions, &core.Transactions{Transactions: []*core.Transaction{forged}})
	waitFor(t, "rejection", func() bool { return eng.Stats().PendingInvalid == 1 })
	b.Send(t, p2p.MsgInventory, inv)
	if !b.Fetched(3 * time.Second) {
		t.Fatalf("genuine tx never requested from the honest peer; verified=%d", eng.Stats().PendingVerified)
	}
	b.Send(t, p2p.MsgTransactions, &core.Transactions{Transactions: []*core.Transaction{genuine}})
	waitFor(t, "genuine tx verified", func() bool { return eng.Stats().PendingVerified == 1 })
}

// The pool has its own dedup: a copy that fails verification must not make the
// genuine one a duplicate. Independent of the p2p layer.
func TestPoolForgetsInvalidTx(t *testing.T) {
	ws := defaultWitnesses(1)
	genuine := signTx(t, ws[0].priv, makeRawTx(ws[0].addr, ws[0].addr, 1, 1_700_000_000_000), 0)
	forged := &core.Transaction{RawData: genuine.RawData, Signature: [][]byte{make([]byte, 65)}}

	eng, _ := wireEngine(t)
	eng.SubmitTransaction(forged)
	waitFor(t, "rejection", func() bool { return eng.Stats().PendingInvalid == 1 })
	if _, queued := eng.SubmitTransaction(genuine); !queued {
		t.Fatalf("genuine tx dropped as a duplicate of the invalid copy; stats=%+v", eng.TxPool().Stats())
	}
}

// Control for the p2p tx case: an honest peer alone gets its tx verified.
func TestGenuineTxVerified(t *testing.T) {
	ws := defaultWitnesses(1)
	genuine := signTx(t, ws[0].priv, makeRawTx(ws[0].addr, ws[0].addr, 1, 1_700_000_000_000), 0)
	id := txIDOf(t, genuine)

	eng, network := wireEngine(t)
	a := dialWirePeer(t, eng.Manager(), network)
	a.Send(t, p2p.MsgInventory, &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id.Bytes()}})
	if !a.Fetched(3 * time.Second) {
		t.Fatal("tx not requested")
	}
	a.Send(t, p2p.MsgTransactions, &core.Transactions{Transactions: []*core.Transaction{genuine}})
	waitFor(t, "verified", func() bool { return eng.Stats().PendingVerified == 1 })
}

// An honest peer that announced before the bad copy arrived does not announce
// again, so it must be asked as soon as the copy is rejected. The bad
// transaction comes in one batch with a good one.
func TestRejectionAsksEarlierAnnouncer(t *testing.T) {
	ws := defaultWitnesses(1)
	tx := func(amount int64) *core.Transaction {
		return signTx(t, ws[0].priv, makeRawTx(ws[0].addr, ws[0].addr, amount, 1_700_000_000_000), 0)
	}
	genuine, other := tx(1), tx(2)
	forged := &core.Transaction{RawData: genuine.RawData, Signature: [][]byte{make([]byte, 65)}}
	id, otherID := txIDOf(t, genuine), txIDOf(t, other)

	eng, network := wireEngine(t)
	a := dialWirePeer(t, eng.Manager(), network)
	b := dialWirePeer(t, eng.Manager(), network)
	a.Send(t, p2p.MsgInventory, &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id.Bytes(), otherID.Bytes()}})
	if !a.Fetched(3 * time.Second) {
		t.Fatal("txs not requested")
	}
	b.Send(t, p2p.MsgInventory, &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id.Bytes()}})
	if b.Fetched(200 * time.Millisecond) {
		t.Fatal("asked two peers at once")
	}
	a.Send(t, p2p.MsgTransactions, &core.Transactions{Transactions: []*core.Transaction{forged, other}})
	// Well inside FetchTimeout (5s), so this is the rejection, not the timeout.
	if !b.Fetched(2 * time.Second) {
		t.Fatal("earlier announcer not asked")
	}
	b.Send(t, p2p.MsgTransactions, &core.Transactions{Transactions: []*core.Transaction{genuine}})
	waitFor(t, "both verified", func() bool { return eng.Stats().PendingVerified == 2 })
	if s := eng.Stats(); s.PendingInvalid != 1 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestForgetUnminedKeepsTombstone(t *testing.T) {
	pool := NewTxPool(normalizeConfig(Config{}), nil)
	id := tron.TxID{1}
	pool.MarkMined(id)
	pool.forgetUnmined(id)
	if !pool.isMined(id) {
		t.Fatal("mined tombstone dropped")
	}
}
