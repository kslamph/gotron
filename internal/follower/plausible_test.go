package follower

import (
	"crypto/sha256"
	"errors"
	"math"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pb/core"
	gcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

// blockAt is a block signed by w with an explicit timestamp.
func blockAt(t *testing.T, height int64, parent tron.BlockID, w witnessKey, ts int64) *core.Block {
	t.Helper()
	b := makeBlock(t, height, parent, w.addr, w.priv, nil, 0)
	b.BlockHeader.RawData.Timestamp = ts
	raw, err := proto.Marshal(b.BlockHeader.RawData)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := gcrypto.Sign(tron.Hash(sha256.Sum256(raw)), w.priv)
	if err != nil {
		t.Fatal(err)
	}
	b.BlockHeader.WitnessSignature = sig[:]
	return b
}

func slotTime(height int64) int64 { return 1_700_000_000_000 + height*3000 }

func TestPlausibilityBounds(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(2)
	now := time.UnixMilli(slotTime(testAnchor + 100))
	limit := now.Add(DefaultMaxFutureDrift).UnixMilli()
	unknown := tron.BlockID{0: 0xEE}
	anchor := blockAt(t, testAnchor, tron.BlockID{}, ws[0], slotTime(testAnchor))

	for _, tc := range []struct {
		name   string
		height int64
		ts     int64
		ok     bool
	}{
		{"slack limit", testAnchor + 12, slotTime(testAnchor + 10), true},
		{"one over slack", testAnchor + 13, slotTime(testAnchor + 10), false},
		{"absurd height", 1 << 50, slotTime(testAnchor + 10), false},
		{"drift limit", testAnchor + 50, limit, true},
		{"past drift", testAnchor + 50, limit + 1, false},
		{"before reference", testAnchor + 1, slotTime(testAnchor) - 1, false},
		{"extreme negative", testAnchor + 1, math.MinInt64, false},
		{"maximum", testAnchor + 1, math.MaxInt64, false},
		{"below head, old", testAnchor - 5, 0, true},
	} {
		tr := NewTracker(Config{Now: func() time.Time { return now }})
		if _, err := tr.AddBlock(anchor, tron.BlockID{}); err != nil {
			t.Fatal(err)
		}
		_, err := tr.AddBlock(blockAt(t, tc.height, unknown, ws[1], tc.ts), tron.BlockID{})
		s, highest := tr.Stats(), tr.headState().highest
		wantHighest, wantBuffered := int64(testAnchor), 0
		if tc.ok {
			wantHighest, wantBuffered = max(tc.height, testAnchor), 1
		}
		if (err == nil) != tc.ok || highest != wantHighest || s.BufferedBlocks != wantBuffered ||
			(s.ImplausibleBlocks == 0) != tc.ok {
			t.Errorf("%s: err=%v highest=%d stats=%+v", tc.name, err, highest, s)
		}
	}

	// The anchor gets only the future check.
	tr := NewTracker(Config{Now: func() time.Time { return now }, MaxFutureDrift: time.Second})
	future := blockAt(t, testAnchor, tron.BlockID{}, ws[0], now.UnixMilli()+1001)
	if _, err := tr.AddBlock(future, tron.BlockID{}); err == nil || tr.Stats().HasHead {
		t.Fatalf("future anchor accepted: %v", err)
	}
	high := blockAt(t, 1<<50, tron.BlockID{}, ws[0], 0)
	if _, err := tr.AddBlock(high, tron.BlockID{}); err != nil {
		t.Fatalf("anchor: %v", err)
	}
}

func TestPlausibilityForgeryIgnoredByRepair(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	cb := newChain(t, ws, testAnchor)
	chain := buildChain(t, cb, ws, 2)
	src := newFakeSource(chain)
	eng, _ := startRepairEngine(t, repairConfig(src), nil)
	feed(t, eng, chain...)
	if err := eng.HandleBlock(forgedOrphan(t, cb, ws[0], 1<<50, 1)); err == nil {
		t.Fatal("forged orphan accepted")
	}
	time.Sleep(3 * repairConfig(nil).RepairGrace)
	s := eng.Stats()
	if s.ImplausibleBlocks != 1 || s.HighestSeen != testAnchor+1 || s.HeadLag != 0 || src.callCount() != 0 {
		t.Fatalf("fetches=%d stats=%+v", src.callCount(), s)
	}
}

// A forgery that passes the check stops mattering once the real head passes it.
func TestPlausibilityRecoversAfterHeadPasses(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	cb := newChain(t, ws, testAnchor)
	chain := buildChain(t, cb, ws, 10)
	eng, _ := startRepairEngine(t, repairConfig(nil), nil)
	feed(t, eng, chain[0])
	feed(t, eng, forgedOrphan(t, cb, ws[0], testAnchor+6, 1))
	waitFor(t, "stalled", func() bool { return eng.Stats().Stalled })
	if s := eng.Stats(); s.HeadLag != 6 || s.LastRepairError == "" {
		t.Fatalf("stats = %+v", s)
	}
	feed(t, eng, chain[1:]...)
	waitHealed(t, eng, testAnchor+9)
}

// The head is on a sparse orphaned branch: the canonical tip is far higher
// than the head yet produced no later, and must still trigger repair.
func TestRepairSparseOrphanedHead(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	common := blockAt(t, testAnchor, tron.BlockID{}, ws[0], slotTime(testAnchor))
	orphan := blockAt(t, testAnchor+1, blockIDOf(t, common), ws[1], slotTime(testAnchor+10))
	canon := []*core.Block{common}
	for h := int64(testAnchor + 1); h <= testAnchor+10; h++ {
		canon = append(canon, blockAt(t, h, blockIDOf(t, canon[len(canon)-1]), ws[2], slotTime(h)))
	}
	eng, sub := startRepairEngine(t, repairConfig(newFakeSource(canon)), nil)
	feed(t, eng, common, orphan)
	expectHeights(t, sub, []*core.Block{common, orphan})
	feed(t, eng, canon[len(canon)-1])
	expectReorg(t, sub, canon, []*core.Block{orphan}, 1)
	waitHealed(t, eng, testAnchor+10)
	if s := eng.Stats(); s.ImplausibleBlocks != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

// A block on a known parent must be at least a slot later and not in the
// future, or one signer could extend its branch without limit.
func TestConnectedBlockTimestamp(t *testing.T) {
	ws := defaultWitnesses(1)
	now := time.UnixMilli(slotTime(testAnchor + 1))
	tr := NewTracker(Config{WitnessMode: WitnessStrict, Now: func() time.Time { return now }})
	anchor := blockAt(t, testAnchor, tron.BlockID{}, ws[0], slotTime(testAnchor))
	if _, err := tr.AddBlock(anchor, tron.BlockID{}); err != nil {
		t.Fatal(err)
	}
	parent := blockIDOf(t, anchor)
	for _, ts := range []int64{
		math.MinInt64, slotTime(testAnchor) - 3000, slotTime(testAnchor), slotTime(testAnchor) + slotMs - 1,
		now.Add(DefaultMaxFutureDrift).UnixMilli() + 1, math.MaxInt64,
	} {
		if _, err := tr.AddBlock(blockAt(t, testAnchor+1, parent, ws[0], ts), tron.BlockID{}); !errors.Is(err, ErrInvalidBlock) {
			t.Fatalf("timestamp %d: %v", ts, err)
		}
	}
	if _, err := tr.AddBlock(blockAt(t, testAnchor+1, parent, ws[0], slotTime(testAnchor+1)), tron.BlockID{}); err != nil {
		t.Fatal(err)
	}
	if s := tr.Stats(); s.HeadHeight != testAnchor+1 || s.ImplausibleBlocks != 6 {
		t.Fatalf("stats = %+v", s)
	}
}
