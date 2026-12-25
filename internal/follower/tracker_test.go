package follower

import (
	"testing"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// chainBuilder tracks parent IDs while building signed blocks.
type chainBuilder struct {
	t         *testing.T
	witnesses []witnessKey
	parent    tron.BlockID
	height    int64
}

func newChain(t *testing.T, witnesses []witnessKey, anchorHeight int64) *chainBuilder {
	t.Helper()
	return &chainBuilder{t: t, witnesses: witnesses, height: anchorHeight}
}

// block builds the next block on the builder's current tip and advances it.
func (c *chainBuilder) block(w witnessKey, txs []*core.Transaction) *core.Block {
	c.t.Helper()
	b := makeBlock(c.t, c.height, c.parent, w.addr, w.priv, txs, 0)
	c.parent = blockIDOf(c.t, b)
	c.height++
	return b
}

// blockFrom builds a block on an explicit parent (fork construction)
// without advancing the builder.
func (c *chainBuilder) blockFrom(height int64, parent tron.BlockID, w witnessKey, txs []*core.Transaction) *core.Block {
	c.t.Helper()
	return makeBlock(c.t, height, parent, w.addr, w.priv, txs, 0)
}

func defaultWitnesses(n int) []witnessKey {
	seeds := make([]uint64, n)
	for i := range seeds {
		seeds[i] = uint64(5000 + i)
	}
	return makeWitnesses(seeds...)
}

func eventTypes(events []eventbus.BlockEvent) []eventbus.BlockEventType {
	out := make([]eventbus.BlockEventType, len(events))
	for i, e := range events {
		out[i] = e.Type
	}
	return out
}

// TestOutOfOrderBlocks: H+2 buffered, then H+1 connects both, BlockNew
// events in height order.
func TestOutOfOrderBlocks(t *testing.T) {
	ws := defaultWitnesses(4)
	cfg := normalizeConfig(Config{WitnessMode: WitnessStrict})
	tr := NewTracker(cfg)
	cb := newChain(t, ws, 100)
	anchor := cb.block(ws[0], nil) // 100, builder tip now parent of 101

	evs, err := tr.AddBlock(anchor, blockIDOf(t, anchor))
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Type != eventbus.BlockNew || evs[0].Height != 100 {
		t.Fatalf("anchor events = %+v", evs)
	}
	b1 := cb.block(ws[1], nil) // 101
	b2 := cb.block(ws[2], nil) // 102

	evs, err = tr.AddBlock(b2, blockIDOf(t, b2))
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("H+2 ahead of parent emitted %v, want buffered silently", eventTypes(evs))
	}
	if s := tr.Stats(); s.BufferedBlocks != 1 || s.HeadHeight != 100 {
		t.Fatalf("stats after buffer = %+v", s)
	}
	evs, err = tr.AddBlock(b1, blockIDOf(t, b1))
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 || evs[0].Type != eventbus.BlockNew || evs[0].Height != 101 ||
		evs[1].Type != eventbus.BlockNew || evs[1].Height != 102 {
		t.Fatalf("connect events = %+v", evs)
	}
	head, ok := tr.Head()
	if !ok || head != b2 {
		t.Fatal("head is not H+2 block")
	}
	if s := tr.Stats(); s.BufferedBlocks != 0 || s.HeadHeight != 102 {
		t.Fatalf("stats after connect = %+v", s)
	}
	// Duplicates are silent no-ops.
	evs, err = tr.AddBlock(b2, blockIDOf(t, b2))
	if err != nil || len(evs) != 0 {
		t.Fatalf("duplicate: evs=%v err=%v", evs, err)
	}
	if s := tr.Stats(); s.DuplicateBlocks != 1 {
		t.Fatalf("duplicate stat = %+v", s)
	}
}

// TestForkReorgTwoVsThree: canonical 2-block branch, competing 3-block
// branch wins when it exceeds head height: one BlockReorg with exact
// RemovedBlocks, then BlockNew for the new branch.
func TestForkReorgTwoVsThree(t *testing.T) {
	ws := defaultWitnesses(4)
	tr := NewTracker(Config{WitnessMode: WitnessStrict})
	cb := newChain(t, ws, 200)
	anchor := cb.block(ws[0], nil) // 200
	if _, err := tr.AddBlock(anchor, blockIDOf(t, anchor)); err != nil {
		t.Fatal(err)
	}
	anchorID := blockIDOf(t, anchor)
	// Canonical branch A: 201, 202.
	a1 := cb.block(ws[1], nil)
	a2 := cb.block(ws[2], nil)
	for _, b := range []*core.Block{a1, a2} {
		evs, err := tr.AddBlock(b, blockIDOf(t, b))
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) != 1 || evs[0].Type != eventbus.BlockNew {
			t.Fatalf("canonical branch events = %v", eventTypes(evs))
		}
	}
	// Fork branch B from anchor: 201', 202' (tie, no switch), 203' (wins).
	b1 := cb.blockFrom(201, anchorID, ws[3], nil)
	b2 := cb.blockFrom(202, blockIDOf(t, b1), ws[0], nil)
	b3 := cb.blockFrom(203, blockIDOf(t, b2), ws[1], nil)

	for _, b := range []*core.Block{b1, b2} {
		evs, err := tr.AddBlock(b, blockIDOf(t, b))
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) != 0 {
			t.Fatalf("fork at/below head emitted %v", eventTypes(evs))
		}
	}
	if got, _ := tr.BlockByNum(201); got != a1 {
		t.Fatal("head tie switched canonical branch early")
	}
	evs, err := tr.AddBlock(b3, blockIDOf(t, b3))
	if err != nil {
		t.Fatal(err)
	}
	wantTypes := []eventbus.BlockEventType{
		eventbus.BlockReorg, eventbus.BlockNew, eventbus.BlockNew, eventbus.BlockNew,
	}
	if len(evs) != len(wantTypes) {
		t.Fatalf("reorg events = %v, want %v", eventTypes(evs), wantTypes)
	}
	for i, wt := range wantTypes {
		if evs[i].Type != wt {
			t.Fatalf("event %d type %v want %v (all %v)", i, evs[i].Type, wt, eventTypes(evs))
		}
	}
	reorg := evs[0]
	if reorg.Height != 201 || reorg.Block != b1 {
		t.Fatalf("reorg replacement = height %d block %p, want 201/%p", reorg.Height, reorg.Block, b1)
	}
	if len(reorg.RemovedBlocks) != 2 || reorg.RemovedBlocks[0] != a1 || reorg.RemovedBlocks[1] != a2 {
		t.Fatalf("RemovedBlocks = %v, want [a1 a2]", reorg.RemovedBlocks)
	}
	for i, b := range []*core.Block{b1, b2, b3} {
		if evs[1+i].Block != b || evs[1+i].Height != int64(201+i) {
			t.Fatalf("BlockNew %d = height %d, want %d", i, evs[1+i].Height, 201+i)
		}
	}
	if got, _ := tr.BlockByNum(202); got != b2 {
		t.Fatal("canonical 202 not switched to fork block")
	}
	if got, _ := tr.BlockByID(blockIDOf(t, a2)); got != nil {
		t.Fatal("orphaned a2 still served by BlockByID")
	}
	if s := tr.Stats(); s.Reorgs != 1 || s.HeadHeight != 203 {
		t.Fatalf("stats = %+v", s)
	}
}

// TestSolidity19DistinctWitnesses: anchor becomes solid once 19
// distinct witnesses have produced blocks after it, then solidity
// advances in order; repeats do not inflate the distinct count.
func TestSolidity19DistinctWitnesses(t *testing.T) {
	// 19 distinct witnesses cycling, plus anchor witness distinct from all.
	ws := defaultWitnesses(20) // ws[0] anchor, ws[1..19] confirmers
	tr := NewTracker(Config{WitnessMode: WitnessStrict, SolidWitnessThreshold: 19})
	cb := newChain(t, ws, 300)
	anchor := cb.block(ws[0], nil) // 300
	var all []eventbus.BlockEvent
	evs, err := tr.AddBlock(anchor, blockIDOf(t, anchor))
	if err != nil {
		t.Fatal(err)
	}
	all = append(all, evs...)
	// 18 confirmers: anchor not yet solid.
	for i := 1; i <= 18; i++ {
		b := cb.block(ws[i], nil)
		evs, err := tr.AddBlock(b, blockIDOf(t, b))
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, evs...)
	}
	if s := tr.Stats(); s.HasSolid {
		t.Fatalf("solid after 18 distinct witnesses: %+v", s)
	}
	// 19th distinct witness (height 319): anchor (300) turns solid.
	b19 := cb.block(ws[19], nil)
	evs, err = tr.AddBlock(b19, blockIDOf(t, b19))
	if err != nil {
		t.Fatal(err)
	}
	all = append(all, evs...)
	solidErrs := []eventbus.BlockEvent{}
	solidHeightInLast := int64(-1)
	for _, e := range evs {
		if e.Type == eventbus.BlockSolid {
			solidErrs = append(solidErrs, e)
			solidHeightInLast = e.Height
		}
	}
	if len(solidErrs) != 1 || solidHeightInLast != 300 {
		t.Fatalf("at 19th witness events=%v solids=%v", eventTypes(evs), solidErrs)
	}
	if solid, ok := tr.Solid(); !ok || solid != anchor {
		t.Fatal("Solid() is not the anchor block")
	}
	// One more block (repeat witness ws[1]): height 301 now has 19
	// distinct confirmers (ws[2..19] + ws[1] again = 19? after 301 are
	// heights 302..320 witnesses ws[2..19], ws[1] => distinct 19).
	b20 := cb.block(ws[1], nil) // 320
	evs, err = tr.AddBlock(b20, blockIDOf(t, b20))
	if err != nil {
		t.Fatal(err)
	}
	found301 := false
	for _, e := range evs {
		if e.Type == eventbus.BlockSolid && e.Height == 301 {
			found301 = true
		}
		if e.Type == eventbus.BlockSolid && e.Height == 300 {
			t.Error("anchor re-emitted as solid")
		}
	}
	if !found301 {
		t.Fatalf("301 not solid after repeat-witness block: %v", eventTypes(evs))
	}
	if s := tr.Stats(); !s.HasSolid || s.SolidHeight != 301 {
		t.Fatalf("stats = %+v", s)
	}
	// Repeated same witness never advances solidity by itself: add
	// several ws[1] blocks; distinct-after for 302 stays 18
	// (ws[3..19], ws[1]) until a 19th distinct witness appears.
	for i := 0; i < 3; i++ {
		b := cb.block(ws[1], nil)
		evs, err = tr.AddBlock(b, blockIDOf(t, b))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range evs {
			if e.Type == eventbus.BlockSolid {
				t.Fatalf("solid advanced on repeat witness alone: height %d", e.Height)
			}
		}
	}
}

// TestSolidityDistanceFallback: threshold < 0 selects Head-distance.
func TestSolidityDistanceFallback(t *testing.T) {
	ws := defaultWitnesses(2)
	tr := NewTracker(Config{WitnessMode: WitnessStrict, SolidWitnessThreshold: -1, SolidFallbackDistance: 3})
	cb := newChain(t, ws, 400)
	anchor := cb.block(ws[0], nil)
	if _, err := tr.AddBlock(anchor, blockIDOf(t, anchor)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		b := cb.block(ws[1], nil)
		evs, err := tr.AddBlock(b, blockIDOf(t, b))
		if err != nil {
			t.Fatal(err)
		}
		last := evs[len(evs)-1]
		if i < 2 && last.Type == eventbus.BlockSolid {
			t.Fatalf("solid too early at +%d", i+1)
		}
		if i == 2 && (last.Type != eventbus.BlockSolid || last.Height != 400) {
			t.Fatalf("want BlockSolid(400) at +3, got %v", eventTypes(evs))
		}
	}
}

// TestBlockValidationModes: bad root / bad witness / 68-byte witness
// signature / delegated signer under RecoveredOnly vs Strict.
func TestBlockValidationModes(t *testing.T) {
	ws := defaultWitnesses(3)
	strict := NewTracker(Config{WitnessMode: WitnessStrict})
	anchor := makeBlock(t, 500, tron.BlockID{}, ws[0].addr, ws[0].priv, nil, 0)
	if _, err := strict.AddBlock(anchor, blockIDOf(t, anchor)); err != nil {
		t.Fatalf("strict anchor: %v", err)
	}
	anchorID := blockIDOf(t, anchor)
	// Tampered txTrieRoot.
	bad := makeBlock(t, 501, anchorID, ws[1].addr, ws[1].priv, sampleTxs(t, 1), 0)
	bad.GetBlockHeader().GetRawData().TxTrieRoot = make([]byte, 32)
	if _, err := strict.AddBlock(bad, blockIDOf(t, bad)); err == nil {
		t.Error("tampered txTrieRoot accepted")
	}
	// Wrong signer (not the witness).
	bad2 := makeBlock(t, 501, anchorID, ws[1].addr, ws[2].priv, nil, 0)
	if _, err := strict.AddBlock(bad2, blockIDOf(t, bad2)); err == nil {
		t.Error("strict mode accepted mismatched signer")
	}
	// 68-byte witness signature accepted (trailing ignored).
	ok68 := makeBlock(t, 501, anchorID, ws[1].addr, ws[1].priv, nil, 3)
	if len(ok68.GetBlockHeader().GetWitnessSignature()) != 68 {
		t.Fatal("builder pad wrong")
	}
	if _, err := strict.AddBlock(ok68, blockIDOf(t, ok68)); err != nil {
		t.Errorf("68-byte witness signature rejected: %v", err)
	}
	// Expected-ID mismatch rejected.
	next := makeBlock(t, 502, blockIDOf(t, ok68), ws[2].addr, ws[2].priv, nil, 0)
	if _, err := strict.AddBlock(next, tron.BlockID{0xFF}); err == nil {
		t.Error("expectedID mismatch accepted")
	}
	if s := strict.Stats(); s.InvalidBlocks != 3 {
		t.Fatalf("invalid stat = %+v, want 3 invalid", s)
	}

	// Delegated signer: recovered-only accepts and records signer,
	// strict rejects (covered above via bad2 with different key).
	loose := NewTracker(Config{WitnessMode: WitnessRecoveredOnly})
	lanchor := makeBlock(t, 600, tron.BlockID{}, ws[0].addr, ws[2].priv, nil, 0)
	evs, err := loose.AddBlock(lanchor, blockIDOf(t, lanchor))
	if err != nil {
		t.Fatalf("delegated signer rejected in recovered-only mode: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("delegated anchor events = %v", eventTypes(evs))
	}
	// Signer allowlist mode: allow ws[2] (the delegated key).
	allow := NewTracker(Config{
		WitnessMode:      WitnessSignerAllowlist,
		WitnessAllowlist: map[tron.Address]struct{}{ws[2].addr: {}},
	})
	if _, err := allow.AddBlock(lanchor, blockIDOf(t, lanchor)); err != nil {
		t.Fatalf("allowlisted signer rejected: %v", err)
	}
	notAllow := makeBlock(t, 600, tron.BlockID{}, ws[0].addr, ws[0].priv, nil, 0)
	if _, err := allow.AddBlock(notAllow, blockIDOf(t, notAllow)); err == nil {
		t.Error("non-allowlisted signer accepted")
	}
}

// TestBufferedCapAndPrune: cap drops excess buffered; recent window
// prunes old canonical heights from queries.
func TestBufferedCapAndPrune(t *testing.T) {
	ws := defaultWitnesses(3)
	tr := NewTracker(Config{WitnessMode: WitnessStrict, MaxBufferedBlocks: 2, RecentBlocks: 4})
	cb := newChain(t, ws, 700)
	anchor := cb.block(ws[0], nil)
	if _, err := tr.AddBlock(anchor, blockIDOf(t, anchor)); err != nil {
		t.Fatal(err)
	}
	// Three future blocks, parent chain missing links at 701..703 when
	// 703,704,705 arrive: buffer holds 2, third dropped.
	f1 := cb.block(ws[1], nil) // 701
	f2 := cb.block(ws[2], nil) // 702
	f3 := cb.block(ws[0], nil) // 703
	f4 := cb.block(ws[1], nil) // 704
	_ = f1
	for _, b := range []*core.Block{f3, f4, f2} {
		if _, err := tr.AddBlock(b, blockIDOf(t, b)); err != nil {
			t.Fatal(err)
		}
	}
	s := tr.Stats()
	if s.BufferedBlocks != 2 || s.BufferedDropped != 1 {
		t.Fatalf("buffer stats = %+v, want buffered=2 dropped=1", s)
	}
	// Connect everything in order; then advance past the window.
	if _, err := tr.AddBlock(f1, blockIDOf(t, f1)); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.AddBlock(f2, blockIDOf(t, f2)); err != nil {
		t.Fatal(err)
	}
	// f3 was dropped by the cap when it arrived third? Order above:
	// f3 buffered(1), f4 buffered(2), f2 dropped(1). f2 just connected
	// directly (buffered copy was dropped, direct insert succeeds),
	// f3/f4 should have promoted.
	if head, _ := tr.Head(); head != f4 {
		t.Fatal("head after out-of-order connect is not f4")
	}
	// Advance 4 more blocks (705..708) with window 4: height 700 pruned.
	prev := f4
	for h := int64(705); h <= 708; h++ {
		b := cb.blockFrom(h, blockIDOf(t, prev), ws[0], nil)
		if _, err := tr.AddBlock(b, blockIDOf(t, b)); err != nil {
			t.Fatal(err)
		}
		prev = b
	}
	if _, ok := tr.BlockByNum(700); ok {
		t.Error("pruned height 700 still served")
	}
	if _, ok := tr.BlockByNum(708); !ok {
		t.Error("head height 708 not served")
	}
	if s := tr.Stats(); s.CanonicalRetained != 4 {
		t.Fatalf("retained = %d, want 4 (window)", s.CanonicalRetained)
	}
}

// TestParentHeightMismatchRejected: a block whose height skips its
// (known) parent is invalid, not buffered forever.
func TestParentHeightMismatchRejected(t *testing.T) {
	ws := defaultWitnesses(2)
	tr := NewTracker(Config{WitnessMode: WitnessStrict})
	cb := newChain(t, ws, 800)
	anchor := cb.block(ws[0], nil) // 800
	if _, err := tr.AddBlock(anchor, blockIDOf(t, anchor)); err != nil {
		t.Fatal(err)
	}
	skip := cb.blockFrom(803, blockIDOf(t, anchor), ws[1], nil) // parent known, height jumps
	if _, err := tr.AddBlock(skip, blockIDOf(t, skip)); err == nil {
		t.Error("height-skipping block accepted")
	}
	if s := tr.Stats(); s.InvalidBlocks != 1 || s.BufferedBlocks != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

// TestForkCapPerHeight: excess fork blocks at one height are dropped.
func TestForkCapPerHeight(t *testing.T) {
	ws := defaultWitnesses(6)
	tr := NewTracker(Config{WitnessMode: WitnessStrict, MaxBlocksPerHeight: 2})
	cb := newChain(t, ws, 900)
	anchor := cb.block(ws[0], nil) // 900
	if _, err := tr.AddBlock(anchor, blockIDOf(t, anchor)); err != nil {
		t.Fatal(err)
	}
	anchorID := blockIDOf(t, anchor)
	canon := cb.block(ws[1], nil) // 901 canonical (count 1)
	if _, err := tr.AddBlock(canon, blockIDOf(t, canon)); err != nil {
		t.Fatal(err)
	}
	fork1 := cb.blockFrom(901, anchorID, ws[2], nil) // count 2, retained
	fork2 := cb.blockFrom(901, anchorID, ws[3], nil) // would be 3rd: dropped
	fork3 := cb.blockFrom(901, anchorID, ws[4], nil) // dropped
	if _, err := tr.AddBlock(fork1, blockIDOf(t, fork1)); err != nil {
		t.Fatal(err)
	}
	if evs, err := tr.AddBlock(fork2, blockIDOf(t, fork2)); err != nil || len(evs) != 0 {
		t.Fatalf("fork2 evs=%v err=%v", evs, err)
	}
	if _, err := tr.AddBlock(fork3, blockIDOf(t, fork3)); err != nil {
		t.Fatal(err)
	}
	if s := tr.Stats(); s.ForkDropped != 2 {
		t.Fatalf("ForkDropped = %+v, want 2", s)
	}
	if got, _ := tr.BlockByNum(901); got != canon {
		t.Fatal("canonical block displaced by dropped forks")
	}
}
