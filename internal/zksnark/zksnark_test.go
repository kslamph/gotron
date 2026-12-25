package zksnark

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"testing"
)

// --- fake Crypto backend -----------------------------------------------------

func fakeHash(level int, left, right [32]byte) [32]byte {
	h := sha256.New()
	h.Write([]byte{byte(level)})
	h.Write(left[:])
	h.Write(right[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

type fakeCrypto struct {
	mu sync.Mutex

	spendOK  bool
	outputOK bool
	finalOK  bool
	merkleOK bool

	spendCalls  int
	outputCalls int
	finalCalls  int
	merkleCalls int

	lastFinalValue    int64
	lastFinalSpends   int
	lastFinalReceives int
	lastSpendSig      [64]byte
	lastSpendSignHash [32]byte
}

func newFake() *fakeCrypto {
	return &fakeCrypto{spendOK: true, outputOK: true, finalOK: true, merkleOK: true}
}

func (f *fakeCrypto) CheckSpend(cv, anchor, nullifier, rk [32]byte, proof [192]byte, spendAuthSig [64]byte, signHash [32]byte) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spendCalls++
	f.lastSpendSig = spendAuthSig
	f.lastSpendSignHash = signHash
	return f.spendOK
}

func (f *fakeCrypto) CheckOutput(cv, cm, epk [32]byte, proof [192]byte) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.outputCalls++
	return f.outputOK
}

func (f *fakeCrypto) FinalCheck(valueBalance int64, bindingSig [64]byte, signHash [32]byte, spendCvs, receiveCvs [][32]byte) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.finalCalls++
	f.lastFinalValue = valueBalance
	f.lastFinalSpends = len(spendCvs)
	f.lastFinalReceives = len(receiveCvs)
	return f.finalOK
}

func (f *fakeCrypto) MerkleHash(level int, left, right [32]byte) ([32]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.merkleCalls++
	if !f.merkleOK {
		return [32]byte{}, false
	}
	return fakeHash(level, left, right), true
}

func (f *fakeCrypto) TreeUncommitted(level int) ([32]byte, bool) {
	var node [32]byte
	node[0] = 1
	for i := 0; i < level; i++ {
		node = fakeHash(i, node, node)
	}
	return node, true
}

func (f *fakeCrypto) counts() (spend, output, final int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.spendCalls, f.outputCalls, f.finalCalls
}

// --- helpers -----------------------------------------------------------------

func fill(data []byte, off int, b byte, n int) {
	for i := 0; i < n; i++ {
		data[off+i] = b
	}
}

func putWord64(data []byte, off int, v uint64) {
	binary.BigEndian.PutUint64(data[off+24:], v)
}

func wordBytes(v uint64) []byte {
	w := make([]byte, 32)
	binary.BigEndian.PutUint64(w[24:], v)
	return w
}

func buildMintInput(value, leafCount uint64) []byte {
	data := make([]byte, MintInputSize)
	fill(data, 0, 0xAA, 32)   // cm
	fill(data, 32, 0xBB, 32)  // cv
	fill(data, 64, 0xCC, 32)  // epk
	fill(data, 96, 0xDD, 192) // proof
	fill(data, 288, 0xEE, 64) // bindingSig
	putWord64(data, 352, value)
	fill(data, 384, 0x11, 32) // signHash
	// frontier at 416 all zero
	putWord64(data, 1472, leafCount)
	return data
}

func buildBurnInput(value uint64) []byte {
	data := make([]byte, BurnInputSize)
	fill(data, 0, 0x01, 32)  // nullifier
	fill(data, 32, 0x02, 32) // anchor
	fill(data, 64, 0x03, 32) // cv
	fill(data, 96, 0x04, 32) // rk
	fill(data, 128, 0x05, 192)
	fill(data, 320, 0x06, 64) // spendAuthSig
	putWord64(data, 384, value)
	fill(data, 416, 0x07, 64) // bindingSig
	fill(data, 480, 0x08, 32) // signHash
	return data
}

func buildTransferInput(spends, receives int, value, leafCount uint64, dupNF, dupCM bool) []byte {
	size := 1312 + 32 + 320*spends + 32 + 64*spends + 32 + 288*receives
	data := make([]byte, size)
	spendOff := 1312
	sigOff := spendOff + 32 + 320*spends
	recvOff := sigOff + 32 + 64*spends
	copy(data[0:], wordBytes(uint64(spendOff)))
	copy(data[32:], wordBytes(uint64(sigOff)))
	copy(data[64:], wordBytes(uint64(recvOff)))
	fill(data, 96, 0xEE, 64)  // bindingSig
	fill(data, 160, 0x11, 32) // signHash
	putWord64(data, 192, value)
	putWord64(data, 1280, leafCount)
	copy(data[spendOff:], wordBytes(uint64(spends)))
	for i := 0; i < spends; i++ {
		base := spendOff + 32 + 320*i
		nfByte := byte(i + 1)
		if dupNF && i > 0 {
			nfByte = 1
		}
		fill(data, base, nfByte, 32)
		fill(data, base+32, 0x22, 32)   // anchor
		fill(data, base+64, 0x33, 32)   // cv
		fill(data, base+96, 0x44, 32)   // rk
		fill(data, base+128, 0x55, 192) // proof
	}
	copy(data[sigOff:], wordBytes(uint64(spends)))
	for i := 0; i < spends; i++ {
		fill(data, sigOff+32+64*i, 0x66, 64)
	}
	copy(data[recvOff:], wordBytes(uint64(receives)))
	for i := 0; i < receives; i++ {
		base := recvOff + 32 + 288*i
		cmByte := byte(0xC0 + i)
		if dupCM && i > 0 {
			cmByte = 0xC0
		}
		fill(data, base, cmByte, 32)  // cm
		fill(data, base+32, 0x77, 32) // cv
		fill(data, base+64, 0x88, 32) // epk
		fill(data, base+96, 0x99, 192)
	}
	return data
}

func isZeroWord(b []byte) bool {
	if len(b) != 32 {
		return false
	}
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// --- parseLongSafe / parseIntSafe --------------------------------------------

func TestParseSafeClamping(t *testing.T) {
	mk := func(hexBytes []byte) []byte {
		w := make([]byte, 32)
		// value occupies the low bytes (big-endian word)
		copy(w[32-len(hexBytes):], hexBytes)
		return w
	}
	longCases := []struct {
		name string
		in   []byte
		want int64
	}{
		{"zero", mk([]byte{0}), 0},
		{"small", mk([]byte{0x07, 0xE8}), 2024},
		{"9 significant bytes clamps", mk([]byte{1, 0, 0, 0, 0, 0, 0, 0, 0}), math.MaxInt64},
		{"8 bytes all ff clamps (negative)", mk([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}), math.MaxInt64},
		{"8 bytes max positive", mk([]byte{0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}), math.MaxInt64},
	}
	for _, tc := range longCases {
		if got := parseLongSafe(tc.in, 0); got != tc.want {
			t.Errorf("parseLongSafe %s = %d, want %d", tc.name, got, tc.want)
		}
	}
	// Offset beyond data behaves like an empty word (all zeros).
	if got := parseLongSafe([]byte{1, 2}, 100); got != 0 {
		t.Errorf("parseLongSafe out-of-range = %d, want 0", got)
	}

	intCases := []struct {
		name string
		in   []byte
		want int
	}{
		{"zero", mk([]byte{0}), 0},
		{"2080", wordBytes(2080), 2080},
		{"5 significant bytes clamps", mk([]byte{1, 0, 0, 0, 0}), math.MaxInt32},
		{"4 bytes ff is negative clamps", mk([]byte{0xFF, 0xFF, 0xFF, 0xFF}), math.MaxInt32},
		{"4 bytes max positive", mk([]byte{0x7F, 0xFF, 0xFF, 0xFF}), math.MaxInt32},
	}
	for _, tc := range intCases {
		if got := parseIntSafe(tc.in, 0); got != tc.want {
			t.Errorf("parseIntSafe %s = %d, want %d", tc.name, got, tc.want)
		}
	}
}

// --- getFrontierSlot -----------------------------------------------------------

func TestGetFrontierSlot(t *testing.T) {
	// Hand-derived: slot = number of trailing 1-bits of leafIndex (0 if even).
	want := []int{0, 1, 0, 2, 0, 1, 0, 3, 0, 1, 0, 2, 0, 1, 0, 4}
	for idx, w := range want {
		if got := getFrontierSlot(int64(idx)); got != w {
			t.Errorf("getFrontierSlot(%d) = %d, want %d", idx, got, w)
		}
	}
}

// --- insertLeaves --------------------------------------------------------------

func TestInsertLeavesLeafCountZeroRoot(t *testing.T) {
	fake := newFake()
	var cm [32]byte
	for i := range cm {
		cm[i] = 0xAA
	}
	var zeroFr Frontier
	frontier, out, ok := InsertLeaves(zeroFr, 0, [][32]byte{cm}, fake.MerkleHash)
	if !ok {
		t.Fatal("InsertLeaves failed")
	}
	// Layout: ONE || slotWord(0) || root  => 96 bytes.
	if len(out) != 96 {
		t.Fatalf("len(out) = %d, want 96", len(out))
	}
	if !bytes.Equal(out[:32], oneWord()) {
		t.Errorf("prefix = %x, want ONE word", out[:32])
	}
	if !bytes.Equal(out[32:64], make([]byte, 32)) {
		t.Errorf("slot word = %x, want zero", out[32:64])
	}
	// Independent root recomputation for the leafCount=0, single-leaf case:
	// nodeIndex starts at 2^32-1 (odd) and stays odd, so every level hashes
	// (node, UNCOMMITTED[level-1]) at personalization level-1.
	ladder, lok := uncommittedLadder(fake.MerkleHash)
	if !lok {
		t.Fatal("ladder failed")
	}
	node := cm
	for level := 1; level <= 32; level++ {
		node = fakeHash(level-1, node, ladder[level-1])
	}
	if !bytes.Equal(out[64:96], node[:]) {
		t.Errorf("root = %x, want %x", out[64:96], node)
	}
	if frontier[0] != cm {
		t.Errorf("frontier[0] not updated to cm")
	}
}

func TestInsertLeavesSlotOne(t *testing.T) {
	fake := newFake()
	var cm [32]byte
	for i := range cm {
		cm[i] = 0xBB
	}
	var fr Frontier
	fr[0] = [32]byte{0x09}
	updated, out, ok := InsertLeaves(fr, 1, [][32]byte{cm}, fake.MerkleHash)
	if !ok {
		t.Fatal("InsertLeaves failed")
	}
	// ONE(32) || slotWord(1) || hash0(frontier0, cm) || root  => 128 bytes.
	if len(out) != 128 {
		t.Fatalf("len(out) = %d, want 128", len(out))
	}
	if got := binary.BigEndian.Uint64(out[56:64]); got != 1 {
		t.Errorf("slot word low64 = %d, want 1", got)
	}
	wantHash := fakeHash(0, fr[0], cm)
	if !bytes.Equal(out[64:96], wantHash[:]) {
		t.Errorf("intermediate hash = %x, want %x", out[64:96], wantHash)
	}
	if updated[1] != wantHash {
		t.Errorf("frontier[1] = %x, want %x", updated[1], wantHash)
	}
	if updated[0] != fr[0] {
		t.Errorf("frontier[0] changed unexpectedly")
	}
}

func TestInsertLeavesTwoLeavesLengths(t *testing.T) {
	fake := newFake()
	cm1 := [32]byte{0x01}
	cm2 := [32]byte{0x02}
	// leafCount=3: slots for indices 3,4 are 2,0 => result words:
	// ONE + [slot2,h,h] + [slot0] + root = 32 + 96 + 32 + 32 = 192.
	_, out, ok := InsertLeaves(Frontier{}, 3, [][32]byte{cm1, cm2}, fake.MerkleHash)
	if !ok {
		t.Fatal("InsertLeaves failed")
	}
	if len(out) != 192 {
		t.Fatalf("len(out) = %d, want 192", len(out))
	}
	if got := binary.BigEndian.Uint64(out[56:64]); got != 2 {
		t.Errorf("first slot = %d, want 2", got)
	}
	// Second slot word starts after ONE+slot+2 hashes = offset 32+32+64=128.
	if got := binary.BigEndian.Uint64(out[128+24 : 128+32]); got != 0 {
		t.Errorf("second slot = %d, want 0", got)
	}
}

func TestInsertLeavesRejectsOutOfTreeLeafCount(t *testing.T) {
	fake := newFake()
	cm := [32]byte{0x01}
	for _, lc := range []int64{-1, 1 << 32, math.MaxInt64, (1 << 62) - 1} {
		// Must return (zero, false), never panic (java-tron: catch-all).
		_, out, ok := InsertLeaves(Frontier{}, lc, [][32]byte{cm}, fake.MerkleHash)
		if ok || !isZeroWord(out) {
			t.Errorf("leafCount=%d: ok=%v out=%x, want false+zero", lc, ok, out)
		}
	}
	// Largest legal single insertion: leaf at index 2^32-1 (slot 32).
	_, out, ok := InsertLeaves(Frontier{}, treeWidth-1, [][32]byte{cm}, fake.MerkleHash)
	if !ok || len(out) == 0 || !bytes.Equal(out[:32], oneWord()) {
		t.Errorf("leafCount=2^32-1: ok=%v len=%d, want success", ok, len(out))
	}
}

func TestInsertLeavesHashFailureAndEmpty(t *testing.T) {
	fake := newFake()
	fake.merkleOK = false
	_, out, ok := InsertLeaves(Frontier{}, 0, [][32]byte{{0x01}}, fake.MerkleHash)
	if ok || !isZeroWord(out) {
		t.Errorf("hash failure: ok=%v out=%x, want false + zero word", ok, out)
	}
	fake2 := newFake()
	_, out, ok = InsertLeaves(Frontier{}, 0, nil, fake2.MerkleHash)
	if ok || !isZeroWord(out) {
		t.Errorf("empty leaves: ok=%v out=%x, want false + zero word", ok, out)
	}
}

// --- Mint ----------------------------------------------------------------------

func TestMintSuccessFakeCrypto(t *testing.T) {
	fake := newFake()
	v := NewVerifier(fake)
	out, ok := v.VerifyMintProof(buildMintInput(1000, 0))
	if !ok {
		t.Fatal("ok=false")
	}
	// leafCount=0 single leaf => 96-byte insertLeaves output.
	if len(out) != 96 || !bytes.Equal(out[:32], oneWord()) {
		t.Fatalf("out len=%d prefix=%x, want 96 + ONE", len(out), out[:32])
	}
	if fake.lastFinalValue != -1000 {
		t.Errorf("valueBalance = %d, want -1000 (mint negates value)", fake.lastFinalValue)
	}
	if fake.lastFinalSpends != 0 || fake.lastFinalReceives != 1 {
		t.Errorf("final spends/receives = %d/%d, want 0/1", fake.lastFinalSpends, fake.lastFinalReceives)
	}
	s, o, f := fake.counts()
	if s != 0 || o != 1 || f != 1 {
		t.Errorf("calls spend/output/final = %d/%d/%d, want 0/1/1", s, o, f)
	}
}

func TestMintFailures(t *testing.T) {
	// Wrong sizes.
	v := NewVerifier(newFake())
	for _, in := range [][]byte{nil, {}, make([]byte, 1503), make([]byte, 1505)} {
		out, ok := v.VerifyMintProof(in)
		if !ok || !isZeroWord(out) {
			t.Errorf("size %d: ok=%v out=%x, want true + zero", len(in), ok, out)
		}
	}
	// leafCount >= 2^32 rejected.
	out, ok := v.VerifyMintProof(buildMintInput(1000, 1<<32))
	if !ok || !isZeroWord(out) {
		t.Errorf("leafCount overflow: ok=%v out=%x, want true + zero", ok, out)
	}
	// Output proof failure.
	f2 := newFake()
	f2.outputOK = false
	out, ok = NewVerifier(f2).VerifyMintProof(buildMintInput(1000, 0))
	if !ok || !isZeroWord(out) {
		t.Errorf("outputOK=false: ok=%v out=%x, want true + zero", ok, out)
	}
	// Final (binding) failure — e.g. wrong value / wrong signHash.
	f3 := newFake()
	f3.finalOK = false
	out, ok = NewVerifier(f3).VerifyMintProof(buildMintInput(1000, 0))
	if !ok || !isZeroWord(out) {
		t.Errorf("finalOK=false: ok=%v out=%x, want true + zero", ok, out)
	}
}

// --- Burn ----------------------------------------------------------------------

func TestBurnSuccessAndFailure(t *testing.T) {
	fake := newFake()
	v := NewVerifier(fake)
	out, ok := v.VerifyBurnProof(buildBurnInput(1000))
	if !ok || !bytes.Equal(out, oneWord()) {
		t.Fatalf("burn ok=%v out=%x, want true + ONE", ok, out)
	}
	if fake.lastFinalValue != 1000 {
		t.Errorf("valueBalance = %d, want 1000", fake.lastFinalValue)
	}
	if fake.lastFinalSpends != 1 || fake.lastFinalReceives != 0 {
		t.Errorf("final spends/receives = %d/%d, want 1/0", fake.lastFinalSpends, fake.lastFinalReceives)
	}
	// spendAuthSig from calldata offset 320 must reach CheckSpend.
	var wantSig [64]byte
	for i := range wantSig {
		wantSig[i] = 0x06
	}
	if fake.lastSpendSig != wantSig {
		t.Errorf("spendAuthSig mismatch: %x", fake.lastSpendSig[:8])
	}
	// Crypto failure -> dataBoolean(false) but ok=true (Java parity).
	f2 := newFake()
	f2.spendOK = false
	out, ok = NewVerifier(f2).VerifyBurnProof(buildBurnInput(1000))
	if !ok || !isZeroWord(out) {
		t.Errorf("spendOK=false: ok=%v out=%x, want true + zero", ok, out)
	}
	// Wrong size.
	out, ok = v.VerifyBurnProof(make([]byte, 511))
	if !ok || !isZeroWord(out) {
		t.Errorf("short input: ok=%v, want true + zero", ok)
	}
}

// --- Transfer ------------------------------------------------------------------

func TestTransferSuccessFakeCrypto(t *testing.T) {
	cases := []struct {
		spends, receives int
		leafCount        uint64
		wantLen          int
	}{
		{1, 1, 1, 128}, // slot(1)=1: ONE + slot+hash + root = 32+64+32
		{1, 2, 0, 160}, // slots 0,1: 32 + (32) + (64) + root32
		{2, 1, 2, 96},  // slot(2)=0
		{2, 2, 3, 192}, // slots 2,0
	}
	for _, tc := range cases {
		fake := newFake()
		in := buildTransferInput(tc.spends, tc.receives, 0, tc.leafCount, false, false)
		out, ok := NewVerifier(fake).VerifyTransferProof(in)
		if !ok {
			t.Fatalf("%dx%d: ok=false out=%x", tc.spends, tc.receives, out)
		}
		if len(out) != tc.wantLen {
			t.Errorf("%dx%d leafCount=%d: len=%d want %d", tc.spends, tc.receives, tc.leafCount, len(out), tc.wantLen)
		}
		if !bytes.Equal(out[:32], oneWord()) {
			t.Errorf("%dx%d: prefix is not ONE", tc.spends, tc.receives)
		}
		s, o, f := fake.counts()
		if s != tc.spends || o != tc.receives || f != 1 {
			t.Errorf("%dx%d: calls %d/%d/%d", tc.spends, tc.receives, s, o, f)
		}
		if fake.lastFinalSpends != tc.spends || fake.lastFinalReceives != tc.receives {
			t.Errorf("%dx%d final lists %d/%d", tc.spends, tc.receives, fake.lastFinalSpends, fake.lastFinalReceives)
		}
	}
	// valueBalance is the parsed header value verbatim.
	fake := newFake()
	NewVerifier(fake).VerifyTransferProof(buildTransferInput(1, 1, 77, 0, false, false))
	if fake.lastFinalValue != 77 {
		t.Errorf("valueBalance = %d, want 77", fake.lastFinalValue)
	}
}

func TestTransferRejections(t *testing.T) {
	v := NewVerifier(newFake())

	// Bad total sizes.
	for _, sz := range []int{0, 2079, 2081, 2753} {
		out, ok := v.VerifyTransferProof(make([]byte, sz))
		if !ok || !isZeroWord(out) {
			t.Errorf("size %d: ok=%v, want true+zero", sz, ok)
		}
	}
	// Duplicate nullifiers / duplicate cms rejected before crypto.
	for _, tc := range []struct {
		name     string
		dupNF    bool
		dupCM    bool
		spends   int
		receives int
	}{
		{"dup nullifier", true, false, 2, 1},
		{"dup cm", false, true, 1, 2},
	} {
		fake := newFake()
		out, ok := NewVerifier(fake).VerifyTransferProof(buildTransferInput(tc.spends, tc.receives, 0, 0, tc.dupNF, tc.dupCM))
		if !ok || !isZeroWord(out) {
			t.Errorf("%s: ok=%v out=%x, want true+zero", tc.name, ok, out)
		}
		if s, o, _ := fake.counts(); s != 0 || o != 0 {
			t.Errorf("%s: crypto called spend=%d output=%d, want 0/0", tc.name, s, o)
		}
	}
	// leafCount >= 2^32-1 rejected.
	out, ok := v.VerifyTransferProof(buildTransferInput(1, 1, 0, (1<<32)-1, false, false))
	if !ok || !isZeroWord(out) {
		t.Errorf("leafCount bound: ok=%v, want true+zero", ok)
	}
	// Out-of-range spend offset must not panic.
	in := buildTransferInput(1, 1, 0, 0, false, false)
	copy(in[0:], wordBytes(1<<30))
	out, ok = v.VerifyTransferProof(in)
	if !ok || !isZeroWord(out) {
		t.Errorf("huge spendOffset: ok=%v, want true+zero", ok)
	}
	// Spend count (3) out of contract range.
	in = buildTransferInput(1, 1, 0, 0, false, false)
	copy(in[1312:], wordBytes(3))
	out, ok = v.VerifyTransferProof(in)
	if !ok || !isZeroWord(out) {
		t.Errorf("spendCount=3: ok=%v, want true+zero", ok)
	}
	// spendCount != spendAuthSigCount.
	in = buildTransferInput(1, 1, 0, 0, false, false)
	copy(in[1664:], wordBytes(2)) // sig section at 1664 for 1x1
	out, ok = v.VerifyTransferProof(in)
	if !ok || !isZeroWord(out) {
		t.Errorf("count mismatch: ok=%v, want true+zero", ok)
	}
	// Crypto failure -> zero word.
	f2 := newFake()
	f2.outputOK = false
	out, ok = NewVerifier(f2).VerifyTransferProof(buildTransferInput(1, 1, 0, 0, false, false))
	if !ok || !isZeroWord(out) {
		t.Errorf("outputOK=false: ok=%v, want true+zero", ok)
	}
}

// --- MerkleHash precompile -----------------------------------------------------

func TestMerkleHashPrecompileFake(t *testing.T) {
	v := NewVerifier(newFake())
	in := make([]byte, 96)
	putWord64(in, 0, 3)
	fill(in, 32, 0xAA, 32)
	fill(in, 64, 0xBB, 32)
	var left, right [32]byte
	for i := range left {
		left[i] = 0xAA
		right[i] = 0xBB
	}
	want := fakeHash(3, left, right)
	out, ok := v.MerkleHash(in)
	if !ok || !bytes.Equal(out, want[:]) {
		t.Fatalf("ok=%v out=%x want %x", ok, out, want)
	}
	// Short input fails the call (Java Pair(false, empty)).
	out, ok = v.MerkleHash(in[:95])
	if ok || out != nil {
		t.Errorf("short: ok=%v out=%x, want false+nil", ok, out)
	}
	// Level beyond the 6-bit personalization fails.
	big := make([]byte, 96)
	putWord64(big, 0, 64)
	if out, ok = v.MerkleHash(big); ok || out != nil {
		t.Errorf("level=64: ok=%v, want false+nil", ok)
	}
	// Trailing bytes beyond 96 are ignored by Java (fixed offsets).
	long := append(append([]byte{}, in...), 0xFF, 0xEE)
	out, ok = v.MerkleHash(long)
	if !ok || !bytes.Equal(out, want[:]) {
		t.Errorf("trailing bytes: ok=%v out=%x", ok, out)
	}
}

// --- Disabled verifier ---------------------------------------------------------

func TestDisabledVerifier(t *testing.T) {
	v := &Verifier{}
	if v.Enabled() {
		t.Fatal("zero Verifier must be disabled")
	}
	for name, in := range map[string][]byte{
		"mint":     buildMintInput(1, 0),
		"transfer": buildTransferInput(1, 1, 0, 0, false, false),
		"burn":     buildBurnInput(1),
	} {
		var out []byte
		var ok bool
		switch name {
		case "mint":
			out, ok = v.VerifyMintProof(in)
		case "transfer":
			out, ok = v.VerifyTransferProof(in)
		case "burn":
			out, ok = v.VerifyBurnProof(in)
		}
		if ok || !isZeroWord(out) {
			t.Errorf("%s disabled: ok=%v out=%x, want false+zero", name, ok, out)
		}
	}
	if out, ok := v.MerkleHash(make([]byte, 96)); ok || out != nil {
		t.Errorf("merkle disabled: ok=%v, want false+nil", ok)
	}
}

// --- Ladder consistency (fake backend TreeUncommitted vs derived) --------------

func TestLadderConsistentWithTreeUncommitted(t *testing.T) {
	fake := newFake()
	ladder, ok := uncommittedLadder(fake.MerkleHash)
	if !ok {
		t.Fatal("ladder failed")
	}
	for i := 0; i < 32; i++ {
		node, tok := fake.TreeUncommitted(i)
		if !tok || node != ladder[i] {
			t.Errorf("level %d: TreeUncommitted=%x ladder=%x", i, node, ladder[i])
		}
	}
	// Verifier's cached ladder path (exercised via a mint call) must agree.
	v := NewVerifier(fake)
	if _, ok := v.VerifyMintProof(buildMintInput(5, 0)); !ok {
		t.Fatal("mint failed")
	}
	cached, ok := v.ladderFor()
	if !ok || cached != ladder {
		t.Errorf("cached ladder mismatch")
	}
}

// --- Concurrency (race detector bait) -------------------------------------------

func TestConcurrentUse(t *testing.T) {
	v := NewVerifier(newFake())
	mintIn := buildMintInput(1000, 0)
	transferIn := buildTransferInput(1, 1, 0, 1, false, false)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				if _, ok := v.VerifyMintProof(mintIn); !ok {
					t.Error("mint not ok")
					return
				}
				if _, ok := v.VerifyTransferProof(transferIn); !ok {
					t.Error("transfer not ok")
					return
				}
				if _, ok := v.VerifyBurnProof(buildBurnInput(3)); !ok {
					t.Error("burn not ok")
					return
				}
			}
		}()
	}
	wg.Wait()
}

// --- Energies / disabled-init error type ----------------------------------------

func TestEnergyConstants(t *testing.T) {
	if EnergyVerifyMintProof != 150000 || EnergyVerifyTransferProof != 200000 ||
		EnergyVerifyBurnProof != 150000 || EnergyMerkleHash != 500 {
		t.Errorf("energy constants drifted from java-tron")
	}
	if !errors.Is(ErrZkSnarkDisabled, ErrZkSnarkDisabled) {
		t.Error("ErrZkSnarkDisabled must be comparable")
	}
}
