package zksnark

import "encoding/binary"

// MerkleHashFunc hashes two child nodes at the given level (0..31 in
// insertLeaves; the standalone MerkleHash precompile accepts 0..63, the
// 6-bit Pedersen personalization range).
type MerkleHashFunc func(level int, left, right [32]byte) ([32]byte, bool)

// Frontier is the 33-word incremental-tree frontier carried in
// Mint/Transfer calldata (java-tron byte[33][32]).
type Frontier [33][32]byte

// getFrontierSlot mirrors VerifyProof.getFrontierSlot: for an odd leaf
// index, the slot is the repunit position at which the leaf completes a
// subtree (number of trailing 1-bits of leafIndex); even indices return 0.
func getFrontierSlot(leafIndex int64) int {
	slot := 0
	if leafIndex%2 != 0 {
		exp1 := 1
		var pow1 int64 = 2
		pow2 := pow1 << 1
		for slot == 0 {
			if (leafIndex+1-pow1)%pow2 == 0 {
				slot = exp1
			} else {
				pow1 = pow2
				pow2 = pow2 << 1
				exp1++
			}
		}
	}
	return slot
}

// InsertLeaves mirrors VerifyProof.insertLeaves.
//
// The returned byte layout on success is:
//
//	[0..32]                DataWord.ONE (success flag, java-tron merge)
//	then for each inserted leaf i:
//	  slot[i] as a 32-byte big-endian word,
//	  followed by slot[i] Merkle hashes (levels 0..slot[i]-1)
//	finally the new tree root (32 bytes).
//
// frontier is updated in place semantics: the updated frontier is returned
// alongside the result. leafCount is the number of leaves already in the
// tree (the first new leaf lands at position leafCount). At least one leaf
// is required (java-tron indexes slot[cmCount-1] and would throw on zero).
//
// On failure (hash error) it returns a zero word and ok=false; callers
// following java-tron translate that to Pair(true, ZERO).
func InsertLeaves(frontier Frontier, leafCount int64, leaves [][32]byte, hash MerkleHashFunc) (Frontier, []byte, bool) {
	ladder, ok := uncommittedLadder(hash)
	if !ok {
		return frontier, zeroWord(), false
	}
	return insertLeavesWithLadder(frontier, leafCount, leaves, hash, ladder)
}

func insertLeavesWithLadder(frontier Frontier, leafCount int64, leaves [][32]byte, hash MerkleHashFunc, ladder [32][32]byte) (Frontier, []byte, bool) {
	cmCount := len(leaves)
	if cmCount == 0 {
		return frontier, zeroWord(), false
	}
	// Java's callers bound leafCount (mint < 2^32, transfer < 2^32-1) and
	// its catch-all turns any in-treebookkeeping blow-up into a zero word.
	// Guard here so the exported helper cannot overflow getFrontierSlot
	// (divide-by-zero / runaway loop) or index past frontier/ladder.
	if leafCount < 0 || leafCount > treeWidth-int64(cmCount) {
		return frontier, zeroWord(), false
	}
	slots := make([]int, cmCount)
	resultLen := 32 // final root word
	for i := 0; i < cmCount; i++ {
		slots[i] = getFrontierSlot(leafCount + int64(i))
		resultLen += (slots[i] + 1) * 32
	}
	result := make([]byte, 0, resultLen)
	var nodeValue [32]byte
	var nodeIndex int64
	for i := 0; i < cmCount; i++ {
		var slotWord [32]byte
		binary.BigEndian.PutUint64(slotWord[24:], uint64(slots[i]&0xFF))
		result = append(result, slotWord[:]...)
		nodeIndex = int64(i) + leafCount + treeWidth - 1
		nodeValue = leaves[i]
		if slots[i] == 0 {
			frontier[0] = nodeValue
			continue
		}
		for level := 1; level <= slots[i]; level++ {
			var left, right [32]byte
			if nodeIndex%2 == 0 {
				left = frontier[level-1]
				right = nodeValue
				nodeIndex = (nodeIndex - 1) / 2
			} else {
				left = nodeValue
				right = ladder[level-1]
				nodeIndex = nodeIndex / 2
			}
			h, ok := hash(level-1, left, right)
			if !ok {
				return frontier, zeroWord(), false
			}
			nodeValue = h
			result = append(result, h[:]...)
		}
		frontier[slots[i]] = nodeValue
	}
	for level := slots[cmCount-1] + 1; level <= 32; level++ {
		var left, right [32]byte
		if nodeIndex%2 == 0 {
			left = frontier[level-1]
			right = nodeValue
			nodeIndex = (nodeIndex - 1) / 2
		} else {
			left = nodeValue
			right = ladder[level-1]
			nodeIndex = nodeIndex / 2
		}
		h, ok := hash(level-1, left, right)
		if !ok {
			return frontier, zeroWord(), false
		}
		nodeValue = h
	}
	result = append(result, nodeValue[:]...)
	// Success: merge(DataWord.ONE, result).
	out := make([]byte, 0, 32+len(result))
	out = append(out, oneWord()...)
	out = append(out, result...)
	return frontier, out, true
}

func (v *Verifier) insertLeaves(frontier Frontier, leafCount int64, leaves [][32]byte) ([]byte, bool) {
	ladder, ok := v.ladderFor()
	if !ok {
		return zeroWord(), false
	}
	_, out, ok := insertLeavesWithLadder(frontier, leafCount, leaves, v.crypto.MerkleHash, ladder)
	return out, ok
}

// frontierAt reads the 33 frontier words starting at offset.
func frontierAt(data []byte, offset int) Frontier {
	var f Frontier
	for i := 0; i < 33; i++ {
		f[i] = wordAt(data, offset+i*32)
	}
	return f
}

// --- 0x1000001 VerifyMintProof ----------------------------------------------
//
// Calldata (1504 bytes, all words big-endian where numeric):
//
//	[0..32]      cm        [32..64]    cv       [64..96]   epk
//	[96..288]    proof     [288..352]  bindingSig
//	[352..384]   value (uint64 word, parseLongSafe)
//	[384..416]   signHash
//	[416..1472]  frontier[33]
//	[1472..1504] leafCount (parseLongSafe)
//
// Checks: CheckOutput(cv, cm, epk, proof) && FinalCheck(-value, bindingSig,
// signHash, spends=[], receives=[cv]). On success returns
// insertLeaves(frontier, leafCount, [cm]); on any failure 32 zero bytes.
func (v *Verifier) VerifyMintProof(data []byte) ([]byte, bool) {
	if !v.Enabled() {
		return zeroWord(), false
	}
	if len(data) != MintInputSize {
		return zeroWord(), true
	}
	cm := slice32(data, 0)
	cv := slice32(data, 32)
	epk := slice32(data, 64)
	proof := slice192(data, 96)
	bindingSig := slice64(data, 288)
	value := parseLongSafe(data, 352)
	signHash := slice32(data, 384)
	frontier := frontierAt(data, 416)
	leafCount := parseLongSafe(data, 1472)
	if leafCount >= treeWidth {
		return zeroWord(), true
	}
	// valueBalance = -value (mint creates value out of the public side).
	// parseLongSafe never returns MinInt64, so negation cannot overflow.
	result := v.crypto.CheckOutput(cv, cm, epk, proof)
	result = result && v.crypto.FinalCheck(-value, bindingSig, signHash, nil, [][32]byte{cv})
	if !result {
		return zeroWord(), true
	}
	out, ok := v.insertLeaves(frontier, leafCount, [][32]byte{cm})
	if !ok {
		return zeroWord(), true
	}
	return out, true
}

// --- 0x1000003 VerifyBurnProof ----------------------------------------------
//
// Calldata (512 bytes):
//
//	[0..32]      nullifier [32..64]   anchor   [64..96]   cv
//	[96..128]    rk        [128..320] proof    [320..384] spendAuthSig
//	[384..416]   value (parseLongSafe) [416..480] bindingSig
//	[480..512]   signHash
//
// Checks: CheckSpend(cv, anchor, nullifier, rk, proof, spendAuthSig,
// signHash) && FinalCheck(value, bindingSig, signHash, spends=[cv],
// receives=[]). Returns dataBoolean(result): 0x00..01 or 0x00..00.
func (v *Verifier) VerifyBurnProof(data []byte) ([]byte, bool) {
	if !v.Enabled() {
		return zeroWord(), false
	}
	if len(data) != BurnInputSize {
		return dataBoolean(false), true
	}
	nullifier := slice32(data, 0)
	anchor := slice32(data, 32)
	cv := slice32(data, 64)
	rk := slice32(data, 96)
	proof := slice192(data, 128)
	spendAuthSig := slice64(data, 320)
	value := parseLongSafe(data, 384)
	bindingSig := slice64(data, 416)
	signHash := slice32(data, 480)

	result := v.crypto.CheckSpend(cv, anchor, nullifier, rk, proof, spendAuthSig, signHash)
	result = result && v.crypto.FinalCheck(value, bindingSig, signHash, [][32]byte{cv}, nil)
	return dataBoolean(result), true
}

// --- 0x1000002 VerifyTransferProof ------------------------------------------
//
// Calldata: fixed 1312-byte header, then three dynamically-offset sections.
//
// Header:
//
//	[0..32]      spendOffset        (parseIntSafe)
//	[32..64]     spendAuthSigOffset (parseIntSafe)
//	[64..96]     receiveOffset      (parseIntSafe)
//	[96..160]    bindingSig
//	[160..192]   signHash
//	[192..224]   value (parseLongSafe) = valueBalance
//	[224..1280]  frontier[33]
//	[1280..1312] leafCount (parseLongSafe)
//
// Sections (each prefixed with a 32-byte count word at its offset):
//
//	spend section:       count, then per spend 320 bytes:
//	                     nf[32] anchor[32] cv[32] rk[32] proof[192]
//	spendAuthSig section: count, then 64 bytes per spend
//	receive section:     count, then per receive 288 bytes:
//	                     cm[32] cv[32] epk[32] proof[192]
//
// Total size is determined by counts: 1312 + 32+320*S + 32+64*S + 32+288*R
// giving {2080, 2368, 2464, 2752} for (S,R) in {1,2}x{1,2}.
//
// Checks: all spend proofs+auth sigs, all output proofs, and
// FinalCheck(value, bindingSig, signHash, spendCvs, receiveCvs). Duplicate
// nullifiers and duplicate receive cms are rejected before any crypto
// (as in Java). On success returns insertLeaves(frontier, leafCount,
// receiveCms); on any failure 32 zero bytes. Java would throw (caught ->
// zero word) on out-of-range offsets/counts overflowing the buffer; this
// port bounds-checks every slice instead and likewise returns zero.
func (v *Verifier) VerifyTransferProof(data []byte) ([]byte, bool) {
	if !v.Enabled() {
		return zeroWord(), false
	}
	valid := false
	for _, s := range TransferInputSizes {
		if len(data) == s {
			valid = true
			break
		}
	}
	if !valid {
		return zeroWord(), true
	}
	spendOffset := parseIntSafe(data, 0)
	spendAuthSigOffset := parseIntSafe(data, 32)
	receiveOffset := parseIntSafe(data, 64)
	bindingSig := slice64(data, 96)
	signHash := slice32(data, 160)
	value := parseLongSafe(data, 192)
	frontier := frontierAt(data, 224)
	leafCount := parseLongSafe(data, 1280)
	if leafCount >= treeWidth-1 {
		return zeroWord(), true
	}
	// Bounds-check the three section starts before reading counts.
	n := int64(len(data))
	sectionStart := func(off int) (int64, bool) {
		if off < 0 || int64(off)+32 > n {
			return 0, false
		}
		return int64(off) + 32, true
	}
	spendBase, ok1 := sectionStart(spendOffset)
	sigBase, ok2 := sectionStart(spendAuthSigOffset)
	recvBase, ok3 := sectionStart(receiveOffset)
	if !ok1 || !ok2 || !ok3 {
		return zeroWord(), true
	}
	spendCount := parseIntSafe(data, spendOffset)
	spendAuthSigCount := parseIntSafe(data, spendAuthSigOffset)
	receiveCount := parseIntSafe(data, receiveOffset)
	if spendCount != spendAuthSigCount || spendCount < 1 || spendCount > 2 || receiveCount < 1 || receiveCount > 2 {
		return zeroWord(), true
	}
	S, R := int64(spendCount), int64(receiveCount)
	if spendBase+320*S > n || sigBase+64*S > n || recvBase+288*R > n {
		return zeroWord(), true
	}
	sb, gb, rb := int(spendBase), int(sigBase), int(recvBase)

	nfs := make([][32]byte, S)
	anchors := make([][32]byte, S)
	spendCvs := make([][32]byte, S)
	rks := make([][32]byte, S)
	spendProofs := make([][192]byte, S)
	for i := int64(0); i < S; i++ {
		base := sb + 320*int(i)
		nfs[i] = slice32(data, base)
		anchors[i] = slice32(data, base+32)
		spendCvs[i] = slice32(data, base+64)
		rks[i] = slice32(data, base+96)
		spendProofs[i] = slice192(data, base+128)
	}
	spendSigs := make([][64]byte, S)
	for i := int64(0); i < S; i++ {
		spendSigs[i] = slice64(data, gb+64*int(i))
	}
	receiveCms := make([][32]byte, R)
	receiveCvs := make([][32]byte, R)
	receiveEpks := make([][32]byte, R)
	receiveProofs := make([][192]byte, R)
	for i := int64(0); i < R; i++ {
		base := rb + 288*int(i)
		receiveCms[i] = slice32(data, base)
		receiveCvs[i] = slice32(data, base+32)
		receiveEpks[i] = slice32(data, base+64)
		receiveProofs[i] = slice192(data, base+96)
	}
	// Duplicate nullifier / duplicate note-commitment rejection (Java
	// uses hex-string sets; byte-array comparison is equivalent).
	for i := int64(0); i < S; i++ {
		for j := i + 1; j < S; j++ {
			if nfs[i] == nfs[j] {
				return zeroWord(), true
			}
		}
	}
	for i := int64(0); i < R; i++ {
		for j := i + 1; j < R; j++ {
			if receiveCms[i] == receiveCms[j] {
				return zeroWord(), true
			}
		}
	}
	result := true
	for i := int64(0); i < S; i++ {
		result = v.crypto.CheckSpend(spendCvs[i], anchors[i], nfs[i], rks[i], spendProofs[i], spendSigs[i], signHash) && result
	}
	for i := int64(0); i < R; i++ {
		result = v.crypto.CheckOutput(receiveCvs[i], receiveCms[i], receiveEpks[i], receiveProofs[i]) && result
	}
	result = v.crypto.FinalCheck(value, bindingSig, signHash, spendCvs, receiveCvs) && result
	if !result {
		return zeroWord(), true
	}
	out, ok := v.insertLeaves(frontier, leafCount, receiveCms)
	if !ok {
		return zeroWord(), true
	}
	return out, true
}

// --- 0x1000004 MerkleHash ----------------------------------------------------
//
// Calldata (96 bytes): level word [0..32] (parseIntSafe), left [32..64],
// right [64..96]. Returns the 32-byte Pedersen Merkle CRH. Extra trailing
// bytes are ignored (Java arraycopy from fixed offsets). Short input or an
// out-of-personalization-range level fails the call: (nil, false), matching
// Java's Pair(false, EMPTY). Levels above 63 do not fit the 6-bit Pedersen
// personalization and are rejected rather than silently truncated.
func (v *Verifier) MerkleHash(data []byte) ([]byte, bool) {
	if !v.Enabled() {
		return nil, false
	}
	if len(data) < MerkleHashMinSize {
		return nil, false
	}
	level := parseIntSafe(data, 0)
	if level < 0 || level > 63 {
		return nil, false
	}
	left := slice32(data, 32)
	right := slice32(data, 64)
	h, ok := v.crypto.MerkleHash(level, left, right)
	if !ok {
		return nil, false
	}
	out := make([]byte, 32)
	copy(out, h[:])
	return out, true
}
