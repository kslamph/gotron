// Package zksnark implements the Sapling shielded-transfer TVM precompiles
// 0x1000001-0x1000004, byte-compatible with
// java-tron's PrecompiledContracts.java (VerifyMintProof,
// VerifyTransferProof, VerifyBurnProof, MerkleHash).
//
// Split of responsibilities:
//
//   - Pure Go (this package, always built): ABI byte parsing exactly as in
//     Java (including DataWord.longValueSafe/intValueSafe clamping), the
//     incremental-Merkle-tree frontier update (insertLeaves, including
//     getFrontierSlot and the UNCOMMITTED empty-node ladder), energy
//     constants, and input validation. This layer is fully testable without
//     a real backend, using a mock Crypto.
//   - Cryptographic primitives (the Crypto interface): not implemented in
//     this release, so shielded TRC-20 is not supported out of the box.
//     A custom verifier can be injected with gotron.WithZkSnarkVerifier.
//
// Return-value convention mirrors java-tron: Verify* precompiles always
// "succeed" at the call level (ok=true) and signal proof failure with a
// 32-byte all-zero word (or, for insertLeaves success, a 0x...01-prefixed
// frontier update). The exception is a disabled verifier (no Crypto):
// methods then return ok=false so the TVM fails the call instead of
// silently accepting an unverified proof. MerkleHash likewise returns
// ok=false on invalid input, matching Java's Pair(false, empty).
package zksnark

import (
	"encoding/binary"
	"errors"
	"math"
	"sync"
)

// Precompile addresses (as in java-tron PrecompiledContracts).
const (
	AddrVerifyMintProof     = "0x1000001"
	AddrVerifyTransferProof = "0x1000002"
	AddrVerifyBurnProof     = "0x1000003"
	AddrMerkleHash          = "0x1000004"
)

// Energy costs, identical to PrecompiledContracts.getEnergyForData.
const (
	EnergyVerifyMintProof     int64 = 150000
	EnergyVerifyTransferProof int64 = 200000
	EnergyVerifyBurnProof     int64 = 150000
	EnergyMerkleHash          int64 = 500
)

// Calldata sizes (java-tron VerifyProof subclasses).
const (
	MintInputSize     = 1504
	BurnInputSize     = 512
	MerkleHashMinSize = 96
)

// TransferInputSizes are the four legal VerifyTransferProof calldata sizes
// (1-or-2 spends x 1-or-2 receives).
var TransferInputSizes = [4]int{2080, 2368, 2464, 2752}

// treeWidth is java-tron's TREE_WIDTH = 1<<32 (Sapling tree capacity).
const treeWidth int64 = 1 << 32

// ErrZkSnarkDisabled is returned when the verifier has no cryptographic
// backend: shielded TRC-20 is not supported in this release.
var ErrZkSnarkDisabled = errors.New("zksnark: shielded TRC-20 is not supported in this release")

// Crypto is the cryptographic primitive interface a verifier backend
// implements (test doubles do so in this package's tests).
//
// All values are raw on-chain encodings: 32-byte compressed Jubjub points /
// field elements, 192-byte Groth16 proofs, 64-byte RedJubjub signatures
// (R || S).
type Crypto interface {
	// CheckSpend verifies a Sapling spend Groth16 proof AND the
	// RedJubjub spend-authority signature over signHash under rk
	// (java-tron's librustzcashSaplingCheckSpend[New]).
	CheckSpend(cv, anchor, nullifier, rk [32]byte, proof [192]byte, spendAuthSig [64]byte, signHash [32]byte) bool
	// CheckOutput verifies a Sapling output Groth16 proof
	// (librustzcashSaplingCheckOutput[New]).
	CheckOutput(cv, cm, epk [32]byte, proof [192]byte) bool
	// FinalCheck verifies the RedJubjub binding signature: it recomputes
	// bvk = sum(spendCvs) - sum(receiveCvs) - [valueBalance]*V and verifies
	// bindingSig over signHash. Either list may be empty (mint has no
	// spends; burn-without-change has no receives).
	// (librustzcashSaplingFinalCheck[New]).
	FinalCheck(valueBalance int64, bindingSig [64]byte, signHash [32]byte, spendCvs, receiveCvs [][32]byte) bool
	// MerkleHash is the Pedersen Merkle CRH: personalization = level,
	// result is the u-coordinate of the hash point.
	MerkleHash(level int, left, right [32]byte) ([32]byte, bool)
	// TreeUncommitted returns the empty-tree node at the given level
	// (0 = Scalar::one(), the uncommitted leaf). Only levels 0..31 are
	// used by insertLeaves.
	TreeUncommitted(level int) ([32]byte, bool)
}

// Verifier executes the four shielded precompiles. Its four methods match
// the tvm.ZkSnarkVerifier interface:
//
//	VerifyMintProof(input []byte) (output []byte, ok bool)
//	VerifyTransferProof(input []byte) (output []byte, ok bool)
//	VerifyBurnProof(input []byte) (output []byte, ok bool)
//	MerkleHash(input []byte) (output []byte, ok bool)
//
// The zero value is a disabled verifier. Use NewVerifier with a Crypto
// backend; DefaultVerifier is disabled in this release. Verifier is safe
// for concurrent use.
type Verifier struct {
	crypto Crypto

	ladderMu  sync.Mutex
	ladder    [32][32]byte
	hasLadder bool
}

// NewVerifier returns a Verifier backed by c. A nil c yields a disabled
// verifier (see package docs for the ok=false convention).
func NewVerifier(c Crypto) *Verifier {
	return &Verifier{crypto: c}
}

// Enabled reports whether a cryptographic backend is attached.
func (v *Verifier) Enabled() bool {
	return v != nil && v.crypto != nil
}

// --- Java-compatible word parsing -------------------------------------------
//
// java-tron VerifyProof.parseLong/parseInt read a 32-byte big-endian word via
// ByteUtil.parseBytes (right-zero-padded / empty when out of range) and
// DataWord.longValueSafe/intValueSafe:
//
//	longValueSafe: bytesOccupied>8 or (signed)long<0  -> Long.MAX_VALUE
//	intValueSafe:  bytesOccupied>4 or (signed)int<0   -> Integer.MAX_VALUE
//
// where bytesOccupied counts significant (non-leading-zero) bytes. Callers
// in this package validate lengths before parsing, so the padding/empty
// behaviour only matters inside the helpers themselves (and MerkleHash,
// where a short word is still parsed before arraycopy fails in Java).

func parseBytesWord(data []byte, offset int) [32]byte {
	var out [32]byte
	if offset < 0 || offset >= len(data) {
		return out
	}
	copy(out[:], data[offset:])
	return out
}

func significantBytes(w [32]byte) int {
	for i := 0; i < 32; i++ {
		if w[i] != 0 {
			return 32 - i
		}
	}
	return 0
}

// parseLongSafe mirrors DataWord.longValueSafe on the 32-byte word at offset.
func parseLongSafe(data []byte, offset int) int64 {
	w := parseBytesWord(data, offset)
	if significantBytes(w) > 8 {
		return math.MaxInt64
	}
	v := int64(binary.BigEndian.Uint64(w[24:]))
	if v < 0 {
		return math.MaxInt64
	}
	return v
}

// parseIntSafe mirrors DataWord.intValueSafe on the 32-byte word at offset.
func parseIntSafe(data []byte, offset int) int {
	w := parseBytesWord(data, offset)
	if significantBytes(w) > 4 {
		return math.MaxInt32
	}
	v := int(int32(binary.BigEndian.Uint32(w[28:])))
	if v < 0 {
		return math.MaxInt32
	}
	return v
}

// wordAt copies the 32-byte word at offset (zero padded). Callers must have
// validated offset+32 <= len(data) — except MerkleHash/Burn/Mint paths where
// the fixed-size check already guarantees it.
func wordAt(data []byte, offset int) [32]byte {
	return parseBytesWord(data, offset)
}

func slice32(data []byte, offset int) [32]byte { return wordAt(data, offset) }

func slice64(data []byte, offset int) [64]byte {
	var out [64]byte
	copy(out[:], data[offset:])
	return out
}

func slice192(data []byte, offset int) [192]byte {
	var out [192]byte
	copy(out[:], data[offset:])
	return out
}

// zeroWord is java-tron's DataWord.ZERO / dataBoolean(false).
func zeroWord() []byte { return make([]byte, 32) }

// oneWord is java-tron's DataWord.ONE / dataBoolean(true): 31 zero bytes + 1.
func oneWord() []byte {
	b := make([]byte, 32)
	b[31] = 1
	return b
}

func dataBoolean(ok bool) []byte {
	if ok {
		return oneWord()
	}
	return zeroWord()
}

// uncommittedLadder builds java-tron's UNCOMMITTED ladder using hash:
// UNCOMMITTED[0] = Scalar::one() (01 followed by 31 zero bytes), and
// UNCOMMITTED[i+1] = MerkleHash(i, UNCOMMITTED[i], UNCOMMITTED[i]).
func uncommittedLadder(hash func(level int, left, right [32]byte) ([32]byte, bool)) ([32][32]byte, bool) {
	var ladder [32][32]byte
	ladder[0][0] = 1
	for i := 0; i < 31; i++ {
		h, ok := hash(i, ladder[i], ladder[i])
		if !ok {
			return ladder, false
		}
		ladder[i+1] = h
	}
	return ladder, true
}

// ladderFor returns the verifier's cached empty-node ladder, computing it
// once from its Crypto backend exactly as java-tron does: iteratively via
// MerkleHash (UNCOMMITTED[i+1] = Hash(i, UNCOMMITTED[i], UNCOMMITTED[i])).
// Backends also expose TreeUncommitted (the same ladder computed by the
// backend itself); tests cross-check the two derivations agree.
func (v *Verifier) ladderFor() ([32][32]byte, bool) {
	if v == nil || v.crypto == nil {
		return [32][32]byte{}, false
	}
	v.ladderMu.Lock()
	defer v.ladderMu.Unlock()
	if v.hasLadder {
		return v.ladder, true
	}
	ladder, ok := uncommittedLadder(v.crypto.MerkleHash)
	if !ok {
		return [32][32]byte{}, false
	}
	v.ladder = ladder
	v.hasLadder = true
	return ladder, true
}
