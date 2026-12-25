package tvm

import (
	"encoding/binary"
	"math"
	"math/big"
	"math/bits"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/crypto/blake2b"
	"github.com/ethereum/go-ethereum/crypto/bn256"
	"github.com/ethereum/go-ethereum/crypto/secp256r1"
	"github.com/holiman/uint256"
	"golang.org/x/crypto/ripemd160"
)

// precompile is one native contract. run returns ok=false to fail the call
// (forwarded energy burned, state reverted); err is an exception in the
// calling frame.
type precompile struct {
	energy func(evm *EVM, input []byte) uint64
	run    func(evm *EVM, caller TronAddr, input []byte) (out []byte, ok bool, err error)
}

func fixed(n uint64) func(*EVM, []byte) uint64 { return func(*EVM, []byte) uint64 { return n } }

func perWord(base, word uint64) func(*EVM, []byte) uint64 {
	return func(_ *EVM, in []byte) uint64 { return base + word*wordCount(uint64(len(in))) }
}

// pure wraps a precompile that cannot fail.
func pure(fn func([]byte) []byte) func(*EVM, TronAddr, []byte) ([]byte, bool, error) {
	return func(_ *EVM, _ TronAddr, in []byte) ([]byte, bool, error) { return fn(in), true, nil }
}

// Precompile addresses are matched on the full 256-bit word, so a word with
// 0x41 or other high bits set is an ordinary address.
var precompiles = map[uint64]*precompile{
	0x01: {fixed(3000), pure(ecRecover)},
	0x02: {perWord(60, 12), pure(func(in []byte) []byte { h := sha256Sum(in); return h[:] })},
	// Not RIPEMD-160: java-tron hashes SHA-256 twice. See 0x020003.
	0x03:  {perWord(600, 120), pure(func(in []byte) []byte { h := sha256Sum(in); h = sha256Sum(h[:20]); return h[:] })},
	0x04:  {perWord(15, 3), pure(func(in []byte) []byte { return append([]byte{}, in...) })},
	0x05:  {modExpEnergy, modExp},
	0x06:  {fixed(150), bn256Add},
	0x07:  {fixed(6000), bn256Mul},
	0x08:  {func(_ *EVM, in []byte) uint64 { return 45000 + 34000*uint64(len(in)/192) }, bn256Pairing},
	0x09:  {signEnergy(6), batchValidateSign},
	0x0a:  {signEnergy(5), validateMultiSign},
	0x100: {fixed(6900), pure(p256Verify)},

	0x020003: {perWord(600, 120), pure(ethRipemd160)},
	0x020009: {blake2FEnergy, blake2F},
}

func (evm *EVM) precompile(addr *uint256.Int) *precompile {
	if !addr.IsUint64() {
		return nil
	}
	n := addr.Uint64()
	if n == 0x100 && !evm.cfg.Osaka {
		return nil
	}
	return precompiles[n]
}

// padded returns in[off:off+n], zero-filled past the end.
func padded(in []byte, off, n uint64) []byte {
	out := make([]byte, n)
	if off < uint64(len(in)) {
		copy(out, in[off:])
	}
	return out
}

// intSafe is java DataWord.intValueSafe.
func intSafe(b []byte) int {
	var w uint256.Int
	w.SetBytes(b)
	if w.LtUint64(math.MaxInt32) {
		return int(w.Uint64())
	}
	return math.MaxInt32
}

// recoverAddr returns the signer of hash for a signature r || s || v, or
// ok=false if it is invalid.
func recoverAddr(hash, r, s []byte, v byte) (TronAddr, bool) {
	if v != 27 && v != 28 ||
		!crypto.ValidateSignatureValues(v-27, new(big.Int).SetBytes(r), new(big.Int).SetBytes(s), false) {
		return TronAddr{}, false
	}
	sig := make([]byte, 65)
	copy(sig, r)
	copy(sig[32:], s)
	sig[64] = v - 27
	pub, err := crypto.Ecrecover(hash, sig)
	if err != nil {
		return TronAddr{}, false
	}
	return hashToAddr(pub[1:]), true
}

func ecRecover(in []byte) []byte {
	if len(in) < 96 {
		return nil
	}
	for _, b := range in[32:63] {
		if b != 0 {
			return nil
		}
	}
	addr, ok := recoverAddr(in[:32], in[64:96], padded(in, 96, 32), in[63])
	if !ok {
		return nil
	}
	w := fullAddrWord(addr)
	out := w.Bytes32()
	return out[:]
}

const modExpLimit = 1024

func modExpLens(in []byte) (base, exp, mod uint64) {
	return uint64(intSafe(padded(in, 0, 32))), uint64(intSafe(padded(in, 32, 32))), uint64(intSafe(padded(in, 64, 32)))
}

// modExpEnergy follows java: TIP-7883 under Osaka, EIP-198 otherwise.
func modExpEnergy(evm *EVM, in []byte) uint64 {
	baseLen, expLen, modLen := modExpLens(in)
	head := new(big.Int).SetBytes(padded(in, 96+baseLen, min(expLen, 32)))
	highBit := uint64(0)
	if n := head.BitLen(); n > 0 {
		highBit = uint64(n - 1)
	}
	x := max(baseLen, modLen)
	var mult, iter, floor, divisor uint64 = 0, highBit, 0, 1
	if evm.cfg.Osaka {
		mult, floor = 16, 500
		if x > 32 {
			words := (x + 7) / 8
			mult = 2 * words * words
		}
		if expLen > 32 {
			iter += 16 * (expLen - 32)
		}
		iter = max(iter, 1)
	} else {
		switch {
		case x <= 64:
			mult = x * x
		case x <= 1024:
			mult = x*x/4 + 96*x - 3072
		default:
			mult = x*x/16 + 480*x - 199680
		}
		if expLen > 32 {
			iter += 8 * (expLen - 32)
		}
		iter, divisor = max(iter, 1), 20
	}
	hi, lo := bits.Mul64(mult, iter)
	if hi != 0 {
		return math.MaxInt64
	}
	return min(max(lo/divisor, floor), math.MaxInt64)
}

func modExp(evm *EVM, _ TronAddr, in []byte) ([]byte, bool, error) {
	baseLen, expLen, modLen := modExpLens(in)
	if evm.cfg.Osaka && (baseLen > modExpLimit || expLen > modExpLimit || modLen > modExpLimit) {
		return nil, false, nil
	}
	if baseLen == 0 && modLen == 0 {
		if expLen > modExpLimit {
			return nil, false, ErrOutOfTime
		}
		return []byte{}, true, nil
	}
	arg := func(off, n uint64) *big.Int {
		if off >= uint64(len(in)) {
			return new(big.Int)
		}
		return new(big.Int).SetBytes(padded(in, off, n))
	}
	base := arg(96, baseLen)
	exp := arg(96+baseLen, expLen)
	mod := arg(96+baseLen+expLen, modLen)
	if mod.Sign() == 0 {
		if evm.cfg.Osaka {
			return make([]byte, modLen), true, nil
		}
		return []byte{}, true, nil
	}
	res := new(big.Int).Exp(base, exp, mod).Bytes()
	out := make([]byte, max(int(modLen), len(res)))
	copy(out[len(out)-len(res):], res)
	return out, true, nil
}

func curvePoint(in []byte, off uint64) (*bn256.G1, error) {
	p := new(bn256.G1)
	_, err := p.Unmarshal(padded(in, off, 64))
	return p, err
}

func bn256Add(_ *EVM, _ TronAddr, in []byte) ([]byte, bool, error) {
	a, errA := curvePoint(in, 0)
	b, errB := curvePoint(in, 64)
	if errA != nil || errB != nil {
		return nil, false, nil
	}
	res := new(bn256.G1)
	res.Add(a, b)
	return res.Marshal(), true, nil
}

func bn256Mul(_ *EVM, _ TronAddr, in []byte) ([]byte, bool, error) {
	p, err := curvePoint(in, 0)
	if err != nil {
		return nil, false, nil
	}
	res := new(bn256.G1)
	res.ScalarMult(p, new(big.Int).SetBytes(padded(in, 64, 32)))
	return res.Marshal(), true, nil
}

func bn256Pairing(_ *EVM, _ TronAddr, in []byte) ([]byte, bool, error) {
	if len(in)%192 != 0 {
		return nil, false, nil
	}
	var g1 []*bn256.G1
	var g2 []*bn256.G2
	for i := 0; i < len(in); i += 192 {
		p, q := new(bn256.G1), new(bn256.G2)
		if _, err := p.Unmarshal(in[i : i+64]); err != nil {
			return nil, false, nil
		}
		if _, err := q.Unmarshal(in[i+64 : i+192]); err != nil {
			return nil, false, nil
		}
		g1, g2 = append(g1, p), append(g2, q)
	}
	out := make([]byte, 32)
	if bn256.PairingCheck(g1, g2) {
		out[31] = 1
	}
	return out, true, nil
}

func p256Verify(in []byte) []byte {
	if len(in) != 160 {
		return nil
	}
	n := func(i int) *big.Int { return new(big.Int).SetBytes(in[i : i+32]) }
	if !secp256r1.Verify(in[:32], n(32), n(64), n(96), n(128)) {
		return nil
	}
	out := make([]byte, 32)
	out[31] = 1
	return out
}

func ethRipemd160(in []byte) []byte {
	h := ripemd160.New()
	h.Write(in)
	return h.Sum(make([]byte, 12, 32))
}

func blake2FEnergy(_ *EVM, in []byte) uint64 {
	if len(in) != 213 || in[212]&0xfe != 0 {
		return 0
	}
	return uint64(binary.BigEndian.Uint32(in))
}

func blake2F(_ *EVM, _ TronAddr, in []byte) ([]byte, bool, error) {
	if len(in) != 213 || in[212]&0xfe != 0 {
		// java returns a zero word, which lands in the output memory.
		return make([]byte, 32), false, nil
	}
	var h [8]uint64
	var m [16]uint64
	for i := range h {
		h[i] = binary.LittleEndian.Uint64(in[4+i*8:])
	}
	for i := range m {
		m[i] = binary.LittleEndian.Uint64(in[68+i*8:])
	}
	t := [2]uint64{binary.LittleEndian.Uint64(in[196:]), binary.LittleEndian.Uint64(in[204:])}
	blake2b.F(&h, m, t, in[212] == 1, binary.BigEndian.Uint32(in))
	out := make([]byte, 64)
	for i, v := range h {
		binary.LittleEndian.PutUint64(out[i*8:], v)
	}
	return out, true, nil
}
