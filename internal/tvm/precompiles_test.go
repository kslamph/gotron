package tvm

import (
	"bytes"
	"crypto/ecdsa"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/holiman/uint256"
)

// invoke calls a precompile directly, returning its energy and result.
func invoke(e *env, addr uint64, in []byte) (uint64, []byte, bool, error) {
	evm := e.evm()
	p := evm.precompile(uint256.NewInt(addr))
	if p == nil {
		e.t.Fatalf("no precompile %#x", addr)
	}
	out, ok, err := p.run(evm, contract, in)
	return p.energy(evm, in), out, ok, err
}

func TestStandardPrecompileVectors(t *testing.T) {
	for file, addr := range map[string]uint64{
		"ecRecover": 1, "modexp_eip7883": 5, "bn256Add": 6, "bn256ScalarMul": 7,
		"bn256Pairing": 8, "p256Verify": 0x100, "blake2F": 0x020009,
	} {
		t.Run(file, func(t *testing.T) {
			raw, err := os.ReadFile("testdata/geth/" + file + ".json")
			if err != nil {
				t.Fatal(err)
			}
			var cases []struct {
				Input, Expected, Name string
				Gas                   uint64
			}
			if err := json.Unmarshal(raw, &cases); err != nil {
				t.Fatal(err)
			}
			e := newEnv(t)
			for _, c := range cases {
				in, _ := hex.DecodeString(c.Input)
				energy, out, ok, err := invoke(e, addr, in)
				got := hex.EncodeToString(out)
				if addr == 1 && len(out) == 32 {
					// TRON returns the 21-byte address.
					eq(t, c.Name+" prefix", out[11], AddressPrefix)
					out[11] = 0
					got = hex.EncodeToString(out)
				}
				if err != nil || !ok || got != c.Expected {
					t.Errorf("%s: ok=%v err=%v output %s, want %s", c.Name, ok, err, got, c.Expected)
				}
				// TRON's ModExp follows TIP-7883 exactly.
				if addr == 5 {
					eq(t, c.Name+" energy", energy, c.Gas)
				}
			}
		})
	}
}

func TestHashPrecompiles(t *testing.T) {
	e := newEnv(t)
	for _, tc := range []struct {
		addr   uint64
		out    string
		energy uint64
	}{
		{2, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", 72},
		{4, "616263", 18},
		{0x020003, "0000000000000000000000008eb208f7e05d987a9b044a8e98c6b087f15a0bfc", 720},
	} {
		energy, out, ok, _ := invoke(e, tc.addr, []byte("abc"))
		eq(t, "ok", ok, true)
		eq(t, "output", hex.EncodeToString(out), tc.out)
		eq(t, "energy", energy, tc.energy)
	}
	// 0x03 is double SHA-256, not RIPEMD-160.
	_, out, _, _ := invoke(e, 3, []byte("abc"))
	first := sha256Sum([]byte("abc"))
	eq(t, "0x03", Hash(out), sha256Sum(first[:20]))
}

func TestPrecompileAddressIsFullWord(t *testing.T) {
	e := newEnv(t)
	// 0x41 || 0..02 is an ordinary account, not SHA-256.
	prefixed := EVMAddr{19: 2}.Tron()
	got := e.word(n(32), n(0), n(0), n(0), n(0), fullHashWord(prefixed), GAS, CALL, POP, n(0), MLOAD)
	eq(t, "output", got, Hash{})
}

func TestPrecompileThroughCall(t *testing.T) {
	e := newEnv(t)
	// STATICCALL identity on one word.
	got := e.word(n(0xbeef), n(0), MSTORE, n(32), n(32), n(32), n(0), n(4), GAS, STATICCALL, POP,
		RETURNDATASIZE, n(32), MLOAD, ADD)
	eq(t, "result", got, num(0xbeef+32))

	// Too little energy: push 0 and the forwarded energy is gone.
	res := e.run(asm(n(0), n(0), n(0), n(0), n(0), n(1), n(100), CALL, returnTop))
	eq(t, "flag", Hash(res.ReturnData), Hash{})
	if res.EnergyUsed < 140 {
		t.Errorf("energy %d", res.EnergyUsed)
	}
}

// sign returns a 65-byte r || s || v signature with v in {27, 28}.
func sign(t *testing.T, key *ecdsa.PrivateKey, hash Hash) []byte {
	t.Helper()
	sig, err := crypto.Sign(hash[:], key)
	if err != nil {
		t.Fatal(err)
	}
	sig[64] += 27
	return sig
}

func signer(t *testing.T) (*ecdsa.PrivateKey, TronAddr) {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	return key, EVMAddr(crypto.PubkeyToAddress(key.PublicKey)).Tron()
}

// sigArray is the ABI tail of a bytes[] of 65-byte signatures.
func sigArray(sigs ...[]byte) []byte {
	out := word32(uint64(len(sigs)))
	for i := range sigs {
		out = append(out, word32(uint64(32*len(sigs)+128*i))...)
	}
	for _, s := range sigs {
		out = append(out, word32(65)...)
		out = append(out, padded(s, 0, 96)...)
	}
	return out
}

func cat(parts ...[]byte) (out []byte) {
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func TestBatchValidateSign(t *testing.T) {
	e := newEnv(t)
	k1, a1 := signer(t)
	k2, _ := signer(t)
	hash := Keccak256([]byte("msg"))
	sigs := sigArray(sign(t, k1, hash), sign(t, k2, hash))
	word := addrHashWord(a1)
	in := cat(hash[:], word32(96), word32(uint64(96+len(sigs))), sigs, word32(2), word[:], word[:])

	energy, out, ok, err := invoke(e, 9, in)
	eq(t, "ok", ok && err == nil, true)
	eq(t, "result", Hash(out), Hash{0: 1}) // only the first signer matches
	eq(t, "energy", energy, 2*1500)

	// Truncated input fails the ABI check under Osaka, returns zero before it.
	_, _, ok, _ = invoke(e, 9, in[:100])
	eq(t, "osaka", ok, false)
	e.cfg.Osaka = false
	for _, bad := range [][]byte{nil, in[:100], cat(hash[:], word32(1<<40), word32(1<<40))} {
		_, out, ok, err = invoke(e, 9, bad)
		eq(t, "ok", ok && err == nil, true)
		eq(t, "zero", Hash(out), Hash{})
	}
}

func TestValidateMultiSign(t *testing.T) {
	e := newEnv(t)
	k1, a1 := signer(t)
	k2, a2 := signer(t)
	e.state.permission = &Permission{Threshold: 2, Keys: []PermissionKey{{a1, 1}, {a2, 1}}}
	data := Keccak256([]byte("payload"))
	id := binary.BigEndian.AppendUint32(nil, 2)
	hash := sha256Sum(cat(owner[:], id, data[:]))
	account := addrHashWord(owner)
	input := func(sigs ...[]byte) []byte {
		return cat(account[:], word32(2), data[:], word32(128), sigArray(sigs...))
	}

	s1, s2 := sign(t, k1, hash), sign(t, k2, hash)
	for _, tc := range []struct {
		name string
		in   []byte
		want uint64
	}{
		{"both", input(s1, s2), 1},
		{"one", input(s1), 0},
		{"repeated", input(s1, s1), 0},
	} {
		_, out, ok, err := invoke(e, 10, tc.in)
		eq(t, tc.name+" ok", ok && err == nil, true)
		eq(t, tc.name, Hash(out), num(tc.want))
	}
	_, _, _, err := invoke(e, 10, nil)
	eq(t, "osaka short input", err, nil)
	e.cfg.Osaka = false
	_, _, _, err = invoke(e, 10, nil)
	wantErr(t, err, ErrPrecompile)
}

func TestQueryPrecompiles(t *testing.T) {
	e := newEnv(t)
	a, b := addrHashWord(owner), addrHashWord(other)
	two := cat(a[:], word32(1))
	for addr, tc := range map[uint64]struct {
		in   []byte
		want []int64
	}{
		0x1000005: {nil, []int64{101}},
		0x1000006: {a[:], []int64{1}},
		0x1000007: {cat(a[:], b[:]), []int64{102}},
		0x1000008: {a[:], []int64{103}},
		0x1000009: {a[:], []int64{104}},
		0x100000a: {a[:], []int64{105}},
		0x100000b: {word32(3), []int64{30}},
		0x100000c: {a[:], []int64{106}},
		0x100000d: {two, []int64{107}},
		0x100000e: {cat(a[:], word32(7)), []int64{7000}},
		0x100000f: {two, []int64{108}},
		0x1000010: {cat(a[:], b[:], word32(1)), []int64{109}},
		0x1000011: {cat(a[:], word32(1), word32(1)), []int64{1, 2, 3}},
		0x1000012: {two, []int64{4, 5}},
		0x1000013: {two, []int64{110}},
		0x1000014: {two, []int64{111}},
		0x1000015: {two, []int64{112}},
	} {
		_, out, ok, err := invoke(e, addr, tc.in)
		if !ok || err != nil || string(out) != string(words(tc.want...)) {
			t.Errorf("%#x: ok=%v err=%v out=%x", addr, ok, err, out)
		}
	}
}

type fakeZk struct{}

func (fakeZk) VerifyMintProof(in []byte) ([]byte, bool)     { return word32(1), true }
func (fakeZk) VerifyTransferProof(in []byte) ([]byte, bool) { return word32(2), true }
func (fakeZk) VerifyBurnProof(in []byte) ([]byte, bool)     { return word32(3), true }
func (fakeZk) MerkleHash(in []byte) ([]byte, bool)          { return word32(4), len(in) > 0 }

func TestZkSnarkHook(t *testing.T) {
	e := newEnv(t)
	_, _, ok, _ := invoke(e, 0x1000001, nil)
	eq(t, "no verifier", ok, false)

	e.cfg.ZkSnark = fakeZk{}
	for addr, energy := range map[uint64]uint64{0x1000001: 150000, 0x1000002: 200000, 0x1000003: 150000, 0x1000004: 500} {
		got, out, ok, _ := invoke(e, addr, []byte{1})
		eq(t, "ok", ok, true)
		eq(t, "output", Hash(out), num(addr-0x1000000))
		eq(t, "energy", got, energy)
	}
}

// The output window is capped at outSize, and a failed precompile still
// writes whatever java's out.getRight() holds.
func TestPrecompileOutputMemory(t *testing.T) {
	ones := Hash(bytes.Repeat([]byte{0xff}, 32))
	half := ones
	clear(half[:16])
	for _, tc := range []struct {
		name       string
		addr, size n
		want       Hash
	}{
		{"truncated", 4, 16, half},
		{"zero outSize", 4, 0, ones},
		{"blake2f failure", 0x020009, 32, Hash{}},
		{"silent failure", 8, 32, ones},
	} {
		e := newEnv(t)
		// Input is one zero word at 0x20; output is pre-filled at 0.
		got := e.word(ones, n(0), MSTORE,
			tc.size, n(0), n(32), n(32), tc.addr, n(forwarded), STATICCALL, POP, n(0), MLOAD)
		eq(t, tc.name, got, tc.want)
	}
}
