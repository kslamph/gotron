package tvm

// The shielded precompiles driven through the TVM with the real
// tron-zksnark-backed verifier, on inputs from the same golden vectors
// as internal/zksnark's testdata (see that directory).

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/zksnark"
)

type zkVectorEntry struct {
	Name       string `json:"name"`
	Precompile string `json:"precompile"`
	Input      string `json:"input"`
	OK         bool   `json:"ok"`
	Output     string `json:"output"`
}

func loadZkVectors(t testing.TB) []zkVectorEntry {
	t.Helper()
	f, err := os.Open("../zksnark/testdata/vectors.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(gz)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Entries []zkVectorEntry `json:"entries"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc.Entries
}

func zkHex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.TrimPrefix(s, "0x"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

var zkPrecompiles = map[string]struct {
	addr uint64
	cost uint64
}{
	"mint":     {0x1000001, 150000},
	"transfer": {0x1000002, 200000},
	"burn":     {0x1000003, 150000},
	"merkle":   {0x1000004, 500},
}

func isOneWord(b []byte) bool {
	if len(b) != 32 || b[31] != 1 {
		return false
	}
	for _, c := range b[:31] {
		if c != 0 {
			return false
		}
	}
	return true
}

func isZeroWord(b []byte) bool {
	return len(b) == 32 && bytes.Equal(b, make([]byte, 32))
}

// zkAccepted reports whether a vector's output is a proof success.
func zkAccepted(e zkVectorEntry, out []byte) bool {
	switch e.Precompile {
	case "mint", "transfer":
		return e.OK && len(out) > 32 && isOneWord(out[:32])
	case "burn":
		return e.OK && isOneWord(out)
	case "merkle":
		return e.OK
	}
	return false
}

// zkRejected reports whether a vector is a proof (or call) failure.
func zkRejected(e zkVectorEntry, in, out []byte) bool {
	switch e.Precompile {
	case "mint", "transfer", "burn":
		return e.OK && isZeroWord(out)
	case "merkle":
		return !e.OK && len(in) >= 96
	}
	return false
}

// zkContractCall stores in at memory 0, STATICCALLs the precompile,
// stores the success flag at 0 and the return data at 32, and returns
// flag || returndata.
func zkContractCall(e *env, addr uint64, in []byte, retSize int) Result {
	var code []byte
	memEnd := 0
	for off := 0; off < len(in); off += 32 {
		var chunk Hash
		copy(chunk[:], in[off:])
		code = append(code, asm(chunk, n(off), MSTORE)...)
		memEnd = off + 32
	}
	code = append(code, asm(
		n(retSize), n(memEnd), n(len(in)), n(0), n(addr), n(5_000_000), STATICCALL,
		n(0), MSTORE,
		RETURNDATASIZE, n(0), n(32), RETURNDATACOPY,
		RETURNDATASIZE, n(32), ADD, n(0), RETURN,
	)...)
	return e.run(code)
}

func TestZkSnarkPrecompilesThroughTVM(t *testing.T) {
	entries := loadZkVectors(t)
	e := newEnv(t)
	e.cfg.ZkSnark = zksnark.DefaultVerifier()

	// One accepted and one rejected vector per precompile.
	picked := map[string]map[string]zkVectorEntry{}
	for _, entry := range entries {
		in, out := zkHex(t, entry.Input), zkHex(t, entry.Output)
		for kind, match := range map[string]bool{
			"valid":   zkAccepted(entry, out),
			"invalid": zkRejected(entry, in, out),
		} {
			if !match {
				continue
			}
			byKind := picked[entry.Precompile]
			if byKind == nil {
				byKind = map[string]zkVectorEntry{}
				picked[entry.Precompile] = byKind
			}
			if _, seen := byKind[kind]; !seen {
				byKind[kind] = entry
			}
		}
	}
	for name, pc := range zkPrecompiles {
		for _, kind := range []string{"valid", "invalid"} {
			entry, found := picked[name][kind]
			if !found {
				t.Fatalf("%s: no %s vector", name, kind)
			}
			if name == "merkle" && kind == "invalid" {
				in := zkHex(t, entry.Input)
				if level := binary.BigEndian.Uint64(in[24:32]); level != 63 {
					t.Fatalf("merkle invalid vector is level %d (%s), want the level-63 entry", level, entry.Name)
				}
			}
			t.Run(name+"/"+kind+"/"+entry.Name, func(t *testing.T) {
				in, want := zkHex(t, entry.Input), zkHex(t, entry.Output)

				energy, out, ok, err := invoke(e, pc.addr, in)
				eq(t, "invoke err", err, nil)
				eq(t, "invoke ok", ok, entry.OK)
				eq(t, "energy", energy, pc.cost)
				if !bytes.Equal(out, want) {
					t.Fatalf("invoke output = %x, want %x", out, want)
				}

				retSize := len(want)
				if !entry.OK {
					retSize = 0
				}
				res := zkContractCall(e, pc.addr, in, retSize)
				if res.Err != nil {
					t.Fatalf("contract call failed: %v", res.Err)
				}
				flag := make([]byte, 32)
				if entry.OK {
					flag[31] = 1
				}
				got := append(flag, want...)
				if !entry.OK {
					got = flag
				}
				if !bytes.Equal(res.ReturnData, got) {
					t.Errorf("contract return = %x, want %x", res.ReturnData, got)
				}
				if res.EnergyUsed < pc.cost {
					t.Errorf("contract energy = %d, want at least the precompile cost %d", res.EnergyUsed, pc.cost)
				}
			})
		}
	}
}

func TestZkSnarkMerkleLevel63Fails(t *testing.T) {
	e := newEnv(t)
	e.cfg.ZkSnark = zksnark.DefaultVerifier()

	in := make([]byte, 96)
	binary.BigEndian.PutUint64(in[24:32], 63)
	energy, out, ok, err := invoke(e, 0x1000004, in)
	eq(t, "err", err, nil)
	eq(t, "ok", ok, false)
	eq(t, "energy", energy, uint64(500))
	if len(out) != 0 {
		t.Errorf("output = %x, want empty", out)
	}

	res := zkContractCall(e, 0x1000004, in, 0)
	if res.Err != nil {
		t.Fatalf("contract call failed: %v", res.Err)
	}
	if !bytes.Equal(res.ReturnData, make([]byte, 32)) {
		t.Errorf("contract return = %x, want a zero flag word", res.ReturnData)
	}
}
