package zksnark

// Golden precompile vectors in testdata/vectors.json.gz, copied from
// github.com/kslamph/tron-zksnark's testdata/{java-tron,edge-cases,nile}.json
// and trimmed to name, precompile, input, ok and output (see the file's
// origin field). Every entry runs through the real DefaultVerifier.

import (
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
)

type vectorEntry struct {
	Name       string `json:"name"`
	Precompile string `json:"precompile"`
	Input      string `json:"input"`
	OK         bool   `json:"ok"`
	Output     string `json:"output"`
}

func loadVectors(t testing.TB) []vectorEntry {
	t.Helper()
	f, err := os.Open("testdata/vectors.json.gz")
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
		Origin  string        `json:"origin"`
		Entries []vectorEntry `json:"entries"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Origin == "" {
		t.Fatal("vectors file has no origin")
	}
	return doc.Entries
}

func decodeHex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.TrimPrefix(s, "0x"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func runPrecompile(v *Verifier, name string, in []byte) ([]byte, bool) {
	switch name {
	case "mint":
		return v.VerifyMintProof(in)
	case "transfer":
		return v.VerifyTransferProof(in)
	case "burn":
		return v.VerifyBurnProof(in)
	case "merkle":
		return v.MerkleHash(in)
	default:
		return nil, false
	}
}

func TestDefaultVerifierGoldenVectors(t *testing.T) {
	entries := loadVectors(t)
	v := DefaultVerifier()
	if !v.Enabled() {
		t.Fatal("DefaultVerifier is not enabled")
	}
	// No entry may be skipped: the source counts are part of the check.
	want := map[string]int{
		"java-tron/merkle/": 15,
		"java-tron/tx/":     7,
		"edge-cases/":       81,
		"nile/tx/":          29,
	}
	got := map[string]int{}
	for _, e := range entries {
		for prefix := range want {
			if strings.HasPrefix(e.Name, prefix) {
				got[prefix]++
			}
		}
	}
	for prefix, n := range want {
		if got[prefix] != n {
			t.Fatalf("%s has %d entries, want %d", prefix, got[prefix], n)
		}
	}
	if len(entries) != 132 {
		t.Fatalf("vectors have %d entries, want 132", len(entries))
	}
	for _, e := range entries {
		t.Run(e.Name, func(t *testing.T) {
			out, ok := runPrecompile(v, e.Precompile, decodeHex(t, e.Input))
			if ok != e.OK {
				t.Fatalf("ok = %v, want %v (output %x)", ok, e.OK, out)
			}
			if want := decodeHex(t, e.Output); !bytes.Equal(out, want) {
				t.Errorf("output = %x, want %x", out, want)
			}
		})
	}
}

func TestDefaultVerifierSharedAndConcurrent(t *testing.T) {
	if DefaultVerifier() != DefaultVerifier() {
		t.Fatal("DefaultVerifier must return the one shared instance")
	}
	// One valid input per precompile, run concurrently on the shared
	// verifier (also races the first lazy ladder computation).
	entries := loadVectors(t)
	v := DefaultVerifier()
	inputs := map[string][]byte{}
	var names []string
	for _, e := range entries {
		if _, seen := inputs[e.Precompile]; seen || !e.OK {
			continue
		}
		// Proof failures also return ok=true, so only take entries
		// whose output is a success: ONE-prefixed for mint/transfer,
		// ONE word for burn, a hash for merkle.
		switch e.Precompile {
		case "mint", "transfer":
			out := decodeHex(t, e.Output)
			if len(out) <= 32 || out[31] != 1 {
				continue
			}
		case "burn":
			if decodeHex(t, e.Output)[31] != 1 {
				continue
			}
		}
		inputs[e.Precompile] = decodeHex(t, e.Input)
		names = append(names, e.Precompile)
	}
	if len(inputs) != 4 {
		t.Fatalf("found valid inputs for %v, want all four precompiles", names)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, name := range names {
				for j := 0; j < 3; j++ {
					if _, ok := runPrecompile(v, name, inputs[name]); !ok {
						t.Errorf("%s: ok=false under concurrency", name)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
}
