package follower

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pb/core"
	gcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

// leafOf recomputes a java-tron Merkle leaf independently (stdlib only):
// SHA256 of the full marshaled Transaction.
func leafOf(t *testing.T, tx *core.Transaction) [32]byte {
	t.Helper()
	b, err := proto.Marshal(tx)
	if err != nil {
		t.Fatal(err)
	}
	return sha256.Sum256(b)
}

func pair(l, r [32]byte) [32]byte {
	var buf [64]byte
	copy(buf[:32], l[:])
	copy(buf[32:], r[:])
	return sha256.Sum256(buf[:])
}

func sampleTxs(t *testing.T, n int) []*core.Transaction {
	t.Helper()
	txs := make([]*core.Transaction, n)
	for i := 0; i < n; i++ {
		priv := keyFromUint(uint64(1000 + i))
		raw := makeRawTx(priv.Address(), keyFromUint(9999).Address(), int64(100+i), int64(1_700_000_000_000+i))
		txs[i] = signTx(t, priv, raw, 0)
	}
	return txs
}

// TestTxTrieRootJavaVectors pins the java-tron formula with explicitly
// written expected trees for 0, 1, 2, 3 and 5 transactions: SHA256 of
// full Transaction bytes as leaves, SHA256(l||r) parents, odd leaf
// promoted unchanged (never duplicated).
func TestTxTrieRootJavaVectors(t *testing.T) {
	txs := sampleTxs(t, 5)
	l := make([][32]byte, 5)
	for i := range txs {
		l[i] = leafOf(t, txs[i])
	}
	var zero [32]byte
	cases := []struct {
		name string
		txs  []*core.Transaction
		want [32]byte
	}{
		{"0 txs -> ZERO_HASH", nil, zero},
		{"1 tx -> leaf itself", txs[:1], l[0]},
		{"2 txs", txs[:2], pair(l[0], l[1])},
		{"3 txs odd promoted", txs[:3], pair(pair(l[0], l[1]), l[2])},
		{"5 txs odd promoted twice", txs[:5],
			pair(pair(pair(l[0], l[1]), pair(l[2], l[3])), l[4])},
	}
	for _, tc := range cases {
		got, err := TxTrieRoot(tc.txs)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got != tron.Hash(tc.want) {
			t.Errorf("%s: got %x want %x", tc.name, got[:], tc.want[:])
		}
	}
	// Explicitly reject the duplicated-odd-leaf variant for 3 txs.
	got3, _ := TxTrieRoot(txs[:3])
	dupVariant := pair(pair(l[0], l[1]), pair(l[2], l[2]))
	if got3 == tron.Hash(dupVariant) {
		t.Error("3-tx root matches duplicate-odd-leaf variant; java-tron promotes")
	}
}

// TestTxTrieRootUsesFullTxNotTxID proves leaves are SHA256(full
// Transaction bytes), not TxID = SHA256(raw_data): the two trees differ
// for a signed transaction (signature field contributes to full bytes).
func TestTxTrieRootUsesFullTxNotTxID(t *testing.T) {
	txs := sampleTxs(t, 2)
	// TxID-based tree (the wrong formula).
	var txidLeaves [][32]byte
	for _, tx := range txs {
		rb, err := proto.Marshal(tx.GetRawData())
		if err != nil {
			t.Fatal(err)
		}
		txidLeaves = append(txidLeaves, sha256.Sum256(rb))
	}
	txidRoot := pair(txidLeaves[0], txidLeaves[1])

	got, err := TxTrieRoot(txs)
	if err != nil {
		t.Fatal(err)
	}
	if got == tron.Hash(txidRoot) {
		t.Error("TxTrieRoot matches TxID-based tree; java-tron uses full Transaction bytes")
	}
	want := pair(leafOf(t, txs[0]), leafOf(t, txs[1]))
	if got != tron.Hash(want) {
		t.Errorf("got %x want full-bytes root %x", got[:], want[:])
	}
}

func TestValidateTxTrieRootAndBlockIDConsistency(t *testing.T) {
	ws := makeWitnesses(42)[0]
	txs := sampleTxs(t, 3)
	blk := makeBlock(t, 10, tron.BlockID{}, ws.addr, ws.priv, txs, 0)
	if err := ValidateTxTrieRoot(blk); err != nil {
		t.Fatalf("valid block rejected: %v", err)
	}
	id := blockIDOf(t, blk)
	if id.Height() != 10 {
		t.Errorf("BlockID height = %d, want 10", id.Height())
	}
	// Tampered root rejected.
	bad := makeBlock(t, 11, id, ws.addr, ws.priv, txs, 0)
	bad.GetBlockHeader().GetRawData().TxTrieRoot = bytes.Repeat([]byte{0x7f}, 32)
	if err := ValidateTxTrieRoot(bad); err == nil {
		t.Error("tampered txTrieRoot accepted")
	}
	// Empty transactions -> zero root.
	empty := makeBlock(t, 12, id, ws.addr, ws.priv, nil, 0)
	if err := ValidateTxTrieRoot(empty); err != nil {
		t.Errorf("empty block rejected: %v", err)
	}
	if !bytes.Equal(empty.GetBlockHeader().GetRawData().GetTxTrieRoot(), make([]byte, 32)) {
		t.Error("empty block root is not 32 zero bytes")
	}
}

// TestNormalizeSignature65to68 covers the 65..68 slicing rule:
// RecoverAddress requires exactly 65 bytes; java-tron ignores trailing.
func TestNormalizeSignature65to68(t *testing.T) {
	priv := keyFromUint(777)
	raw := makeRawTx(priv.Address(), keyFromUint(778).Address(), 5, 12345)
	rb, _ := proto.Marshal(raw)
	h := tron.Hash(sha256.Sum256(rb))
	sigArr, err := gcrypto.Sign(h, priv)
	if err != nil {
		t.Fatal(err)
	}
	sig := sigArr[:]
	for _, n := range []int{65, 66, 67, 68} {
		s := append([]byte{}, sig...)
		for len(s) < n {
			s = append(s, 0xCD)
		}
		addr, err := RecoverSigner(h, s)
		if err != nil {
			t.Errorf("len %d: %v", n, err)
			continue
		}
		if addr != priv.Address() {
			t.Errorf("len %d: recovered %s want %s", n, addr.Hex(), priv.Address().Hex())
		}
	}
	for _, n := range []int{0, 64, 69, 100} {
		s := make([]byte, n)
		copy(s, sig)
		if _, err := NormalizeSignature(s); err == nil {
			t.Errorf("len %d accepted, want rejection", n)
		}
	}
}
