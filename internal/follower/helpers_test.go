package follower

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/kslamph/gotron/pb/core"
	gcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

// keyFromUint returns a deterministic private key whose scalar is n
// (n must be > 0). Distinct n give distinct keys/addresses.
func keyFromUint(n uint64) *gcrypto.PrivateKey {
	var b [32]byte
	binary.BigEndian.PutUint64(b[24:], n)
	k, err := gcrypto.PrivateKeyFromBytes(b[:])
	if err != nil {
		panic(err)
	}
	return k
}

func makeRawTx(owner, to tron.Address, amount, ts int64) *core.TransactionRaw {
	any, err := anypb.New(&core.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       amount,
	})
	if err != nil {
		panic(err)
	}
	return &core.TransactionRaw{
		Timestamp:  ts,
		Expiration: ts + 60_000,
		Contract: []*core.Transaction_Contract{
			{Type: core.Transaction_Contract_TransferContract, Parameter: any},
		},
	}
}

// signTx returns a transaction signed by priv (65-byte signature), with
// extra trailing signature bytes appended when padTo > 65.
func signTx(t *testing.T, priv *gcrypto.PrivateKey, raw *core.TransactionRaw, padTo int) *core.Transaction {
	t.Helper()
	rb, err := proto.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	h := tron.Hash(sha256.Sum256(rb))
	sig, err := gcrypto.Sign(h, priv)
	if err != nil {
		t.Fatal(err)
	}
	s := make([]byte, 65)
	copy(s, sig[:])
	for len(s) < padTo {
		s = append(s, 0xEE)
	}
	return &core.Transaction{RawData: raw, Signature: [][]byte{s}}
}

func txIDOf(t *testing.T, tx *core.Transaction) tron.TxID {
	t.Helper()
	rb, err := proto.Marshal(tx.GetRawData())
	if err != nil {
		t.Fatal(err)
	}
	return tron.TxID(sha256.Sum256(rb))
}

// witnessKey bundles a witness account address with its signing key.
type witnessKey struct {
	addr tron.Address
	priv *gcrypto.PrivateKey
}

func makeWitnesses(seeds ...uint64) []witnessKey {
	out := make([]witnessKey, len(seeds))
	for i, s := range seeds {
		k := keyFromUint(s)
		out[i] = witnessKey{addr: k.Address(), priv: k}
	}
	return out
}

// makeBlock builds and witness-signs a block. signerPriv/signAddr may
// differ from witnessAddr to model delegated permission keys.
// sigPad appends trailing bytes to the witness signature.
func makeBlock(t *testing.T, height int64, parent tron.BlockID, witnessAddr tron.Address,
	signerPriv *gcrypto.PrivateKey, txs []*core.Transaction, sigPad int) *core.Block {
	t.Helper()
	raw := &core.BlockHeaderRaw{
		Timestamp:      1_700_000_000_000 + height*3000,
		Number:         height,
		ParentHash:     parent.Bytes(),
		WitnessAddress: witnessAddr.Bytes(),
		Version:        1,
	}
	root, err := TxTrieRoot(txs)
	if err != nil {
		t.Fatal(err)
	}
	raw.TxTrieRoot = root.Bytes()
	rb, err := proto.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	h := tron.Hash(sha256.Sum256(rb))
	sigBytes := []byte{}
	if signerPriv != nil {
		sig, err := gcrypto.Sign(h, signerPriv)
		if err != nil {
			t.Fatal(err)
		}
		sigBytes = append(sigBytes, sig[:]...)
		for len(sigBytes) < 65+sigPad {
			sigBytes = append(sigBytes, 0xAB)
		}
	}
	return &core.Block{
		Transactions: txs,
		BlockHeader:  &core.BlockHeader{RawData: raw, WitnessSignature: sigBytes},
	}
}

func blockIDOf(t *testing.T, b *core.Block) tron.BlockID {
	t.Helper()
	id, err := ComputeBlockID(b)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
