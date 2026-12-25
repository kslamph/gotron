package gotron

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

var (
	aliceKey = testKey(0x11)
	bobKey   = testKey(0x22)
)

func testKey(b byte) *crypto.PrivateKey {
	k, err := crypto.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
	if err != nil {
		panic(err)
	}
	return k
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func startNode(t *testing.T, cfg Config, opts ...Option) *Node {
	t.Helper()
	n, err := New(cfg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Start(testContext(t)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := n.Stop(context.Background()); err != nil {
			t.Errorf("stop: %v", err)
		}
	})
	return n
}

func signTx(t *testing.T, tx *core.Transaction, key *crypto.PrivateKey) *core.Transaction {
	t.Helper()
	raw := must(proto.Marshal(tx.RawData))
	sig, err := crypto.Sign(crypto.SHA256(raw), key)
	if err != nil {
		t.Fatal(err)
	}
	tx.Signature = [][]byte{sig[:]}
	return tx
}

// send builds, signs and broadcasts a contract, and requires acceptance.
func send(t *testing.T, n *Node, key *crypto.PrivateKey, ct core.Transaction_Contract_ContractType, msg proto.Message, feeLimit int64) TxID {
	t.Helper()
	ctx := testContext(t)
	tx, id, err := n.CreateTransaction(ctx, ct, msg, TxOptions{FeeLimit: feeLimit})
	if err != nil {
		t.Fatal(err)
	}
	r, err := n.Broadcast(ctx, signTx(t, tx, key))
	if err != nil {
		t.Fatal(err)
	}
	if !r.Accepted || r.TxID != id {
		t.Fatalf("%s rejected: %s %s", ct, r.Code, r.Message)
	}
	return id
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatal("subscription closed")
		}
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("no event")
	}
	panic("unreachable")
}

func selector(sig string, args ...[]byte) []byte {
	h := tvm.Keccak256([]byte(sig))
	out := append([]byte{}, h[:4]...)
	for _, a := range args {
		out = append(out, a...)
	}
	return out
}

func wordAddr(a tron.Address) []byte {
	out := make([]byte, 32)
	evm := a.EVM()
	copy(out[12:], evm[:])
	return out
}

func wordUint(n uint64) []byte {
	out := make([]byte, 32)
	binary.BigEndian.PutUint64(out[24:], n)
	return out
}

// tokenCode is a TRC-20 whose constructor takes the supply.
func tokenCode(t *testing.T, supply uint64) []byte {
	t.Helper()
	raw, err := os.ReadFile("../../internal/tvm/testdata/token.hex")
	if err != nil {
		t.Fatal(err)
	}
	code := must(hex.DecodeString(strings.TrimSpace(string(raw))))
	return append(code, wordUint(supply)...)
}

// tvmSlot is the storage slot of mapping[who] declared at position i.
func tvmSlot(who tron.Address, i byte) [32]byte {
	return tvm.Keccak256(append(wordAddr(who), wordUint(uint64(i))...))
}
