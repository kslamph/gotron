package p2p

import (
	"context"
	"os"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"
)

// expiredTransfer signs a transfer that no node can ever execute: it expired an
// hour ago and its owner is a fresh, unfunded key. java-tron only logs an
// expired transaction (TransactionExpirationException), without disconnecting.
func expiredTransfer(t *testing.T) *core.Transaction {
	t.Helper()
	key, err := crypto.GeneratePrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	to, err := crypto.GeneratePrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	param, err := anypb.New(&core.TransferContract{
		OwnerAddress: key.Address().Bytes(), ToAddress: to.Address().Bytes(), Amount: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-time.Hour).UnixMilli()
	tx := &core.Transaction{RawData: &core.TransactionRaw{
		Timestamp: past - 60_000, Expiration: past,
		Contract: []*core.Transaction_Contract{{Type: core.Transaction_Contract_TransferContract, Parameter: param}},
	}}
	raw, err := proto.Marshal(tx.RawData)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := crypto.Sign(crypto.SHA256(raw), key)
	if err != nil {
		t.Fatal(err)
	}
	tx.Signature = [][]byte{sig[:]}
	return tx
}

// TestLiveBroadcast proves real peers pull what we announce. Nile only.
func TestLiveBroadcast(t *testing.T) {
	if os.Getenv("GOTRON_LIVE_P2P") != "1" {
		t.Skip("set GOTRON_LIVE_P2P=1 to dial real TRON peers")
	}
	m, err := NewManager(Config{Network: Nile(), MaxPeers: 3, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx, cancel := context.WithCancel(context.Background())
	m.AddCandidates(Nile().Seeds...)
	done := make(chan struct{})
	go func() { m.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	time.Sleep(8 * time.Second)
	peers := m.Peers()
	if len(peers) == 0 {
		t.Fatal("no peers")
	}
	n, err := m.BroadcastTransaction(expiredTransfer(t))
	t.Logf("announced to %d peers err=%v", n, err)
	time.Sleep(25 * time.Second)
	var served uint64
	for _, p := range peers {
		s := p.Stats()
		t.Logf("%s servedTx=%d alive=%t err=%v", p.Addr(), s.ServedTx, p.Err() == nil, p.Err())
		served += s.ServedTx
	}
	if served == 0 {
		t.Error("no peer pulled the announced transaction")
	}
}
