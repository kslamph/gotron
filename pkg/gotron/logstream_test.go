package gotron

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"

	"google.golang.org/protobuf/proto"
)

// logUpstream answers every receipt request with one log per transaction.
type logUpstream struct {
	*trustUpstream
	receipts map[int64]*api.TransactionInfoList
}

func (u *logUpstream) GetTransactionInfoByBlockNum(_ context.Context, m *api.NumberMessage) (*api.TransactionInfoList, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if l, ok := u.receipts[m.Num]; ok {
		return l, nil
	}
	return &api.TransactionInfoList{}, nil
}

// A follower's SDK subscription gets the logs of a followed block, also when
// made before Start, and ends with the node.
func TestFollowerLogStream(t *testing.T) {
	up := &logUpstream{newTrustUpstream(), map[int64]*api.TransactionInfoList{}}
	net0 := &fakeTransport{}
	n := must(New(followerConfig(), WithP2PTransport(net0), WithFallbackConns(fallbackConn(t, up), nil)))
	sub := must(n.SubscribeLogs(context.Background(), LogFilter{}))
	if err := n.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	b, _ := blockBy(t, 100, BlockID{1}, aliceKey.Address(), aliceKey)
	tx := &core.Transaction{RawData: &core.TransactionRaw{Contract: []*core.Transaction_Contract{
		{Type: core.Transaction_Contract_TriggerSmartContract}}}}
	b.Transactions = []*core.Transaction{tx}
	root := must(follower.TxTrieRoot(b.Transactions))
	b.BlockHeader.RawData.TxTrieRoot = root[:]
	sig := must(crypto.Sign(crypto.SHA256(must(proto.Marshal(b.BlockHeader.RawData))), aliceKey))
	b.BlockHeader.WitnessSignature = sig[:]
	txID := must(follower.TxIDOf(tx))
	up.set(func() {
		up.receipts[100] = &api.TransactionInfoList{TransactionInfo: []*core.TransactionInfo{{
			Id: txID[:], BlockNumber: 100,
			Log: []*core.TransactionInfo_Log{{Address: make([]byte, 20), Data: []byte{7}}},
		}}}
	})
	if err := net0.inbound.HandleBlock(b); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-sub.C():
		if ev.Height != 100 || ev.TxID != txID || ev.Removed || len(ev.Data) != 1 || ev.Data[0] != 7 {
			t.Fatalf("%+v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no log")
	}
	if err := n.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := <-sub.C(); ok || errors.Is(sub.Err(), ErrLogsInterrupted) {
		t.Fatalf("after Stop: open %v, err %v", ok, sub.Err())
	}
}
