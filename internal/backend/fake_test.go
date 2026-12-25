package backend

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
)

type nopAdmin struct{ AdminBackend }

func TestFakeBackend(t *testing.T) {
	ctx := context.Background()
	f := NewFakeBackend(ModeDevNet)
	defer f.Events().Close()
	if _, ok := f.Admin(); ok {
		t.Fatal("admin without control")
	}
	f.AdminControl = nopAdmin{}
	if _, ok := f.Admin(); !ok {
		t.Fatal("admin missing")
	}
	sub, err := f.SubscribePendingTxs(ctx, eventbus.PendingTxFilter{})
	if err != nil {
		t.Fatal(err)
	}
	tx, id, err := f.CreateTransaction(ctx, core.Transaction_Contract_TransferContract, &core.TransferContract{Amount: 1}, BuildTxOpts{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := f.BroadcastTransaction(ctx, tx)
	if err != nil || !r.Accepted || (<-sub.C()).TxID != id {
		t.Fatal(r, err)
	}
	if r, _ = f.BroadcastTransaction(ctx, tx); !errors.Is(r.Err(), ErrDupTransaction) {
		t.Fatal(r)
	}
	f.Accounts[testAddr] = &core.Account{Balance: 1}
	a, err := f.GetAccount(ctx, testAddr, false)
	if err != nil {
		t.Fatal(err)
	}
	a.Balance = 99
	if f.Accounts[testAddr].Balance != 1 {
		t.Fatal("seeded data was mutated through a result")
	}
	boom := errors.New("boom")
	f.Fail["GetAccount"] = boom
	if _, err := f.GetAccount(ctx, testAddr, false); err != boom {
		t.Fatal(err)
	}
	if len(f.Broadcasts()) != 1 || len(f.Calls()) == 0 {
		t.Fatal(f.Broadcasts(), f.Calls())
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for _, call := range reads(ctx, f) {
				_ = call()
			}
			_, _ = f.BroadcastTransaction(ctx, tx)
			f.Update(func() { f.SolidHeight = 0 })
		})
	}
	wg.Wait()
}
