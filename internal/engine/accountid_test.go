package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

func TestAccountIDFollowsSnapshotRevert(t *testing.T) {
	d := newDev(t, DevConfig{})
	id := []byte("Alice-Id-1")
	snap, err := d.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_SetAccountIdContract,
		&core.SetAccountIdContract{OwnerAddress: alice.Address().Bytes(), AccountId: id}, backend.BuildTxOpts{}), alice))
	if a, err := d.GetAccountByID(ctx, []byte("ALICE-ID-1"), false); err != nil || string(a.AccountId) != "Alice-Id-1" {
		t.Fatal(a, err)
	}
	if err := d.Revert(ctx, snap); err != nil {
		t.Fatal(err)
	}
	if a, err := d.GetAccountByID(ctx, id, false); !errors.Is(err, backend.ErrNotFound) {
		t.Fatal(a, err)
	}
}

type headOnly struct{ forkfetch.NativeUpstream }

func (headOnly) NowBlock(context.Context) (*forkfetch.BlockHeader, error) {
	return &forkfetch.BlockHeader{Number: 10, ID: forkfetch.Hash{7: 10}, Timestamp: 2_000_000}, nil
}

func (headOnly) BlockByNum(_ context.Context, n uint64) (*forkfetch.BlockHeader, error) {
	return &forkfetch.BlockHeader{Number: n, ID: forkfetch.Hash{7: byte(n), 8: 1}, Timestamp: 1_000_000 + int64(n)}, nil
}

func (headOnly) ChainParameters(context.Context) (forkfetch.ChainParameters, error) {
	return forkfetch.ChainParameters{}, nil
}

func (headOnly) Account(context.Context, forkfetch.Address) (*forkfetch.Account, error) {
	return nil, forkfetch.ErrNotFound
}

func TestForkUnknownAccountIDIsRejected(t *testing.T) {
	fetcher, err := forkfetch.New(context.Background(), forkfetch.Config{Native: headOnly{}})
	if err != nil {
		t.Fatal(err)
	}
	d := newDev(t, DevConfig{Fetcher: fetcher, Premine: map[tron.Address]tron.SUN{}})
	if a, err := d.GetAccountByID(ctx, []byte("unknown-id"), false); !errors.Is(err, backend.ErrRejected) {
		t.Fatal(a, err)
	}
}
