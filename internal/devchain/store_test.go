package devchain

import (
	"errors"
	"testing"

	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pkg/tron"
)

func openStored(t *testing.T, dir string) *Chain {
	t.Helper()
	db, err := state.NewPebble(dir, state.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	c, err := NewDevnet(Config{State: db})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestFailedCommitStopsChain(t *testing.T) {
	dir := t.TempDir()
	c := openStored(t, dir)
	addr := tron.Address{0: tron.AddressPrefix, 1: 1}
	if err := c.SetAccountBalance(addr, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Mine(2, 0); err != nil {
		t.Fatal(err)
	}
	height, id := c.Head()
	if err := c.Revert(c.Snapshot()); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("revert of a persistent chain: %v", err)
	}

	if err := c.State().Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Mine(1, 0); !errors.Is(err, state.ErrClosed) {
		t.Fatalf("mine: %v", err)
	}
	if h, got := c.Head(); h != height || got != id {
		t.Fatalf("head moved to %d", h)
	}
	_, mineErr := c.Mine(1, 0)
	_, timeErr := c.TryIncreaseTime(1)
	for _, err := range []error{mineErr, timeErr, c.SetAccountBalance(addr, 9), c.SetChainParameter("k", 1)} {
		if !errors.Is(err, ErrNotPersisted) {
			t.Fatalf("write after failed commit: %v", err)
		}
	}

	again := openStored(t, dir)
	if h, got := again.Head(); h != height || got != id {
		t.Fatalf("reopened head %d, want %d", h, height)
	}
	if got := again.State().GetBalance(state.TronAddr(addr)); got != 5 {
		t.Fatalf("balance %d", got)
	}
}
