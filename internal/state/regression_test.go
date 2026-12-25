package state

import (
	"errors"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/tvm"
)

// Regression: pebble deleted-account sweep must remove every slot, not just
// slot 0, so re-creation at the same address starts with clean storage.
func TestPebbleDeleteSweepAllSlots(t *testing.T) {
	dir := t.TempDir()
	c := addr(0x90)
	s, err := NewPebble(dir, Options{BlockTimestampMs: ts0})
	if err != nil {
		t.Fatal(err)
	}
	s.CreateAccount(c)
	s.CreateContract(c, tvm.ContractMeta{Origin: c})
	for _, n := range []byte{0, 5, 9} {
		s.SetState(c, hashWord(n), hashWord(n+100))
	}
	if err := s.CommitBlock(1); err != nil {
		t.Fatal(err)
	}
	s.DeleteAccount(c)
	if err := s.CommitBlock(2); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := NewPebble(dir, Options{BlockTimestampMs: ts0})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.Exist(c) {
		t.Fatal("deleted account must stay deleted after reopen")
	}
	s2.CreateContract(c, tvm.ContractMeta{Origin: c})
	for _, n := range []byte{0, 5, 9} {
		if _, exists := s2.GetState(c, hashWord(n)); exists {
			t.Fatalf("slot %d resurrected after delete+recreate", n)
		}
	}
}

// Regression: SelfDestruct with a beneficiary whose remote fetch fails must
// return an error (sticky), never panic.
func TestSelfDestructBeneficiaryFetchFailure(t *testing.T) {
	native, storage := baseMock()
	contract := addr(0xcc)
	f := newMockFetcher(t, native, storage)
	s := NewFork(f, Options{})
	// Materialise the contract account+record first.
	if !s.IsContract(contract) || !s.Exist(contract) {
		t.Fatal("setup: remote contract not loaded")
	}
	s.AddBalance(contract, 1_000_000)
	// Now all account fetches fail; beneficiary is cold.
	native.mu.Lock()
	native.accountErr = errors.New("mock account down")
	native.mu.Unlock()
	bene := addr(0x91)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = s.SelfDestruct(contract, bene)
	}()
	<-done // completing at all proves no panic in this goroutine; a panic in the goroutine would crash the test binary
	if s.Error() == nil || !strings.Contains(s.Error().Error(), "mock account down") {
		t.Fatalf("sticky = %v, want mock account down", s.Error())
	}
}
