package state

import (
	"testing"

	"github.com/kslamph/gotron/internal/tvm"
)

func TestForkClearABI(t *testing.T) {
	native, storage := baseMock()
	contract := addr(0xcc)
	native.contracts[faAddr(contract)].ABI = []byte(`{"entrys":[{"name":"f","type":"Function"}]}`)
	s := NewFork(newMockFetcher(t, native, storage), Options{})
	if len(s.ContractABIRaw(contract)) == 0 {
		t.Fatal("remote ABI missing")
	}
	snap := s.Snapshot()
	if err := s.ClearABI(contract); err != nil {
		t.Fatal(err)
	}
	if !s.ABICleared(contract) || len(s.ContractABIRaw(contract)) != 0 {
		t.Fatal("ABI not cleared")
	}
	s.RevertToSnapshot(snap)
	if s.ABICleared(contract) || len(s.ContractABIRaw(contract)) == 0 {
		t.Fatal("revert did not restore the ABI")
	}
	if err := s.ClearABI(addr(0xdd)); err == nil {
		t.Fatal("cleared a missing contract")
	}
}

func TestClearABIPebble(t *testing.T) {
	dir := t.TempDir()
	owner, contract := addr(0x92), addr(0x93)
	var s *StateDB
	reopen := func() {
		t.Helper()
		if s != nil {
			if err := s.CommitBlock(1); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		}
		var err error
		if s, err = NewPebble(dir, Options{BlockTimestampMs: ts0}); err != nil {
			t.Fatal(err)
		}
	}
	reopen()
	funded(t, s, owner, 1_000_000)
	s.CreateContract(contract, tvm.ContractMeta{Origin: owner})
	if _, err := s.mutateContract(contract, false, func(r *contractRecord) error {
		r.ABIRaw = []byte(`{"entrys":[]}`)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	reopen()
	if s.ABICleared(contract) || len(s.ContractABIRaw(contract)) == 0 {
		t.Fatal("ABI not persisted")
	}
	if err := s.ClearABI(contract); err != nil {
		t.Fatal(err)
	}
	reopen()
	defer s.Close()
	if !s.ABICleared(contract) || len(s.ContractABIRaw(contract)) != 0 {
		t.Fatal("clear not persisted")
	}
}
