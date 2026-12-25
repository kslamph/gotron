package state

import (
	"testing"

	"github.com/kslamph/gotron/pb/core"
)

func TestAccountIDIndex(t *testing.T) {
	dir := t.TempDir()
	owner := addr(0x92)
	open := func() *StateDB {
		t.Helper()
		s, err := NewPebble(dir, Options{BlockTimestampMs: ts0})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	holds := func(s *StateDB, id string, want bool) {
		t.Helper()
		got, ok := s.AccountByID([]byte(id))
		if ok != want || want && got != owner {
			t.Fatalf("AccountByID(%q) = %x %v, want %v", id, got, ok, want)
		}
		if err := s.Error(); err != nil {
			t.Fatal(err)
		}
	}
	set := func(s *StateDB) {
		t.Helper()
		if err := s.SetAccountID(owner, []byte("Some-Id-1")); err != nil {
			t.Fatal(err)
		}
	}
	s := open()
	funded(t, s, owner, 1)

	snap := s.Snapshot()
	set(s)
	holds(s, "some-ID-1", true)
	s.RevertToSnapshot(snap)
	holds(s, "some-id-1", false)

	cp := s.AdminSnapshot()
	set(s)
	s.AdminRevert(cp)
	holds(s, "some-id-1", false)

	set(s)
	cp = s.AdminSnapshot()
	s.AdminRevert(cp)
	holds(s, "some-id-1", true)

	acc := s.ExportAccountProto(owner)
	acc.FrozenSupply = []*core.Account_Frozen{{FrozenBalance: 5, ExpireTime: 9}}
	if err := s.ImportAccountProto(acc); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitBlock(1); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	defer s.Close()
	holds(s, "SOME-ID-1", true)
	got := s.ExportAccountProto(owner)
	if string(got.AccountId) != "Some-Id-1" || len(got.FrozenSupply) != 1 || got.FrozenSupply[0].ExpireTime != 9 {
		t.Fatalf("reopened account %v", got)
	}
}

func TestForkImportsIssuerFields(t *testing.T) {
	native, storage := baseMock()
	owner := addr(0xaa)
	native.accounts[faAddr(owner)].Raw = []byte(`{"asset_issued_name":"476f6c64","asset_issued_ID":"1000001",` +
		`"frozen_supply":[{"frozen_balance":5,"expire_time":9}]}`)
	s := NewFork(newMockFetcher(t, native, storage), Options{})
	got := s.ExportAccountProto(owner)
	if got == nil {
		t.Fatal(s.Error())
	}
	if string(got.AssetIssuedName) != "Gold" || string(got.AssetIssued_ID) != "1000001" ||
		len(got.FrozenSupply) != 1 || got.FrozenSupply[0].FrozenBalance != 5 {
		t.Fatalf("issuer fields %v", got)
	}
}
