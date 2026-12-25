package state

import (
	"testing"

	"github.com/kslamph/gotron/internal/tvm"
)

func lockEnv(t *testing.T, s *StateDB) (owner, recv TronAddr) {
	t.Helper()
	owner, recv = addr(0x90), addr(0x91)
	funded(t, s, owner, 100_000_000)
	funded(t, s, recv, 1_000_000)
	for _, res := range []tvm.ResourceType{tvm.ResourceBandwidth, tvm.ResourceEnergy} {
		if err := s.FreezeBalanceV2(owner, 20_000_000, res); err != nil {
			t.Fatal(err)
		}
	}
	return owner, recv
}

func TestDelegationLockExpiryAndRevert(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	owner, recv := lockEnv(t, s)
	const bw, en = tvm.ResourceBandwidth, tvm.ResourceEnergy
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.DelegateResourceWithLock(owner, recv, 2_000_000, bw, 0))
	must(s.DelegateResourceWithLock(owner, recv, 3_000_000, bw, ts0+1000))
	must(s.DelegateResourceWithLock(owner, recv, 4_000_000, en, ts0+9000))
	// An unlocked top-up leaves the lock expiry alone.
	must(s.DelegateResource(owner, recv, 1_000_000, bw))
	unlocked, locked, ok := s.DelegationV2Records(owner, recv)
	if !ok || unlocked != (DelegationAmounts{Bandwidth: 3_000_000}) ||
		locked != (DelegationAmounts{3_000_000, 4_000_000, ts0 + 1000, ts0 + 9000}) {
		t.Fatalf("records %+v %+v", unlocked, locked)
	}
	if b, e := s.ResourceV2(owner, recv, 0), s.ResourceV2(owner, recv, 1); b != 6_000_000 || e != 4_000_000 {
		t.Fatalf("totals %d %d", b, e)
	}

	s.SetBlockTimestamp(ts0 + 1000) // expiring now is still locked
	if got := s.AvailableUnDelegateResource(owner, recv, bw); got != 3_000_000 {
		t.Fatalf("available at expiry %d", got)
	}
	s.SetBlockTimestamp(ts0 + 1001)
	if got := s.AvailableUnDelegateResource(owner, recv, bw); got != 6_000_000 {
		t.Fatalf("available after expiry %d", got)
	}
	if got := s.AvailableUnDelegateResource(owner, recv, en); got != 0 {
		t.Fatalf("energy available %d", got)
	}
	// The TVM path never unlocks: only the unlocked part is there.
	if err := s.UnDelegateResource(owner, recv, 4_000_000, bw); err == nil {
		t.Fatal("opcode path took an unmigrated lock")
	}

	snap := s.Snapshot()
	must(s.UnlockExpiredDelegation(owner, recv))
	unlocked, locked, _ = s.DelegationV2Records(owner, recv)
	if unlocked.Bandwidth != 6_000_000 || locked != (DelegationAmounts{Energy: 4_000_000, ExpireEnergy: ts0 + 9000}) {
		t.Fatalf("after unlock %+v %+v", unlocked, locked)
	}
	must(s.UnDelegateResource(owner, recv, 6_000_000, bw))
	s.RevertToSnapshot(snap)
	unlocked, locked, _ = s.DelegationV2Records(owner, recv)
	if unlocked.Bandwidth != 3_000_000 || locked.Bandwidth != 3_000_000 || locked.ExpireBandwidth != ts0+1000 {
		t.Fatalf("after revert %+v %+v", unlocked, locked)
	}
}

func TestDelegationLockPebble(t *testing.T) {
	dir := t.TempDir()
	s, err := NewPebble(dir, Options{BlockTimestampMs: ts0})
	if err != nil {
		t.Fatal(err)
	}
	owner, recv := lockEnv(t, s)
	if err := s.DelegateResourceWithLock(owner, recv, 2_000_000, tvm.ResourceEnergy, ts0+5000); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitBlock(1); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// A row written before the lock fields existed.
	type oldRecord struct {
		From, To                      TronAddr
		Bandwidth, Energy             int64
		ExpireBandwidth, ExpireEnergy int64
	}
	b, err := NewPebbleBackend(dir)
	if err != nil {
		t.Fatal(err)
	}
	data, err := gobEncode(&oldRecord{From: recv, To: owner, Bandwidth: 7, Energy: 8})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.db.Set(delegKey("d2/", recv, owner), data, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = NewPebble(dir, Options{BlockTimestampMs: ts0})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, locked, ok := s.DelegationV2Records(owner, recv)
	if !ok || locked != (DelegationAmounts{Energy: 2_000_000, ExpireEnergy: ts0 + 5000}) {
		t.Fatalf("reloaded lock %+v %v", locked, ok)
	}
	unlocked, locked, ok := s.DelegationV2Records(recv, owner)
	if !ok || unlocked != (DelegationAmounts{Bandwidth: 7, Energy: 8}) || locked != (DelegationAmounts{}) {
		t.Fatalf("old record %+v %+v %v", unlocked, locked, ok)
	}
	if got := s.AvailableUnDelegateResource(recv, owner, tvm.ResourceEnergy); got != 8 {
		t.Fatalf("old record available %d", got)
	}
}
