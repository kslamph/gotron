package state

import (
	"testing"

	"github.com/kslamph/gotron/internal/tvm"
)

// TestJournalTorture exercises one nested snapshot stack across every
// journaled surface, then reverts level by level.
func TestJournalTorture(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	owner, other, contract, witness := addr(0x60), addr(0x61), addr(0x62), addr(0x63)
	funded(t, s, owner, 50_000_000)
	funded(t, s, other, 1_000_000)
	s.RegisterWitness(witness, 0)
	s.CreateAccount(contract)
	s.SetBalance(contract, 8_000_000)
	s.CreateContract(contract, tvm.ContractMeta{Origin: owner})
	s.SetCode(contract, []byte{0x01, 0x02})
	s.PutAssetIssue(AssetIssue{ID: 1000001, Owner: owner, TotalSupply: 10})
	s.AddTokenBalance(owner, 1000001, 700)
	s.SetState(contract, hashWord(1), hashWord(11))
	s.SetChainParameter("unfreezeDelayDays", 14)
	s.FreezeBalanceV2(owner, 6_000_000, tvm.ResourceTronPower)
	s.FreezeBalanceV2(owner, 6_000_000, tvm.ResourceEnergy)
	s.EndTx() // clear created-in-tx mark from setup CreateContract

	// --- outer snapshot ---
	outer := s.Snapshot()
	s.BeginTx(Hash{0xaa}, ts0) // NOTE: transient clean; logs empty
	// mutations at outer level
	s.AddBalance(owner, -1000)
	s.AddTokenBalance(owner, 1000001, -200)
	s.SetState(contract, hashWord(1), Hash{})       // zero write, row stays
	s.SetState(contract, hashWord(2), hashWord(22)) // new row
	s.SetTransientState(contract, hashWord(5), hashWord(55))
	s.SetCode(contract, []byte{0x09})
	s.SetChainParameter("unfreezeDelayDays", 3)
	s.FreezeBalanceV2(owner, 2_000_000, tvm.ResourceEnergy)
	if _, err := s.UnfreezeBalanceV2(owner, 1_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if err := s.DelegateResource(owner, other, 1_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if err := s.VoteWitness(owner, []tvm.Vote{{Witness: witness, Count: 6}}); err != nil {
		t.Fatal(err)
	}
	s.SetRewardBalance(owner, 42)
	s.AddLog(tvm.Log{Address: contract, Topics: []Hash{hashWord(1)}, Data: []byte("x")})
	s.AddEnergyUsage(contract, 1234)
	s.PutAssetIssue(AssetIssue{ID: 1000002, Owner: owner})
	s.SetPermissions(owner, Permissions{Owner: &PermissionExt{Threshold: 9, Keys: []PermissionKeyExt{{Address: other, Weight: 9}}}})
	newC := addr(0x64)
	s.CreateContract(newC, tvm.ContractMeta{Origin: owner})
	s.AddBalance(newC, 3_000_000)
	s.AddTokenBalance(newC, 1000001, 5)

	// --- inner snapshot ---
	inner := s.Snapshot()
	s.AddBalance(owner, -5000)
	if _, err := s.SelfDestruct(newC, other); err != nil {
		t.Fatal(err)
	}
	if s.Exist(newC) {
		t.Fatal("inner: newC should be deleted after self-destruct")
	}
	s.RevertToSnapshot(inner)
	// inner mutations undone, outer mutations intact
	if !s.Exist(newC) || !s.IsContract(newC) {
		t.Fatal("inner revert must restore newC")
	}
	if got := s.GetBalance(newC); got != 3_000_000 {
		t.Fatalf("newC balance after inner revert %d", got)
	}
	if got := s.GetBalance(owner); got != 50_000_000-6_000_000-6_000_000-1000-2_000_000 {
		t.Fatalf("owner balance after inner revert %d", got)
	}
	if len(s.Logs()) != 1 {
		t.Fatalf("logs after inner revert %d", len(s.Logs()))
	}

	// --- revert outer: everything back to setup state ---
	s.RevertToSnapshot(outer)
	if got := s.GetBalance(owner); got != 50_000_000-12_000_000 {
		t.Fatalf("owner balance %d", got)
	}
	if got := s.GetTokenBalance(owner, 1000001); got != 700 {
		t.Fatalf("owner token %d", got)
	}
	if v, exists := s.GetState(contract, hashWord(1)); !exists || v != hashWord(11) {
		t.Fatalf("slot1 = %v exists=%v", v, exists)
	}
	if _, exists := s.GetState(contract, hashWord(2)); exists {
		t.Fatal("slot2 must not exist after outer revert")
	}
	if got := s.GetTransientState(contract, hashWord(5)); got != (Hash{}) {
		t.Fatalf("transient %v", got)
	}
	if got := string(s.GetCode(contract)); got != string([]byte{0x01, 0x02}) {
		t.Fatalf("code %x", s.GetCode(contract))
	}
	if got := s.ChainParameterCode(5); got != 14 {
		t.Fatalf("unfreezeDelayDays %d want 14", got)
	}
	if got := s.UnfreezableBalanceV2(owner, 1); got != 6_000_000 {
		t.Fatalf("frozen energy %d", got)
	}
	if len(s.UnfrozenV2Of(owner)) != 0 {
		t.Fatalf("unfrozen entries %+v", s.UnfrozenV2Of(owner))
	}
	if got := s.ResourceV2(owner, other, 1); got != 0 {
		t.Fatalf("delegated %d", got)
	}
	if got := s.UsedVoteCount(owner); got != 0 {
		t.Fatalf("used votes %d", got)
	}
	if got := s.ReceivedVoteCount(witness); got != 0 {
		t.Fatalf("received votes %d", got)
	}
	if got := s.RewardBalance(owner); got != 0 {
		t.Fatalf("reward %d", got)
	}
	if len(s.Logs()) != 0 {
		t.Fatalf("logs %d after outer revert", len(s.Logs()))
	}
	if s.TokenExists(1000002) {
		t.Fatal("asset 1000002 must not exist after revert")
	}
	if s.Exist(newC) {
		t.Fatal("newC must not exist after outer revert")
	}
	if s.CreatedInCurrentTx(newC) {
		t.Fatal("newC created mark must be reverted")
	}
	perm, ok := s.GetPermission(owner, 0)
	if !ok || perm.Threshold != 1 {
		t.Fatalf("owner perm after revert %+v ok=%v", perm, ok)
	}
	rec, _ := s.loadContractRec(contract)
	if rec == nil || rec.EnergyUsage != 0 {
		t.Fatalf("contract energy usage after revert %+v", rec)
	}
	// invalid snapshot is a sticky error, not a panic
	s.RevertToSnapshot(99999)
	if s.Error() == nil {
		t.Fatal("invalid snapshot must set sticky error")
	}
	s.ClearError()
}

// TestSnapshotAcrossBeginTxTransient: transient written before a snapshot
// inside the tx reverts correctly; EndTx clears it regardless.
func TestTransientAcrossSnapshots(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	a := addr(0x70)
	s.CreateAccount(a)
	s.BeginTx(Hash{3}, ts0)
	s.SetTransientState(a, hashWord(1), hashWord(10))
	snap := s.Snapshot()
	s.SetTransientState(a, hashWord(1), hashWord(20))
	s.RevertToSnapshot(snap)
	if got := s.GetTransientState(a, hashWord(1)); got != hashWord(10) {
		t.Fatalf("transient %v", got)
	}
	s.EndTx()
	if got := s.GetTransientState(a, hashWord(1)); got != (Hash{}) {
		t.Fatalf("transient after EndTx %v", got)
	}
}
