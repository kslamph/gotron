package state

import (
	"errors"
	"math"
	"testing"

	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/pb/core"
)

const ts0 = int64(1_700_000_000_000)

func funded(t *testing.T, s *StateDB, a TronAddr, bal int64) {
	t.Helper()
	s.CreateAccount(a)
	s.AddBalance(a, bal)
}

func TestFreezeUnfreezeV2Lifecycle(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	owner := addr(0x01)
	funded(t, s, owner, 10_000_000)
	if err := s.FreezeBalanceV2(owner, 999_999, tvm.ResourceEnergy); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("freeze <1TRX err=%v", err)
	}
	if err := s.FreezeBalanceV2(owner, 3_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if got := s.GetBalance(owner); got != 7_000_000 {
		t.Fatalf("balance %d", got)
	}
	if got := s.UnfreezableBalanceV2(owner, 1); got != 3_000_000 {
		t.Fatalf("unfreezable %d", got)
	}
	if _, ew, _ := s.TotalWeights(); ew != 3 {
		t.Fatalf("energy weight %d want 3", ew)
	}
	// unfreeze 2 TRX, expires in 14 days
	withdrawn, err := s.UnfreezeBalanceV2(owner, 2_000_000, tvm.ResourceEnergy)
	if err != nil || withdrawn != 0 {
		t.Fatalf("unfreeze withdrawn=%d err=%v", withdrawn, err)
	}
	entries := s.UnfrozenV2Of(owner)
	if len(entries) != 1 || entries[0].Amount != 2_000_000 || entries[0].ExpireTime != ts0+14*86_400_000 {
		t.Fatalf("entries %+v", entries)
	}
	if got := s.ExpireUnfreezeBalanceV2(owner, ts0); got != 0 {
		t.Fatalf("expire at ts0 = %d", got)
	}
	if got := s.ExpireUnfreezeBalanceV2(owner, ts0+14*86_400_000); got != 2_000_000 {
		t.Fatalf("expire at expiry = %d", got)
	}
	if got := s.AvailableUnfreezeV2Size(owner); got != 31 {
		t.Fatalf("available unfreeze size %d", got)
	}
	// cancel before expiry refunds to frozen, balance unchanged
	withdrawn, err = s.CancelAllUnfreezeV2(owner)
	if err != nil || withdrawn != 0 {
		t.Fatalf("cancel withdrawn=%d err=%v", withdrawn, err)
	}
	if got := s.UnfreezableBalanceV2(owner, 1); got != 3_000_000 {
		t.Fatalf("after cancel frozen %d", got)
	}
	if len(s.UnfrozenV2Of(owner)) != 0 {
		t.Fatal("entries after cancel not empty")
	}
	// unfreeze again, advance past expiry, auto-withdraw on next unfreeze
	if _, err := s.UnfreezeBalanceV2(owner, 2_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	s.SetBlockTimestamp(ts0 + 15*86_400_000)
	withdrawn, err = s.WithdrawExpireUnfreeze(owner)
	if err != nil || withdrawn != 2_000_000 {
		t.Fatalf("withdrawExpire =%d err=%v", withdrawn, err)
	}
	if got := s.GetBalance(owner); got != 9_000_000 {
		t.Fatalf("balance after withdraw %d", got)
	}
	if got := s.UnfreezableBalanceV2(owner, 1); got != 1_000_000 {
		t.Fatalf("frozen after withdraw %d want 1000000", got)
	}
}

func TestUnfreezeV2AutoWithdrawOnNextUnfreeze(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	owner := addr(0x02)
	funded(t, s, owner, 20_000_000)
	if err := s.FreezeBalanceV2(owner, 5_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UnfreezeBalanceV2(owner, 2_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	s.SetBlockTimestamp(ts0 + 20*86_400_000)
	withdrawn, err := s.UnfreezeBalanceV2(owner, 1_000_000, tvm.ResourceEnergy)
	if err != nil || withdrawn != 2_000_000 {
		t.Fatalf("auto withdrawn=%d err=%v", withdrawn, err)
	}
	if got := s.GetBalance(owner); got != 20_000_000-5_000_000+2_000_000 {
		t.Fatalf("balance %d", got)
	}
	if got := s.UnfreezableBalanceV2(owner, 1); got != 2_000_000 {
		t.Fatalf("frozen %d", got)
	}
}

// P2-2: unfreeze payouts near MaxInt64 must overflow-check instead of
// wrapping the balance negative.
func TestUnfreezePayoutOverflowRejected(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	owner := addr(0x0d)
	funded(t, s, owner, 20_000_000)
	if err := s.FreezeBalanceV2(owner, 5_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UnfreezeBalanceV2(owner, 2_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	s.SetBlockTimestamp(ts0 + 15*86_400_000) // entry expired
	s.SetBalance(owner, math.MaxInt64)
	if _, err := s.CancelAllUnfreezeV2(owner); !errors.Is(err, ErrOverflow) {
		t.Fatalf("CancelAllUnfreezeV2 err=%v, want ErrOverflow", err)
	}
	if got := s.GetBalance(owner); got != math.MaxInt64 {
		t.Fatalf("balance=%d, want unchanged MaxInt64", got)
	}
	if len(s.UnfrozenV2Of(owner)) != 1 {
		t.Fatal("expired entry consumed despite overflow")
	}
	if _, err := s.WithdrawExpireUnfreeze(owner); !errors.Is(err, ErrOverflow) {
		t.Fatalf("WithdrawExpireUnfreeze err=%v, want ErrOverflow", err)
	}
	// Auto-withdraw inside the next unfreeze must overflow-check too.
	if _, err := s.UnfreezeBalanceV2(owner, 1_000_000, tvm.ResourceEnergy); !errors.Is(err, ErrOverflow) {
		t.Fatalf("UnfreezeBalanceV2 auto-withdraw err=%v, want ErrOverflow", err)
	}
	if got := s.GetBalance(owner); got != math.MaxInt64 {
		t.Fatalf("balance after all=%d, want MaxInt64", got)
	}
}

func TestDelegateUndelegateV2(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	owner, receiver := addr(0x03), addr(0x04)
	funded(t, s, owner, 20_000_000)
	funded(t, s, receiver, 1_000_000)
	if err := s.FreezeBalanceV2(owner, 10_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if got := s.DelegatableResource(owner, 1); got != 10_000_000 {
		t.Fatalf("delegatable %d", got)
	}
	if err := s.DelegateResource(owner, receiver, 4_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if got := s.ResourceV2(owner, receiver, 1); got != 4_000_000 {
		t.Fatalf("resourceV2 %d", got)
	}
	if got := s.TotalDelegatedResource(owner, 1); got != 4_000_000 {
		t.Fatalf("totalDelegated %d", got)
	}
	if got := s.TotalAcquiredResource(receiver, 1); got != 4_000_000 {
		t.Fatalf("totalAcquired %d", got)
	}
	if got := s.UnfreezableBalanceV2(owner, 1); got != 6_000_000 {
		t.Fatalf("owner frozen %d", got)
	}
	// errors
	contract := addr(0x05)
	s.CreateContract(contract, tvm.ContractMeta{Origin: owner})
	if err := s.DelegateResource(owner, contract, 1_000_000, tvm.ResourceEnergy); !errors.Is(err, ErrReceiverIsContract) {
		t.Fatalf("delegate to contract err=%v", err)
	}
	if err := s.DelegateResource(owner, receiver, 1_000_000, tvm.ResourceTronPower); !errors.Is(err, ErrInvalidResource) {
		t.Fatalf("delegate TP err=%v", err)
	}
	if err := s.DelegateResource(owner, receiver, 999_999, tvm.ResourceEnergy); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("delegate <1TRX err=%v", err)
	}
	// snapshot revert of undelegate
	snap := s.Snapshot()
	if err := s.UnDelegateResource(owner, receiver, 1_500_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if got := s.ResourceV2(owner, receiver, 1); got != 2_500_000 {
		t.Fatalf("after undelegate %d", got)
	}
	s.RevertToSnapshot(snap)
	if got := s.ResourceV2(owner, receiver, 1); got != 4_000_000 {
		t.Fatalf("after revert %d", got)
	}
	if err := s.UnDelegateResource(owner, receiver, 4_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if got := s.UnfreezableBalanceV2(owner, 1); got != 10_000_000 {
		t.Fatalf("owner frozen restored %d", got)
	}
}

func TestVoteWitnessAndReward(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	voter, w1, w2 := addr(0x10), addr(0x11), addr(0x12)
	funded(t, s, voter, 30_000_000)
	if err := s.FreezeBalanceV2(voter, 20_000_000, tvm.ResourceTronPower); err != nil {
		t.Fatal(err)
	}
	if got := s.TotalVoteCount(voter); got != 20 {
		t.Fatalf("totalVote %d want 20", got)
	}
	s.RegisterWitness(w1, 0)
	s.RegisterWitness(w2, 0)
	if !s.IsSRCandidate(w1) {
		t.Fatal("w1 not candidate")
	}
	err := s.VoteWitness(voter, []tvm.Vote{{Witness: w1, Count: 12}, {Witness: w2, Count: 5}, {Witness: w1, Count: 3}})
	if err != nil {
		t.Fatal(err)
	}
	if got := s.VoteCount(voter, w1); got != 15 {
		t.Fatalf("vote w1 %d", got)
	}
	if got := s.UsedVoteCount(voter); got != 20 {
		t.Fatalf("used %d", got)
	}
	if got := s.ReceivedVoteCount(w1); got != 15 {
		t.Fatalf("received w1 %d", got)
	}
	if err := s.VoteWitness(voter, []tvm.Vote{{Witness: w1, Count: 21}}); !errors.Is(err, ErrInsufficientPower) {
		t.Fatalf("overvote err=%v", err)
	}
	if err := s.VoteWitness(voter, []tvm.Vote{{Witness: addr(0x13), Count: 1}}); !errors.Is(err, ErrWitnessNotFound) {
		t.Fatalf("unknown witness err=%v", err)
	}
	// re-vote replaces and moves received counts
	if err := s.VoteWitness(voter, []tvm.Vote{{Witness: w2, Count: 20}}); err != nil {
		t.Fatal(err)
	}
	if got := s.ReceivedVoteCount(w1); got != 0 {
		t.Fatalf("received w1 after revote %d", got)
	}
	if got := s.ReceivedVoteCount(w2); got != 20 {
		t.Fatalf("received w2 %d", got)
	}
	// reward withdraw
	s.SetRewardBalance(voter, 777)
	if got := s.RewardBalance(voter); got != 777 {
		t.Fatalf("reward %d", got)
	}
	before := s.GetBalance(voter)
	amt, err := s.WithdrawReward(voter)
	if err != nil || amt != 777 {
		t.Fatalf("withdrawReward amt=%d err=%v", amt, err)
	}
	if got := s.GetBalance(voter); got != before+777 {
		t.Fatalf("balance %d want %d", got, before+777)
	}
	if got := s.RewardBalance(voter); got != 0 {
		t.Fatalf("reward after %d", got)
	}
	proto := s.ExportAccountProto(voter)
	if proto == nil || proto.LatestWithdrawTime != ts0 {
		t.Fatalf("latestWithdraw proto = %+v", proto)
	}
}

func TestUnfreezeV1SelfAndDelegated(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	owner, receiver := addr(0x20), addr(0x21)
	funded(t, s, owner, 20_000_000)
	funded(t, s, receiver, 0)
	if err := s.FreezeV1(owner, 3_000_000, tvm.ResourceBandwidth, ts0-1); err != nil {
		t.Fatal(err)
	}
	if err := s.Unfreeze(owner, owner, tvm.ResourceBandwidth); err != nil {
		t.Fatal(err)
	}
	if got := s.TotalResource(owner, 0); got != 0 {
		t.Fatalf("total BW after V1 unfreeze %d", got)
	}
	// energy not yet matured
	if err := s.FreezeV1(owner, 2_000_000, tvm.ResourceEnergy, ts0+10_000); err != nil {
		t.Fatal(err)
	}
	if err := s.Unfreeze(owner, owner, tvm.ResourceEnergy); err == nil {
		t.Fatal("early energy unfreeze must fail")
	}
	s.SetBlockTimestamp(ts0 + 20_000)
	if err := s.Unfreeze(owner, owner, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	// delegated V1 reclaim (matured)
	s.SetBlockTimestamp(ts0)
	if err := s.FreezeV1(owner, 5_000_000, tvm.ResourceBandwidth, ts0-1); err != nil {
		t.Fatal(err)
	}
	if err := s.DelegateV1(owner, receiver, 2_000_000, tvm.ResourceBandwidth, ts0-1); err != nil {
		t.Fatal(err)
	}
	if got := s.TotalDelegatedResource(owner, 0); got != 2_000_000 {
		t.Fatalf("delegated V1 total %d", got)
	}
	before := s.GetBalance(owner)
	if err := s.Unfreeze(owner, receiver, tvm.ResourceBandwidth); err != nil {
		t.Fatal(err)
	}
	if got := s.GetBalance(owner); got != before+2_000_000 {
		t.Fatalf("balance %d want %d", got, before+2_000_000)
	}
	if got := s.TotalAcquiredResource(receiver, 0); got != 0 {
		t.Fatalf("receiver acquired %d", got)
	}
	if err := s.Unfreeze(owner, receiver, tvm.ResourceTronPower); !errors.Is(err, ErrInvalidResource) {
		t.Fatalf("V1 unfreeze TP err=%v", err)
	}
}

func TestSelfDestructCreatedAndPreexisting(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	ownerEOA, bene := addr(0x30), addr(0x31)
	funded(t, s, ownerEOA, 100_000_000)
	funded(t, s, bene, 100)
	s.PutAssetIssue(AssetIssue{ID: 1000001, Owner: ownerEOA})

	newContract := func(c TronAddr, bal int64) {
		s.BeginTx(Hash{9}, ts0)
		s.CreateContract(c, tvm.ContractMeta{Origin: ownerEOA})
		s.SetCode(c, []byte{0x60, 0x00})
		s.AddBalance(c, bal)
		s.AddTokenBalance(c, 1000001, 50)
		s.SetState(c, hashWord(3), hashWord(4))
	}
	// created in tx: deleted, beneficiary inherits balance/tokens/frozenV2
	c1 := addr(0x32)
	newContract(c1, 5_000_000)
	if err := s.FreezeBalanceV2(c1, 2_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if !s.CreatedInCurrentTx(c1) || !s.CanSelfDestruct(c1) {
		t.Fatalf("created=%v can=%v", s.CreatedInCurrentTx(c1), s.CanSelfDestruct(c1))
	}
	withdrawn, err := s.SelfDestruct(c1, bene)
	if err != nil || withdrawn != 0 {
		t.Fatalf("destruct withdrawn=%d err=%v", withdrawn, err)
	}
	if s.Exist(c1) || s.IsContract(c1) {
		t.Fatal("created-in-tx contract must be deleted")
	}
	if got := s.GetBalance(bene); got != 100+3_000_000 {
		t.Fatalf("bene balance %d", got)
	}
	if got := s.UnfreezableBalanceV2(bene, 1); got != 2_000_000 {
		t.Fatalf("bene frozenV2 energy %d", got)
	}
	if got := s.GetTokenBalance(bene, 1000001); got != 50 {
		t.Fatalf("bene token %d", got)
	}
	s.EndTx()

	// pre-existing: survives, emptied, marked
	c2 := addr(0x33)
	newContract(c2, 4_000_000)
	s.EndTx() // created mark cleared
	s.BeginTx(Hash{10}, ts0)
	if s.CreatedInCurrentTx(c2) {
		t.Fatal("c2 must not be created in tx")
	}
	if _, err := s.SelfDestruct(c2, bene); err != nil {
		t.Fatal(err)
	}
	if !s.Exist(c2) || !s.IsContract(c2) {
		t.Fatal("pre-existing contract must survive suicide2")
	}
	if got := s.GetBalance(c2); got != 0 {
		t.Fatalf("c2 balance %d", got)
	}
	if !s.IsSelfDestructed(c2) {
		t.Fatal("c2 not marked")
	}
	s.EndTx()

	// pre-existing, beneficiary == owner: mark only, funds stay
	c3 := addr(0x34)
	newContract(c3, 4_000_000)
	s.EndTx()
	s.BeginTx(Hash{11}, ts0)
	if _, err := s.SelfDestruct(c3, c3); err != nil {
		t.Fatal(err)
	}
	if got := s.GetBalance(c3); got != 4_000_000 {
		t.Fatalf("self-bene balance %d want unchanged", got)
	}
	s.EndTx()

	// created, beneficiary == owner: burn to black hole, contract deleted
	c4 := addr(0x35)
	blackBefore := s.GetBalance(BlackHoleAddress)
	newContract(c4, 2_500_000)
	if _, err := s.SelfDestruct(c4, c4); err != nil {
		t.Fatal(err)
	}
	if s.Exist(c4) {
		t.Fatal("created self-burn contract must be deleted")
	}
	if got := s.GetBalance(BlackHoleAddress); got != blackBefore+2_500_000 {
		t.Fatalf("blackhole %d want %d", got, blackBefore+2_500_000)
	}
	s.EndTx()

	// CanSelfDestruct blocked by pending unfreeze
	c5 := addr(0x36)
	funded(t, s, c5, 10_000_000)
	s.CreateContract(c5, tvm.ContractMeta{Origin: ownerEOA})
	if err := s.FreezeBalanceV2(c5, 3_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UnfreezeBalanceV2(c5, 1_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if s.CanSelfDestruct(c5) {
		t.Fatal("pending unfreeze must block self-destruct")
	}
	s.SetBlockTimestamp(ts0 + 20*86_400_000)
	if !s.CanSelfDestruct(c5) {
		t.Fatal("expired unfreeze must not block")
	}
}

func TestEnergyFactorCatchUp(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: ts0})
	c := addr(0x40)
	s.CreateAccount(c)
	s.CreateContract(c, tvm.ContractMeta{Origin: c})
	s.SetChainParameter("dynamicEnergyThreshold", 100)
	s.SetChainParameter("dynamicEnergyIncreaseFactor", 100)
	s.SetChainParameter("dynamicEnergyMaxFactor", 100000)
	s.SetCurrentCycle(10)
	if got := s.EnergyFactor(c); got != 10000 {
		t.Fatalf("initial factor %d", got)
	}
	s.AddEnergyUsage(c, 150)
	s.SetCurrentCycle(11)
	if got := s.EnergyFactor(c); got != 10100 {
		t.Fatalf("cycle11 factor %d want 10100", got)
	}
	// same cycle: no reset, usage accumulates again
	s.AddEnergyUsage(c, 150)
	if got := s.EnergyFactor(c); got != 10100 {
		t.Fatalf("same-cycle factor %d", got)
	}
	s.SetCurrentCycle(13)
	// increase: (100+10000)*10100/10000-10000 = 201; one decay cycle:
	// (201+10000)*39900/40000 = 10175 -> factor 175
	if got := s.EnergyFactor(c); got != 10175 {
		t.Fatalf("cycle13 factor %d want 10175", got)
	}
	// snapshot revert of usage
	snap := s.Snapshot()
	s.AddEnergyUsage(c, 500)
	s.SetCurrentCycle(14)
	_ = s.EnergyFactor(c)
	s.RevertToSnapshot(snap)
	if got := s.EnergyFactor(c); got != 10175 {
		t.Fatalf("after revert factor %d", got)
	}
	// missing contract -> 10000
	if got := s.EnergyFactor(addr(0x99)); got != 10000 {
		t.Fatalf("missing factor %d", got)
	}
}

func TestResourceQueriesFromProto(t *testing.T) {
	genesis := int64(1_600_000_000_000)
	headSlot := int64(100_000)
	ts := genesis + headSlot*3000
	s := NewMem(Options{GenesisTimestampMs: genesis, BlockTimestampMs: ts})
	a := addr(0x50)
	acc := &core.Account{
		Address: append([]byte(nil), a[:]...),
		Balance: 10_000_000,
		FrozenV2: []*core.Account_FreezeV2{
			{Type: core.ResourceCode_ENERGY, Amount: 300_000},
		},
		AccountResource: &core.Account_AccountResource{
			EnergyUsage:                200_000,
			LatestConsumeTimeForEnergy: headSlot - 14_400,
		},
	}
	if err := s.ImportAccountProto(acc); err != nil {
		t.Fatal(err)
	}
	s.SetTotalWeights(0, 2000, 0)
	s.SetChainParameter("totalEnergyCurrentLimit", 2_000_000_000)
	used, restore := s.ResourceUsage(a, 1)
	if used != 100_000 || restore != 43_200 {
		t.Fatalf("usage = (%d,%d) want (100000,43200)", used, restore)
	}
	clean, dirty, at := s.CheckUnDelegateResource(a, 150_000, 1)
	if clean != 100_000 || dirty != 50_000 || at != 43_200 {
		t.Fatalf("checkUndelegate = (%d,%d,%d)", clean, dirty, at)
	}
	if got := s.DelegatableResource(a, 1); got != 200_000 {
		t.Fatalf("delegatable %d want 200000", got)
	}
	if got := s.TotalResource(a, 1); got != 300_000 {
		t.Fatalf("totalResource %d", got)
	}
	// proto roundtrip
	out := s.ExportAccountProto(a)
	if out == nil || out.AccountResource.EnergyUsage != 200_000 || len(out.FrozenV2) != 1 || out.FrozenV2[0].Amount != 300_000 {
		t.Fatalf("proto roundtrip %+v", out)
	}
}
