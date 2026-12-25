package state

import (
	"testing"

	"github.com/kslamph/gotron/internal/tvm"
)

func TestPebblePersistence(t *testing.T) {
	dir := t.TempDir()
	owner, other, contract, witness := addr(0x80), addr(0x81), addr(0x82), addr(0x83)
	code := []byte{0x60, 0x80, 0x60, 0x40, 0x52}
	s, err := NewPebble(dir, Options{BlockTimestampMs: ts0})
	if err != nil {
		t.Fatal(err)
	}
	funded(t, s, owner, 40_000_000)
	funded(t, s, other, 2_000_000)
	s.CreateContract(contract, tvm.ContractMeta{Origin: owner})
	s.SetCode(contract, code)
	s.SetState(contract, hashWord(1), hashWord(0x11))
	s.SetState(contract, hashWord(2), Hash{}) // zero row must persist as existing
	s.AddTokenBalance(owner, 1000001, 555)
	s.PutAssetIssue(AssetIssue{ID: 1000001, Owner: owner, Name: []byte("TOK"), TotalSupply: 1_000_000, Precision: 6})
	if err := s.FreezeBalanceV2(owner, 10_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	if err := s.FreezeBalanceV2(owner, 5_000_000, tvm.ResourceTronPower); err != nil {
		t.Fatal(err)
	}
	if err := s.DelegateResource(owner, other, 3_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	s.RegisterWitness(witness, 0)
	if err := s.VoteWitness(owner, []tvm.Vote{{Witness: witness, Count: 5}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UnfreezeBalanceV2(owner, 1_000_000, tvm.ResourceEnergy); err != nil {
		t.Fatal(err)
	}
	s.SetChainParameter("unfreezeDelayDays", 21)
	s.SetChainParameter("customParam", 4242)
	s.SetBlockTimestamp(ts0 + 3000)
	if err := s.CommitBlock(7); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: exact state must reload from pebble.
	s2, err := NewPebble(dir, Options{BlockTimestampMs: ts0})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if got := s2.BlockNumber(); got != 7 {
		t.Fatalf("block number %d want 7", got)
	}
	if got := s2.GetBalance(owner); got != 40_000_000-10_000_000-5_000_000 {
		t.Fatalf("owner balance %d", got)
	}
	if got := s2.GetTokenBalance(owner, 1000001); got != 555 {
		t.Fatalf("token balance %d", got)
	}
	if string(s2.GetCode(contract)) != string(code) {
		t.Fatalf("code %x want %x", s2.GetCode(contract), code)
	}
	if !s2.IsContract(contract) {
		t.Fatal("contract record lost")
	}
	if v, exists := s2.GetState(contract, hashWord(1)); !exists || v != hashWord(0x11) {
		t.Fatalf("slot1 %v exists=%v", v, exists)
	}
	if _, exists := s2.GetState(contract, hashWord(2)); !exists {
		t.Fatal("zero slot row lost after reopen")
	}
	if _, exists := s2.GetState(contract, hashWord(3)); exists {
		t.Fatal("untouched slot must not exist")
	}
	if got := s2.UnfreezableBalanceV2(owner, 1); got != 10_000_000-3_000_000-1_000_000 {
		t.Fatalf("frozen energy %d", got)
	}
	if got := s2.ResourceV2(owner, other, 1); got != 3_000_000 {
		t.Fatalf("delegation %d", got)
	}
	if got := s2.UsedVoteCount(owner); got != 5 {
		t.Fatalf("votes %d", got)
	}
	if got := s2.ReceivedVoteCount(witness); got != 5 {
		t.Fatalf("received votes %d", got)
	}
	if !s2.IsSRCandidate(witness) {
		t.Fatal("witness record lost")
	}
	entries := s2.UnfrozenV2Of(owner)
	if len(entries) != 1 || entries[0].Amount != 1_000_000 {
		t.Fatalf("unfrozen entries %+v", entries)
	}
	ai, ok := s2.GetAssetIssue(1000001)
	if !ok || string(ai.Name) != "TOK" || ai.TotalSupply != 1_000_000 || ai.Precision != 6 {
		t.Fatalf("asset issue %+v ok=%v", ai, ok)
	}
	params := s2.ChainParameters()
	if params["customParam"] != 4242 || params["unfreezeDelayDays"] != 21 {
		t.Fatalf("params %v", params)
	}
	if got := s2.ChainParameterCode(5); got != 21 {
		t.Fatalf("unfreezeDelayDays code %d", got)
	}
	// Mutate after reopen, commit block 8, verify again (overlay vs base).
	s2.AddBalance(owner, -123)
	if err := s2.CommitBlock(8); err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	s3, err := NewPebble(dir, Options{BlockTimestampMs: ts0})
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	if got := s3.GetBalance(owner); got != 40_000_000-15_000_000-123 {
		t.Fatalf("owner balance after 2nd commit %d", got)
	}
	if got := s3.BlockNumber(); got != 8 {
		t.Fatalf("block number %d want 8", got)
	}
}
