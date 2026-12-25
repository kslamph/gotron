package gotron

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

func devConfig() Config {
	c := DefaultConfig(ModeDevNet)
	c.Miner.Premine = map[string]tron.SUN{
		aliceKey.Address().Base58(): 100_000_000_000,
		bobKey.Address().Hex():      10_000_000_000,
	}
	return c
}

func TestDevnetLifecycle(t *testing.T) {
	ctx := testContext(t)
	alice, bob := aliceKey.Address(), bobKey.Address()

	var served Backend
	stopped := false
	n, err := New(devConfig(), WithService(func(_ context.Context, b Backend) (StopFunc, error) {
		served = b
		return func(context.Context) error { stopped = true; return nil }, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	// Subscriptions work before Start.
	blocks := must(n.SubscribeBlocks(ctx, BlockSubOpts{IncludeTransactions: true, EventTypes: []BlockEventType{BlockNew}}))
	logs := must(n.SubscribeLogs(ctx, LogFilter{}))
	if _, err := n.NowBlock(ctx); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("before start: %v", err)
	}
	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer n.Stop(context.Background())
	if served == nil || n.ChainID() == 0 || n.GenesisBlockID().IsZero() {
		t.Fatalf("served=%v chain=%d", served, n.ChainID())
	}
	admin, ok := n.Admin()
	if !ok {
		t.Fatal("no admin")
	}

	// TRX transfer.
	id := send(t, n, aliceKey, core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: alice.Bytes(), ToAddress: bob.Bytes(), Amount: 5_000_000,
	}, 0)
	ev := receive(t, blocks.C())
	if ev.Height != 1 || len(ev.Block.Transactions) != 1 {
		t.Fatalf("block event %d with %d txs", ev.Height, len(ev.Block.Transactions))
	}
	if err := follower.ValidateTxTrieRoot(ev.Block); err != nil {
		t.Fatal(err)
	}
	if a := must(n.GetAccount(ctx, bob)); a.Balance != 10_005_000_000 {
		t.Fatalf("bob=%d", a.Balance)
	}
	if info := must(n.TransactionInfo(ctx, id)); info.BlockNumber != 1 {
		t.Fatalf("info block %d", info.BlockNumber)
	}
	if solid := must(n.SolidBlock(ctx)); solid.BlockHeader.RawData.Number != 1 {
		t.Fatal("solid lags with no solid_lag")
	}

	// Stake 2.0: freeze, unfreeze, wait, withdraw.
	before := must(n.GetAccount(ctx, alice)).Balance
	send(t, n, aliceKey, core.Transaction_Contract_FreezeBalanceV2Contract, &core.FreezeBalanceV2Contract{
		OwnerAddress: alice.Bytes(), FrozenBalance: 1_000_000_000, Resource: core.ResourceCode_BANDWIDTH,
	}, 0)
	res := must(served.GetAccountResource(ctx, alice))
	if res.NetLimit != 1_000_000 || res.TronPowerLimit != 1000 {
		t.Fatalf("resources %+v", res)
	}
	send(t, n, aliceKey, core.Transaction_Contract_UnfreezeBalanceV2Contract, &core.UnfreezeBalanceV2Contract{
		OwnerAddress: alice.Bytes(), UnfreezeBalance: 1_000_000_000, Resource: core.ResourceCode_BANDWIDTH,
	}, 0)
	if got := must(served.GetCanWithdrawUnfreezeAmount(ctx, alice, 0, false)); got != 0 {
		t.Fatalf("withdrawable early: %d", got)
	}
	const fortnight = 15 * 24 * 3600 * 1000
	if off := must(admin.IncreaseTime(ctx, fortnight)); off != fortnight {
		t.Fatalf("offset %d", off)
	}
	if got := must(served.GetCanWithdrawUnfreezeAmount(ctx, alice, 0, false)); got != 1_000_000_000 {
		t.Fatalf("withdrawable %d", got)
	}
	wid := send(t, n, aliceKey, core.Transaction_Contract_WithdrawExpireUnfreezeContract,
		&core.WithdrawExpireUnfreezeContract{OwnerAddress: alice.Bytes()}, 0)
	if info := must(n.TransactionInfo(ctx, wid)); info.WithdrawExpireAmount != 1_000_000_000 {
		t.Fatalf("withdrawn %d", info.WithdrawExpireAmount)
	}
	if got := must(n.GetAccount(ctx, alice)).Balance; got > before || got < before-10_000_000 {
		t.Fatalf("alice %d, before %d", got, before)
	}

	// Deploy a TRC-20, simulating first.
	code := tokenCode(t, 1000)
	sim := must(n.SimulateCall(ctx, &core.TriggerSmartContract{OwnerAddress: alice.Bytes(), Data: code}, CallOpts{}))
	if sim.Err() != nil || len(sim.ReturnData) == 0 {
		t.Fatalf("simulate deploy: %v", sim.Err())
	}
	abi := &core.SmartContract_ABI{Entrys: []*core.SmartContract_ABI_Entry{{Name: "transfer"}}}
	did := send(t, n, aliceKey, core.Transaction_Contract_CreateSmartContract, &core.CreateSmartContract{
		OwnerAddress: alice.Bytes(),
		NewContract: &core.SmartContract{
			OriginAddress: alice.Bytes(), Bytecode: code, ConsumeUserResourcePercent: 100, OriginEnergyLimit: 10_000_000, Name: "Token", Abi: abi,
		},
	}, 10_000_000_000)
	token := must(tron.AddressFromBytes(must(n.TransactionInfo(ctx, did)).ContractAddress))
	info := must(served.GetContractInfo(ctx, token))
	if len(info.Runtimecode) == 0 || info.SmartContract.GetAbi().GetEntrys()[0].GetName() != "transfer" {
		t.Fatalf("contract info %+v", info.SmartContract)
	}

	balanceOf := func(who tron.Address) []byte {
		t.Helper()
		r := must(n.SimulateCall(ctx, &core.TriggerSmartContract{
			OwnerAddress: alice.Bytes(), ContractAddress: token.Bytes(),
			Data: selector("balanceOf(address)", wordAddr(who)),
		}, CallOpts{}))
		if r.Err() != nil {
			t.Fatal(r.Err())
		}
		return r.ReturnData
	}
	transfer := &core.TriggerSmartContract{
		OwnerAddress: alice.Bytes(), ContractAddress: token.Bytes(),
		Data: selector("transfer(address,uint256)", wordAddr(bob), wordUint(300)),
	}
	est := must(n.SimulateCall(ctx, transfer, CallOpts{Estimate: true}))
	if est.Err() != nil || est.EnergyUsed == 0 || est.Extention.GetTransaction().GetRawData() == nil {
		t.Fatalf("estimate %d %v", est.EnergyUsed, est.Err())
	}
	if !bytes.Equal(balanceOf(bob), wordUint(0)) {
		t.Fatal("simulation changed state")
	}
	drainLogs(logs)
	tid := send(t, n, aliceKey, core.Transaction_Contract_TriggerSmartContract, transfer, est.EnergyUsed*100)
	if !bytes.Equal(balanceOf(bob), wordUint(300)) {
		t.Fatal("transfer not applied")
	}

	// Live and historical logs carry the 21-byte address; receipts 20.
	live := receive(t, logs.C())
	if live.ContractAddress != token || live.TxID != tid {
		t.Fatalf("live log %s", live.ContractAddress)
	}
	head := must(n.NowBlock(ctx)).BlockHeader.RawData.Number
	got := must(n.GetLogs(ctx, LogQuery{FromBlock: 0, ToBlock: LatestBlock, Addresses: []tron.Address{token}}))
	if len(got) == 0 || got[len(got)-1].TxID != tid || got[len(got)-1].ContractAddress != token ||
		got[len(got)-1].BlockID != live.BlockID || got[len(got)-1].Height != head {
		t.Fatalf("historical logs %+v", got)
	}
	if rcpt := must(n.TransactionInfo(ctx, tid)); len(rcpt.Log[0].Address) != 20 {
		t.Fatalf("receipt log address %d bytes", len(rcpt.Log[0].Address))
	}
	slot := tron.Hash(tvmSlot(bob, 0))
	found := false
	for i := byte(0); i < 4; i++ {
		slot = tron.Hash(tvmSlot(bob, i))
		if v := must(served.GetStorageAt(ctx, token, slot)); v == tron.Hash(wordUint(300)) {
			found = true
		}
	}
	if !found {
		t.Fatal("balance slot not visible")
	}
	for h := int64(1); h <= head; h++ {
		if err := follower.ValidateTxTrieRoot(must(served.BlockByNum(ctx, h, false))); err != nil {
			t.Fatalf("block %d: %v", h, err)
		}
	}

	// A revert is a result, then a mined failed receipt.
	over := &core.TriggerSmartContract{
		OwnerAddress: alice.Bytes(), ContractAddress: token.Bytes(),
		Data: selector("transfer(address,uint256)", wordAddr(bob), wordUint(5000)),
	}
	if r := must(n.SimulateCall(ctx, over, CallOpts{})); !errors.Is(r.Err(), ErrContractRevert) {
		t.Fatalf("revert = %v", r.Err())
	}

	// Snapshot and revert.
	snap := must(admin.Snapshot(ctx))
	send(t, n, aliceKey, core.Transaction_Contract_TriggerSmartContract, transfer, est.EnergyUsed*200)
	if _, err := admin.Mine(ctx, 2, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(balanceOf(bob), wordUint(600)) {
		t.Fatal("second transfer")
	}
	if err := admin.Revert(ctx, snap); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(balanceOf(bob), wordUint(300)) || must(n.NowBlock(ctx)).BlockHeader.RawData.Number != head {
		t.Fatal("revert did not restore")
	}
	if err := admin.Revert(ctx, snap); !errors.Is(err, ErrNotFound) {
		t.Fatalf("reused snapshot: %v", err)
	}
	if err := admin.SetAccountBalance(ctx, testKey(0x55).Address(), 42); err != nil {
		t.Fatal(err)
	}

	if err := n.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.Stop(ctx); err != nil || !stopped {
		t.Fatalf("second stop: %v, service stopped=%v", err, stopped)
	}
	if _, err := n.NowBlock(ctx); !errors.Is(err, ErrStopped) {
		t.Fatalf("after stop: %v", err)
	}
	for range blocks.C() { // closed by Stop
	}
	if err := n.Start(ctx); !errors.Is(err, ErrStopped) {
		t.Fatalf("restart: %v", err)
	}
}

func drainLogs(s *LogSubscription) {
	for {
		select {
		case <-s.C():
		default:
			return
		}
	}
}
