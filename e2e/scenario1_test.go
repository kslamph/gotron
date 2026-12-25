package e2e

import (
	"testing"
	"time"

	tronlib "github.com/kslamph/tronlib/v2"
	tronapi "github.com/kslamph/tronlib/v2/pb/api"
	tronrpc "github.com/kslamph/tronlib/v2/rpc"
)

// Scenario 1 — tronlib v2 core account flows on devnet: TRX transfer to a
// brand-new address + WaitForSolid on the single gRPC port, the Stake 2.0
// lifecycle (stake Energy+Bandwidth, delegate, undelegate, unstake,
// time-travel, withdraw), and a 2-of-3 multi-signature transfer.
func TestScenario1CoreAccountStakeMultisig(t *testing.T) {
	node, cli := startDevnet(t)
	ctx := testCtx(t)

	// --- TRX transfer to a brand-new address, solidified -------------------
	aliceBefore := balanceOf(t, cli, alice())
	if aliceBefore != tronlib.MustTRX("100000") {
		t.Fatalf("alice premine = %v SUN, want 100000 TRX", aliceBefore)
	}
	if got := balanceOf(t, cli, carol()); got != 0 {
		t.Fatalf("carol pre-balance = %v, want 0 (no account yet)", got)
	}
	transfer, err := cli.Account(alice()).TransferTRX(ctx, carol(), tronlib.TRX(5))
	if err != nil {
		t.Fatalf("build transfer: %v", err)
	}
	signed, err := transfer.Sign(aliceKey)
	if err != nil {
		t.Fatalf("sign transfer: %v", err)
	}
	rec := broadcastSolid(t, cli, signed)
	if !rec.Solidified() {
		t.Fatal("WaitForSolid receipt not marked solidified")
	}
	// Recipient receives the exact amount.
	if got := balanceOf(t, cli, carol()); got != tronlib.TRX(5) {
		t.Fatalf("carol balance = %v SUN, want exactly %v", got, tronlib.TRX(5))
	}
	// Sender: amount + receipt cost. For a brand-new recipient the receipt
	// NetFee IS the 100_000 SUN account-creation fee (it replaces the
	// per-byte bandwidth fee), so it must not be charged twice.
	wantAlice := aliceBefore - tronlib.TRX(5) - rec.Cost.Total
	if got := balanceOf(t, cli, alice()); got != wantAlice {
		t.Fatalf("alice balance = %v, want %v (before %v, cost %v)", got, wantAlice, aliceBefore, rec.Cost.Total)
	}
	t.Logf("transfer %s solidified at block %d, cost=%v SUN", rec.TxID, rec.BlockNum, rec.Cost.Total)

	// --- Stake 2.0: stake Energy & Bandwidth -------------------------------
	res := cli.Account(alice()).Resources()
	stakeEnergy, err := res.Stake(ctx, tronlib.Energy, tronlib.TRX(100))
	if err != nil {
		t.Fatalf("build stake energy: %v", err)
	}
	signedStake, err := stakeEnergy.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedStake)

	stakeBW, err := res.Stake(ctx, tronlib.Bandwidth, tronlib.TRX(50))
	if err != nil {
		t.Fatalf("build stake bandwidth: %v", err)
	}
	signedStakeBW, err := stakeBW.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedStakeBW)

	st, err := cli.Account(alice()).State(ctx)
	if err != nil {
		t.Fatalf("alice state: %v", err)
	}
	staked := map[tronlib.Resource]tronlib.SUN{}
	for _, s := range st.Stakes {
		staked[s.Resource] += s.Amount
	}
	if staked[tronlib.Energy] != tronlib.TRX(100) || staked[tronlib.Bandwidth] != tronlib.TRX(50) {
		t.Fatalf("stakes = %v, want Energy=100TRX Bandwidth=50TRX", staked)
	}

	// --- Delegate 10 TRX of Energy stake to bob, then undelegate -----------
	delegate, err := res.Delegate(ctx, tronlib.Energy, bob(), tronlib.TRX(10), tronlib.DelegateParams{})
	if err != nil {
		t.Fatalf("build delegate: %v", err)
	}
	signedDel, err := delegate.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedDel)

	stBob, err := cli.Account(bob()).State(ctx)
	if err != nil {
		t.Fatalf("bob state: %v", err)
	}
	if stBob.DelegatedInEnergy != tronlib.TRX(10) {
		t.Fatalf("bob DelegatedInEnergy = %v, want 10 TRX", stBob.DelegatedInEnergy)
	}
	stAlice, err := cli.Account(alice()).State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stAlice.DelegatedOutEnergy != tronlib.TRX(10) {
		t.Fatalf("alice DelegatedOutEnergy = %v, want 10 TRX", stAlice.DelegatedOutEnergy)
	}
	granted, err := res.DelegationsGrantedTo(ctx, bob())
	if err != nil {
		t.Fatalf("delegations granted: %v", err)
	}
	if len(granted) == 0 {
		t.Fatal("expected a delegation record alice->bob")
	}

	undelegate, err := res.Undelegate(ctx, tronlib.Energy, bob(), tronlib.TRX(10))
	if err != nil {
		t.Fatalf("build undelegate: %v", err)
	}
	signedUndel, err := undelegate.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedUndel)
	stBob, err = cli.Account(bob()).State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stBob.DelegatedInEnergy != 0 {
		t.Fatalf("bob DelegatedInEnergy after undelegate = %v, want 0", stBob.DelegatedInEnergy)
	}

	// Snapshot before unstaking: after the withdrawal is proven we revert
	// to restore the wall clock (see below), which also restores this
	// pre-unstake state.
	snapResp := node.call(t, map[string]any{"cmd": "admin_snapshot"})
	snapID, _ := snapResp["snapshot_id"].(float64)

	// --- Unstake 40 TRX of Energy, time-travel past cooldown, withdraw -----
	unstake, err := res.Unstake(ctx, tronlib.Energy, tronlib.TRX(40))
	if err != nil {
		t.Fatalf("build unstake: %v", err)
	}
	signedUnstake, err := unstake.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedUnstake)

	if w, err := res.Withdrawable(ctx); err != nil || w != 0 {
		t.Fatalf("withdrawable before cooldown = %v (err %v), want 0", w, err)
	}
	beforeWithdrawBal := balanceOf(t, cli, alice())

	// Build and sign the withdrawal BEFORE time-travelling: tronlib
	// builders refuse to build against a head block more than 5 minutes
	// ahead of the local clock (clock-skew guard), so after a +14d jump
	// no new transaction can be built until the clock is restored. The
	// pre-signed claim needs an expiration past the jumped head time.
	withdraw, err := res.WithdrawUnstaked(ctx)
	if err != nil {
		t.Fatalf("build withdraw: %v", err)
	}
	withdraw, err = withdraw.WithExpiration(16 * 24 * time.Hour)
	if err != nil {
		t.Fatalf("withdraw expiration: %v", err)
	}
	signedWithdraw, err := withdraw.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}

	// Time-travel via gotron's AdminService (exercised by the nodehelper
	// process over its in-process gRPC client): 14 days + 60 s, then mine
	// one block so the chain clock catches up.
	const jumpMs = 14*86400*1000 + 60_000
	inc := node.call(t, map[string]any{"cmd": "admin_increase_time", "delta_ms": jumpMs})
	if got := inc["timestamp_ms"]; got != float64(jumpMs) {
		t.Fatalf("IncreaseTime offset = %v, want %d", got, jumpMs)
	}
	node.call(t, map[string]any{"cmd": "admin_mine", "blocks": 1})

	// tronlib's Withdrawable() evaluates at wall-clock now, but the chain
	// clock just jumped 14 days — ask the node at the jumped chain time.
	msg, err := tronrpc.GetCanWithdrawUnfreezeAmount(cli.Raw(), ctx, &tronapi.CanWithdrawUnfreezeAmountRequestMessage{
		OwnerAddress: alice().Bytes(),
		Timestamp:    time.Now().Add(jumpMs * time.Millisecond).UnixMilli(),
	})
	if err != nil {
		t.Fatalf("can-withdraw at chain time: %v", err)
	}
	if got := tronlib.SUN(msg.GetAmount()); got != tronlib.TRX(40) {
		t.Fatalf("withdrawable at chain time = %v, want 40 TRX", got)
	}
	wrec := broadcast(t, cli, signedWithdraw)
	afterWithdrawBal := balanceOf(t, cli, alice())
	wantAfter := beforeWithdrawBal + tronlib.TRX(40) - wrec.Cost.Total
	if afterWithdrawBal != wantAfter {
		t.Fatalf("alice after withdraw = %v, want %v (before %v + 40TRX - cost %v)", afterWithdrawBal, wantAfter, beforeWithdrawBal, wrec.Cost.Total)
	}
	t.Logf("unstake matured and withdrew 40 TRX; cost=%v SUN", wrec.Cost.Total)

	// Restore the pre-unstake snapshot: this rolls the chain clock back
	// to wall time (snapshot includes the time offset), so tronlib
	// builders work again for the multi-sig flow below. The unstake
	// lifecycle above is already fully proven.
	node.call(t, map[string]any{"cmd": "admin_revert", "snapshot_id": uint64(snapID)})
	stRestored, err := cli.Account(alice()).State(ctx)
	if err != nil {
		t.Fatalf("state after revert: %v", err)
	}
	if len(stRestored.Unstakes) != 0 {
		t.Fatalf("unstakes after revert = %v, want none", stRestored.Unstakes)
	}

	// --- Multi-signature: 2-of-3 active permission, transfer by bob+carol ---
	acct := cli.Account(alice())
	current, err := acct.Permissions().Current(ctx)
	if err != nil {
		t.Fatalf("read permissions: %v", err)
	}
	if len(current.Owner.Keys) != 1 || current.Owner.Keys[0].Address != alice() {
		t.Fatalf("unexpected owner permission: %+v", current.Owner)
	}
	bitmap, err := tronlib.OperationsBitmap(tronlib.TypeTransfer)
	if err != nil {
		t.Fatalf("operations bitmap: %v", err)
	}
	current.Actives = []tronlib.Permission{{
		ID:        2,
		Name:      "multisig",
		Threshold: 2,
		Keys: []tronlib.PermissionKey{
			{Address: alice(), Weight: 1},
			{Address: bob(), Weight: 1},
			{Address: carol(), Weight: 1},
		},
		Operations: bitmap,
	}}
	update, err := acct.Permissions().Update(ctx, current)
	if err != nil {
		t.Fatalf("build permission update: %v", err)
	}
	signedUpdate, err := update.Sign(aliceKey)
	if err != nil {
		t.Fatalf("sign permission update: %v", err)
	}
	broadcast(t, cli, signedUpdate)

	// Verify the node now reports the 2-of-3 active permission.
	after, err := acct.Permissions().Current(ctx)
	if err != nil {
		t.Fatalf("re-read permissions: %v", err)
	}
	if len(after.Actives) != 1 || after.Actives[0].Threshold != 2 || len(after.Actives[0].Keys) != 3 {
		t.Fatalf("actives after update = %+v, want one 2-of-3", after.Actives)
	}

	// Transfer 3 TRX alice -> dave under permission 2, signed by bob and
	// carol (NEITHER is the account owner key — pure multi-sig path).
	msig, err := acct.TransferTRX(ctx, dave(), tronlib.TRX(3))
	if err != nil {
		t.Fatalf("build multisig transfer: %v", err)
	}
	withPerm, err := msig.WithPermissionID(2)
	if err != nil {
		t.Fatalf("with permission id: %v", err)
	}
	partial, err := withPerm.Sign(bobKey)
	if err != nil {
		t.Fatalf("sign bob: %v", err)
	}
	// One signature is not enough: ask the node.
	status, err := acct.Permissions().SignWeight(ctx, partial)
	if err != nil {
		t.Fatalf("sign weight (1 of 2): %v", err)
	}
	if status.Enough || status.Weight != 1 || status.Threshold != 2 {
		t.Fatalf("1-sig status = %s enough=%v weight=%d threshold=%d, want not-enough 1/2", status, status.Enough, status.Weight, status.Threshold)
	}
	full, err := partial.Sign(carolKey)
	if err != nil {
		t.Fatalf("sign carol: %v", err)
	}
	status, err = acct.Permissions().SignWeight(ctx, full)
	if err != nil {
		t.Fatalf("sign weight (2 of 2): %v", err)
	}
	if !status.Enough || status.Weight != 2 {
		t.Fatalf("2-sig status = %s enough=%v, want enough 2/2", status, status.Enough)
	}
	broadcastSolid(t, cli, full)
	if got := balanceOf(t, cli, dave()); got != tronlib.TRX(3) {
		t.Fatalf("dave balance = %v, want exactly 3 TRX after multisig transfer", got)
	}
	t.Logf("2-of-3 multisig transfer (bob+carol) delivered 3 TRX to dave")
}
