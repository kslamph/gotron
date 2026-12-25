package e2e

import (
	"testing"

	tronlib "github.com/kslamph/tronlib/v2"
)

// Scenario 4 — self-hosted fork mode E2E (gotron forking upstream gotron):
// Node A (devnet, HTTP+JSON-RPC) deploys a TRC-20 and funds Alice; Node B
// (ModeFork anchored at A via HTTP + JSON-RPC) lazily serves Alice's
// forked TRX and token balances, executes a token transfer locally, and
// the write stays 100% isolated from A.
func TestScenario4ForkMode(t *testing.T) {
	procA, cliA := startDevnet(t)
	ctx := testCtx(t)

	// Upstream state: bob deploys the token, sends Alice 500 whole tokens
	// and 7 TRX.
	tokenAddr := deployFullToken(t, cliA, bobKey)
	tokA, err := cliA.Token(ctx, tokenAddr)
	if err != nil {
		t.Fatalf("cliA.Token: %v", err)
	}
	fiveHundred, err := tokA.Whole(500)
	if err != nil {
		t.Fatal(err)
	}
	move, err := tokA.Transfer(ctx, bob(), alice(), fiveHundred)
	if err != nil {
		t.Fatalf("tokA.Transfer: %v", err)
	}
	signedMove, err := move.Sign(bobKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cliA, signedMove)

	gift, err := cliA.Account(bob()).TransferTRX(ctx, alice(), tronlib.TRX(7))
	if err != nil {
		t.Fatal(err)
	}
	signedGift, err := gift.Sign(bobKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cliA, signedGift)

	aliceTRXOnA := balanceOf(t, cliA, alice())
	aliceTokOnA, err := tokA.BalanceOf(ctx, alice())
	if err != nil {
		t.Fatal(err)
	}
	if aliceTokOnA.Raw().String() != "500000000" {
		t.Fatalf("alice tokens on A = %s raw, want 500 whole", aliceTokOnA.Raw())
	}
	t.Logf("upstream A: token %s, alice TRX=%v SUN tokens=%s", tokenAddr, aliceTRXOnA, aliceTokOnA)

	// Fork Node B anchored at A's head via HTTP (native state) + JSON-RPC
	// (contract storage).
	procB := startNodeProc(t,
		"-mode", "fork",
		"-fork-http", "http://"+procA.HTTP,
		"-fork-jsonrpc", "http://"+procA.JSONRPC,
	)
	cliB := dialTronlib(t, procB.GRPC)

	// Forked reads: TRX balance and token balance lazily fetched from A.
	if got := balanceOf(t, cliB, alice()); got != aliceTRXOnA {
		t.Fatalf("alice TRX on fork B = %v, want upstream %v", got, aliceTRXOnA)
	}
	tokB, err := cliB.Token(ctx, tokenAddr)
	if err != nil {
		t.Fatalf("cliB.Token (forked contract): %v", err)
	}
	aliceTokOnB, err := tokB.BalanceOf(ctx, alice())
	if err != nil {
		t.Fatalf("BalanceOf(alice) on fork: %v", err)
	}
	if aliceTokOnB.Raw().Cmp(aliceTokOnA.Raw()) != 0 {
		t.Fatalf("alice tokens on fork = %s raw, want upstream %s", aliceTokOnB.Raw(), aliceTokOnA.Raw())
	}
	t.Logf("fork B lazily served alice TRX=%v tokens=%s", aliceTRXOnA, aliceTokOnB)

	// Charlie exists only on the fork so far.
	if got, err := tokB.BalanceOf(ctx, charlie()); err != nil || got.Raw().String() != "0" {
		t.Fatalf("charlie tokens on B before transfer = %v err=%v, want 0", got, err)
	}

	// Execute a token transfer ON THE FORK: alice -> charlie 125 whole.
	amt125, err := tokB.Whole(125)
	if err != nil {
		t.Fatal(err)
	}
	forkMove, err := tokB.Transfer(ctx, alice(), charlie(), amt125)
	if err != nil {
		t.Fatalf("tokB.Transfer build: %v", err)
	}
	signedForkMove, err := forkMove.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	frec := broadcast(t, cliB, signedForkMove)
	t.Logf("fork transfer %s mined on B at block %d", frec.TxID, frec.BlockNum)

	charlieOnB, err := tokB.BalanceOf(ctx, charlie())
	if err != nil {
		t.Fatalf("charlie BalanceOf on B: %v", err)
	}
	if charlieOnB.Raw().String() != "125000000" {
		t.Fatalf("charlie tokens on fork = %s raw, want 125 whole", charlieOnB.Raw())
	}

	// Write isolation: upstream A sees none of it.
	charlieOnA, err := tokA.BalanceOf(ctx, charlie())
	if err != nil {
		t.Fatalf("charlie BalanceOf on A: %v", err)
	}
	if charlieOnA.Raw().String() != "0" {
		t.Fatalf("charlie tokens on UPSTREAM A = %s, want 0 (fork write leaked!)", charlieOnA.Raw())
	}
	aliceTokAAfter, err := tokA.BalanceOf(ctx, alice())
	if err != nil {
		t.Fatal(err)
	}
	if aliceTokAAfter.Raw().Cmp(aliceTokOnA.Raw()) != 0 {
		t.Fatalf("alice tokens on A changed by fork transfer: %s -> %s", aliceTokOnA.Raw(), aliceTokAAfter.Raw())
	}
	if got := balanceOf(t, cliA, alice()); got != aliceTRXOnA {
		t.Fatalf("alice TRX on A changed by fork activity: %v -> %v", aliceTRXOnA, got)
	}
	if got := balanceOf(t, cliA, charlie()); got != 0 {
		t.Fatalf("charlie TRX on A = %v, want 0", got)
	}
	t.Logf("fork isolation proven: charlie=125 whole on B, 0 on A; alice unchanged on A")
}
