package e2e

import (
	"bytes"
	"context"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kslamph/tron-zksnark/sapling"
	zk "github.com/kslamph/tron-zksnark/shielded"
	tronlib "github.com/kslamph/tronlib/v2"
	"github.com/kslamph/tronlib/v2/shielded"
)

// loadProver reads the Sapling parameters from TRON_ZKSNARK_PARAMS, or skips.
func loadProver(t *testing.T) *sapling.Prover {
	t.Helper()
	dir := os.Getenv("TRON_ZKSNARK_PARAMS")
	if dir == "" {
		t.Skip("TRON_ZKSNARK_PARAMS is not set; it must name the directory with sapling-spend.params and sapling-output.params")
	}
	spend, err := os.ReadFile(filepath.Join(dir, "sapling-spend.params"))
	if err != nil {
		t.Fatal(err)
	}
	output, err := os.ReadFile(filepath.Join(dir, "sapling-output.params"))
	if err != nil {
		t.Fatal(err)
	}
	p, err := sapling.LoadProver(bytes.NewReader(spend), bytes.NewReader(output))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func body(a tronlib.Address) [20]byte { return [20]byte(a.Bytes()[1:]) }

// TestScenario6ShieldedTRC20 runs the life of shielded tokens on a devnet: a
// shielded pool over a TRC-20 token, minted into, transferred within and burned
// from, with proofs made by tron-zksnark and checked by the node's precompiles.
func TestScenario6ShieldedTRC20(t *testing.T) {
	prover := loadProver(t)
	_, cli := startDevnet(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	tokenAddr := deployFullToken(t, cli, aliceKey)
	token, err := cli.Token(ctx, tokenAddr)
	if err != nil {
		t.Fatal(err)
	}
	// Scaling factor 10^2: 100 token units are one note unit.
	args := append(append(make([]byte, 12), tokenAddr.Bytes()[1:]...), wordUint(2)...)
	pool := deployHex(t, cli, aliceKey, "ShieldedPool", "shieldedpool.hex", args)
	h, err := shielded.New(ctx, cli.Raw(), pool)
	if err != nil {
		t.Fatal(err)
	}
	if h.ScalingFactor().Cmp(big.NewInt(100)) != 0 {
		t.Fatalf("scaling factor %s", h.ScalingFactor())
	}
	amount, err := token.Amount("0.01") // 10,000 units, 100 in notes
	if err != nil {
		t.Fatal(err)
	}
	approve, err := token.Approve(ctx, alice(), pool, amount)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := approve.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signed)

	keyA, keyB := spendingKey(t, 1), spendingKey(t, 2)
	toA, toB := shieldedAddress(t, keyA), shieldedAddress(t, keyB)

	send := func(call *zk.Call) *shielded.Events {
		t.Helper()
		req, err := h.Tx(ctx, alice(), call)
		if err != nil {
			t.Fatal(err)
		}
		signed, err := req.Sign(aliceKey)
		if err != nil {
			t.Fatal(err)
		}
		rec := broadcast(t, cli, signed)
		events, err := h.ReceiptEvents(rec)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s: %d energy", call, rec.Cost.Energy)
		for _, nf := range call.Nullifiers() {
			if spent, err := h.IsSpent(ctx, nf); err != nil || !spent {
				t.Fatalf("nullifier spent = %v, %v", spent, err)
			}
		}
		return events
	}
	receive := func(events *shielded.Events, key zk.SpendingKey, want uint64) zk.SpendInput {
		t.Helper()
		notes, err := events.Incoming(key.IncomingViewingKey())
		if err != nil {
			t.Fatal(err)
		}
		if len(notes) != 1 || notes[0].Note.Value != want {
			t.Fatalf("received %d notes, want one of %d", len(notes), want)
		}
		path, err := h.Path(ctx, notes[0].Position)
		if err != nil {
			t.Fatal(err)
		}
		return zk.SpendInput{Note: notes[0].Note, Position: notes[0].Position, Path: path}
	}

	mint, err := zk.BuildMint(ctx, prover, zk.MintInput{
		Contract: body(pool), ScalingFactor: h.ScalingFactor(), To: toA, Value: 100, Ovk: keyA.OutgoingViewingKey(),
	})
	if err != nil {
		t.Fatal(err)
	}
	noteA := receive(send(mint), keyA, 100)

	transfer, err := zk.BuildTransfer(ctx, prover, zk.TransferInput{
		Contract: body(pool), Key: keyA, Spends: []zk.SpendInput{noteA},
		Outputs: []zk.Payment{{To: toB, Value: 60}, {To: toA, Value: 40}},
	})
	if err != nil {
		t.Fatal(err)
	}
	events := send(transfer)
	noteA, noteB := receive(events, keyA, 40), receive(events, keyB, 60)

	// Merge notes of different ages, then spend the result twice.
	merge, err := zk.BuildTransfer(ctx, prover, zk.TransferInput{
		Contract: body(pool), Key: keyA, Spends: []zk.SpendInput{noteA}, Outputs: []zk.Payment{{To: toB, Value: 40}},
	})
	if err != nil {
		t.Fatal(err)
	}
	second := receive(send(merge), keyB, 40)
	both, err := zk.BuildTransfer(ctx, prover, zk.TransferInput{
		Contract: body(pool), Key: keyB, Spends: []zk.SpendInput{noteB, second},
		Outputs: []zk.Payment{{To: toB, Value: 75}, {To: toA, Value: 25}},
	})
	if err != nil {
		t.Fatal(err)
	}
	events = send(both)
	noteA, noteB = receive(events, keyA, 25), receive(events, keyB, 75)
	again, err := h.Tx(ctx, alice(), both)
	if err != nil {
		t.Fatal(err)
	}
	if est, err := again.Simulate(ctx); err != nil || est.Code == "" {
		t.Fatalf("double spend accepted: %+v, %v", est, err)
	}

	burn := func(key zk.SpendingKey, note zk.SpendInput, value uint64, change *zk.Payment) *shielded.Events {
		t.Helper()
		call, err := zk.BuildBurn(ctx, prover, zk.BurnInput{
			Contract: body(pool), ScalingFactor: h.ScalingFactor(), Key: key, Spend: note,
			PayTo: body(bob()), Value: value, Change: change,
		})
		if err != nil {
			t.Fatal(err)
		}
		events := send(call)
		burns, err := events.OpenBurns(key.OutgoingViewingKey())
		if err != nil || len(burns) != 1 || burns[0].PayTo != bob() {
			t.Fatalf("burn record: %+v, %v", burns, err)
		}
		return events
	}
	noteB = receive(burn(keyB, noteB, 50, &zk.Payment{To: toB, Value: 25}), keyB, 25)
	burn(keyB, noteB, 25, nil)
	burn(keyA, noteA, 25, nil)

	for _, c := range []struct {
		name  string
		owner tronlib.Address
		want  int64
	}{{"pool", pool, 0}, {"recipient", bob(), 10_000}} {
		got, err := token.BalanceOf(ctx, c.owner)
		if err != nil || got.Raw().Cmp(big.NewInt(c.want)) != 0 {
			t.Errorf("%s holds %s token units, want %d (%v)", c.name, got.Raw(), c.want, err)
		}
	}
	if n, err := h.LeafCount(ctx); err != nil || n != 7 {
		t.Errorf("leaf count %d, %v", n, err)
	}
}

func spendingKey(t *testing.T, seed byte) zk.SpendingKey {
	t.Helper()
	key, err := zk.NewSpendingKey([32]byte{seed})
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func shieldedAddress(t *testing.T, key zk.SpendingKey) zk.Address {
	t.Helper()
	address, err := key.DefaultAddress()
	if err != nil {
		t.Fatal(err)
	}
	return address
}
