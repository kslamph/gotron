package engine

import (
	"crypto/sha256"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/devchain"
	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// longLived outlives the test's time jumps.
func longLived(d *DevBackend) backend.BuildTxOpts {
	return backend.BuildTxOpts{ExpirationMs: d.chain.ClockMs() + 100*86_400_000}
}

func closeDev(t *testing.T, d *DevBackend) {
	t.Helper()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func head(t *testing.T, d *DevBackend) *core.Block {
	t.Helper()
	b, err := d.NowBlock(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func balance(t *testing.T, d *DevBackend, a tron.Address) int64 {
	t.Helper()
	acc, err := d.GetAccount(ctx, a, false)
	if err != nil {
		t.Fatal(err)
	}
	return acc.Balance
}

// deployLogger deploys a contract whose creation code emits one LOG0.
func deployLogger(t *testing.T, d *DevBackend) *core.Transaction {
	t.Helper()
	tx := sign(t, build(t, d, core.Transaction_Contract_CreateSmartContract, &core.CreateSmartContract{
		OwnerAddress: alice.Address().Bytes(),
		NewContract: &core.SmartContract{
			OriginAddress: alice.Address().Bytes(),
			// LOG0, then return one zero byte as the runtime code
			Bytecode: []byte{0x60, 0x00, 0x60, 0x00, 0xa0,
				0x60, 0x00, 0x60, 0x00, 0x53, 0x60, 0x01, 0x60, 0x00, 0xf3},
			Abi:               &core.SmartContract_ABI{Entrys: []*core.SmartContract_ABI_Entry{{Name: "f"}}},
			OriginEnergyLimit: 10_000_000,
		},
	}, backend.BuildTxOpts{FeeLimit: 1_000_000_000}), alice)
	mustAccept(t, d, tx)
	return tx
}

func TestRestartContinuesChain(t *testing.T) {
	dir := t.TempDir()
	d := newDev(t, DevConfig{DataDir: dir, SolidLag: 1})
	deploy := deployLogger(t, d)
	deployID := actuator.TxIDOf(deploy)
	info, err := d.TransactionInfoByID(ctx, deployID, false)
	if err != nil || len(info.Log) != 1 {
		t.Fatalf("deploy receipt %v %v", info, err)
	}
	contract, err := tron.AddressFromBytes(info.ContractAddress)
	if err != nil {
		t.Fatal(err)
	}
	mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_FreezeBalanceV2Contract, &core.FreezeBalanceV2Contract{
		OwnerAddress: alice.Address().Bytes(), FrozenBalance: 10_000_000,
	}, backend.BuildTxOpts{}), alice))
	mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_UnfreezeBalanceV2Contract, &core.UnfreezeBalanceV2Contract{
		OwnerAddress: alice.Address().Bytes(), UnfreezeBalance: 4_000_000,
	}, backend.BuildTxOpts{}), alice))
	mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_WitnessCreateContract, &core.WitnessCreateContract{
		OwnerAddress: alice.Address().Bytes(), Url: []byte("https://alice"),
	}, backend.BuildTxOpts{}), alice))
	propose := func(d *DevBackend, value int64) {
		mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_ProposalCreateContract, &core.ProposalCreateContract{
			OwnerAddress: alice.Address().Bytes(), Parameters: map[int64]int64{11: value},
		}, backend.BuildTxOpts{}), alice))
	}
	propose(d, 420)

	const jump = 15 * 86_400_000
	if total, err := d.IncreaseTime(ctx, jump); err != nil || total != jump {
		t.Fatal(total, err)
	}
	if _, err := d.Mine(ctx, 2, 0); err != nil {
		t.Fatal(err)
	}
	// Admin changes after the last block, with no block to carry them.
	carol := testKey(0x33).Address()
	if err := d.SetAccountBalance(ctx, carol, 777); err != nil {
		t.Fatal(err)
	}
	if err := d.SetChainParameter(ctx, "energyFee", 55); err != nil {
		t.Fatal(err)
	}
	if _, err := d.IncreaseTime(ctx, 1000); err != nil {
		t.Fatal(err)
	}

	before := head(t, d)
	genesis, chainID, solid := d.GenesisBlockID(), d.ChainID(), d.chain.SolidHeight()
	clock := d.chain.ClockMs()
	preRef := build(t, d, core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: alice.Address().Bytes(), ToAddress: bob.Address().Bytes(), Amount: 9,
	}, longLived(d))
	aliceBal := balance(t, d, alice.Address())
	closeDev(t, d)

	// Repeated restarts, the later ones with a different witness key.
	for i, cfg := range []DevConfig{
		{DataDir: dir, SolidLag: 1},
		{DataDir: dir, SolidLag: 1, WitnessKey: bob, GenesisTimestamp: d.chainGenesisTs(t)},
		{DataDir: dir, SolidLag: 1},
	} {
		cfg.Premine = map[tron.Address]tron.SUN{alice.Address(): 1, carol: 1}
		d = newDev(t, cfg)
		if d.GenesisBlockID() != genesis || d.ChainID() != chainID {
			t.Fatalf("restart %d: genesis %x chain %d", i, d.GenesisBlockID(), d.ChainID())
		}
		if i == 0 {
			if !proto.Equal(head(t, d), before) || d.chain.SolidHeight() != solid {
				t.Fatalf("head %v solid %d", head(t, d), d.chain.SolidHeight())
			}
			if got := d.chain.ClockMs(); got < clock || got < blockTs(before)+3000 {
				t.Fatalf("clock went back: %d -> %d", clock, got)
			}
			if balance(t, d, alice.Address()) != aliceBal || balance(t, d, carol) != 777 {
				t.Fatal("balances changed")
			}
			if fee := d.energyFee(); fee != 55 || d.db.EnergyFee() != 55 {
				t.Fatalf("energy fee %d", fee)
			}
			got, err := d.TransactionByID(ctx, deployID, false)
			if err != nil || actuator.TxIDOf(got) != deployID {
				t.Fatal("old transaction", err)
			}
			gotInfo, err := d.TransactionInfoByID(ctx, deployID, true)
			if err != nil || !proto.Equal(gotInfo, info) {
				t.Fatal("old receipt", err)
			}
			infos, err := d.TransactionInfosByBlockNum(ctx, info.BlockNumber, false)
			if err != nil || len(infos) != 1 {
				t.Fatal("old block receipts", infos, err)
			}
			logs, err := d.GetLogs(ctx, backend.LogQuery{ToBlock: backend.LatestBlock})
			if err != nil || len(logs) != 1 || logs[0].TxID != deployID {
				t.Fatal("old logs", logs, err)
			}
			if n := abiEntries(t, d, contract); n != 1 {
				t.Fatalf("ABI entries %d", n)
			}
			// The unfreeze matured before the restart stays matured.
			if got, err := d.GetCanWithdrawUnfreezeAmount(ctx, alice.Address(), 0, false); err != nil || got != 4_000_000 {
				t.Fatalf("withdrawable %d %v", got, err)
			}
			mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_WithdrawExpireUnfreezeContract,
				&core.WithdrawExpireUnfreezeContract{OwnerAddress: alice.Address().Bytes()}, backend.BuildTxOpts{}), alice))
			// A transaction referencing a pre-restart block is accepted.
			mustAccept(t, d, sign(t, preRef, alice))
			// Proposal IDs continue.
			propose(d, 421)
			if ps, err := d.ListProposals(ctx); err != nil || len(ps) != 2 || ps[1].ProposalId != ps[0].ProposalId+1 {
				t.Fatal("proposals", ps, err)
			}
			if total, err := d.IncreaseTime(ctx, 0); err != nil || total != jump+1000 {
				t.Fatalf("offset %d %v", total, err)
			}
		}
		prev := head(t, d)
		_, parent := d.chain.Head()
		next, err := d.Mine(ctx, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		raw := next.BlockHeader.RawData
		if raw.Number != height(prev)+1 || string(raw.ParentHash) != string(parent[:]) || raw.Timestamp < blockTs(prev)+3000 {
			t.Fatalf("restart %d: next block %v after %v", i, raw, prev.BlockHeader.RawData)
		}
		signer := d.witness
		if string(raw.WitnessAddress) != string(signer.Bytes()) || (i == 1) != (signer == bob.Address()) {
			t.Fatalf("restart %d: signer %x", i, raw.WitnessAddress)
		}
		if i == 2 {
			// The original signer, the interim one and the created witness.
			if ws, err := d.ListWitnesses(ctx, false); err != nil || len(ws) != 3 {
				t.Fatal("witnesses", ws, err)
			}
		}
		closeDev(t, d)
	}
}

func blockTs(b *core.Block) int64 { return b.GetBlockHeader().GetRawData().GetTimestamp() }

func (d *DevBackend) chainGenesisTs(t *testing.T) int64 {
	t.Helper()
	b, err := d.chain.BlockByNum(0)
	if err != nil {
		t.Fatal(err)
	}
	return blockTs(b)
}

func copyDir(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	for name, data := range readDir(t, src) {
		p := filepath.Join(dst, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

func readDir(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	err := filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		out[strings.TrimPrefix(p, dir)] = data
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func digest(t *testing.T, dir string) map[string][32]byte {
	t.Helper()
	out := map[string][32]byte{}
	for name, data := range readDir(t, dir) {
		out[name] = sha256.Sum256(data)
	}
	return out
}

// A copy taken without closing is what a killed process leaves behind.
func TestCrashLeavesConsistentChain(t *testing.T) {
	dir := t.TempDir()
	d := newDev(t, DevConfig{DataDir: dir})
	check := func() {
		t.Helper()
		again := newDev(t, DevConfig{DataDir: copyDir(t, dir)})
		if !proto.Equal(head(t, again), head(t, d)) {
			t.Fatalf("head %v, want %v", head(t, again), head(t, d))
		}
		for _, a := range []tron.Address{alice.Address(), bob.Address()} {
			want, err := d.GetAccount(ctx, a, false)
			if errors.Is(err, backend.ErrNotFound) {
				continue
			}
			if got := balance(t, again, a); got != want.GetBalance() {
				t.Fatalf("balance %d, want %d", got, want.GetBalance())
			}
		}
		if _, err := again.Mine(ctx, 1, 0); err != nil {
			t.Fatal(err)
		}
		closeDev(t, again)
	}
	check() // genesis only
	mustAccept(t, d, sign(t, transfer(t, d, 5_000_000, backend.BuildTxOpts{}), alice))
	check()
	if err := d.SetAccountBalance(ctx, bob.Address(), 123); err != nil {
		t.Fatal(err)
	}
	check()
}

// A database without any row (killed before genesis) is a new directory.
func TestEmptyDatabaseIsNew(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	d := newDev(t, DevConfig{DataDir: dir})
	if got := balance(t, d, alice.Address()); got != 100_000_000_000 {
		t.Fatalf("premine %d", got)
	}
}

func TestRefusedDataDirs(t *testing.T) {
	// The old layout: state committed with no chain records.
	legacy := t.TempDir()
	s, err := state.NewPebble(legacy, state.Options{BlockTimestampMs: 1})
	if err != nil {
		t.Fatal(err)
	}
	s.CreateAccount(stateAddr(alice.Address()))
	if err := s.CommitBlock(3); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	future := t.TempDir()
	db, err := pebble.Open(future, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("x/version"), []byte{0, 0, 0, 0, 0, 0, 0, 2}, pebble.Sync); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	chain := t.TempDir()
	closeDev(t, newDev(t, DevConfig{DataDir: chain, GenesisTimestamp: 1_700_000_000_000}))

	for _, c := range []struct {
		cfg  DevConfig
		want error
		// untouched: refused before the database is opened for writing.
		untouched bool
	}{
		{DevConfig{DataDir: legacy}, devchain.ErrLegacyDataDir, true},
		{DevConfig{DataDir: future}, devchain.ErrInvalidConfig, true},
		{DevConfig{DataDir: chain, GenesisTimestamp: 1_600_000_000_000}, devchain.ErrInvalidConfig, false},
	} {
		before := digest(t, c.cfg.DataDir)
		if _, err := NewDev(c.cfg); !errors.Is(err, c.want) {
			t.Fatalf("%s: %v", c.want, err)
		}
		if c.untouched {
			after := digest(t, c.cfg.DataDir)
			if len(before) != len(after) {
				t.Fatalf("files changed: %d -> %d", len(before), len(after))
			}
			for name, sum := range before {
				if after[name] != sum {
					t.Fatalf("%s changed", name)
				}
			}
		}
	}
	// The stored genesis timestamp itself is accepted.
	closeDev(t, newDev(t, DevConfig{DataDir: chain, GenesisTimestamp: 1_700_000_000_000}))
}

func TestSecondOpenerFails(t *testing.T) {
	if dir := os.Getenv("GOTRON_SECOND_OPENER"); dir != "" {
		_, err := NewDev(DevConfig{DataDir: dir})
		if err == nil || !strings.Contains(err.Error(), "another node") {
			t.Fatalf("second process: %v", err)
		}
		return
	}
	dir := t.TempDir()
	d := newDev(t, DevConfig{DataDir: dir})
	if _, err := NewDev(DevConfig{DataDir: dir}); err == nil {
		t.Fatal("second opener in this process succeeded")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestSecondOpenerFails$", "-test.v")
	cmd.Env = append(os.Environ(), "GOTRON_SECOND_OPENER="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	mustAccept(t, d, sign(t, transfer(t, d, 1000, backend.BuildTxOpts{}), alice))
}

func TestRestartMergesChainParameters(t *testing.T) {
	dir := t.TempDir()
	open := func(fee int64, params map[string]int64) *DevBackend {
		t.Helper()
		d, err := NewDev(DevConfig{DataDir: dir, EnergyFee: fee, ChainParameters: params})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	want := func(d *DevBackend, memo, create, energy int64) {
		t.Helper()
		m, c, e := d.param(-1, "MEMO_FEE"), d.param(-1, "CREATE_ACCOUNT_FEE"), d.param(-1, "energyFee")
		if m != memo || c != create || e != energy {
			t.Fatalf("memo %d create %d energy %d, want %d %d %d", m, c, e, memo, create, energy)
		}
	}
	d := open(0, map[string]int64{"MEMO_FEE": 1})
	for k, v := range map[string]int64{"CREATE_ACCOUNT_FEE": 7, "energyFee": 55} {
		if err := d.SetChainParameter(t.Context(), k, v); err != nil {
			t.Fatal(err)
		}
	}
	closeDev(t, d)

	// Configured keys win; those set at run time survive.
	d = open(0, map[string]int64{"MEMO_FEE": 2})
	want(d, 2, 7, 55)
	if _, err := d.Mine(t.Context(), 1, 0); err != nil { // stores them
		t.Fatal(err)
	}
	closeDev(t, d)
	d = open(80, nil)
	want(d, 2, 7, 80)
	closeDev(t, d)
}
