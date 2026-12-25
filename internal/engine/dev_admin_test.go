package engine

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/devchain"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

var carol = testKey(0x33)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func headTs(t *testing.T, d *DevBackend) int64 {
	t.Helper()
	return head(t, d).GetBlockHeader().GetRawData().GetTimestamp()
}

func mine(t *testing.T, d *DevBackend) *core.Block {
	t.Helper()
	b, err := d.Mine(ctx, 1, 0)
	must(t, err)
	return b
}

func send(t *testing.T, d *DevBackend, req backend.SendTxRequest) tron.TxID {
	t.Helper()
	id, err := d.SendTransaction(ctx, req)
	must(t, err)
	return id
}

func receipt(t *testing.T, d *DevBackend, id tron.TxID) *core.TransactionInfo {
	t.Helper()
	info, err := d.TransactionInfoByID(ctx, id, false)
	must(t, err)
	if info.GetResult() != core.TransactionInfo_SUCESS {
		t.Fatalf("receipt failed: %s", info.GetResMessage())
	}
	return info
}

func view(t *testing.T, d *DevBackend, contract tron.Address) []byte {
	t.Helper()
	r, err := d.TriggerConstantContract(ctx, &core.TriggerSmartContract{
		OwnerAddress: alice.Address().Bytes(), ContractAddress: contract.Bytes(),
	}, backend.CallOpts{})
	must(t, err)
	must(t, r.Err())
	return r.ReturnData
}

// returnsSlot0 is runtime code returning storage word 0.
var returnsSlot0 = []byte{0x60, 0x00, 0x54, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}

// storesCalldata is runtime code writing the first calldata word to slot 0.
var storesCalldata = []byte{0x60, 0x00, 0x35, 0x60, 0x00, 0x55, 0x00}

// creationOf is creation code returning runtime.
func creationOf(runtime []byte) []byte {
	n := byte(len(runtime))
	return append([]byte{0x60, n, 0x60, 0x0c, 0x60, 0x00, 0x39, 0x60, n, 0x60, 0x00, 0xf3}, runtime...)
}

func word(b byte) (h tron.Hash) { h[31] = b; return h }

func TestNextBlockTimestamp(t *testing.T) {
	d := newDev(t, DevConfig{})
	mine(t, d)
	for _, ts := range []int64{0, headTs(t, d) - 1000, headTs(t, d)} {
		if err := d.SetNextBlockTimestamp(ctx, ts); !errors.Is(err, backend.ErrInvalidArgument) {
			t.Fatalf("timestamp %d: %v", ts, err)
		}
	}
	want := headTs(t, d) + 10*86_400_000
	must(t, d.SetNextBlockTimestamp(ctx, want))
	// A transaction built now must still be valid in that block.
	mustAccept(t, d, sign(t, transfer(t, d, 1_000_000, backend.BuildTxOpts{}), alice))
	if got := headTs(t, d); got != want {
		t.Fatalf("timestamp %d, want %d", got, want)
	}
	// Later blocks continue from it, and only the next one was fixed.
	mine(t, d)
	if got := headTs(t, d); got <= want || got > want+60_000 {
		t.Fatalf("following block %d, want just after %d", got, want)
	}
	if d.chain.ClockMs() < want {
		t.Fatal("clock did not move")
	}
	if total, err := d.IncreaseTime(ctx, 1000); err != nil || total != 1000 {
		t.Fatalf("IncreaseTime offset = %d, %v; the timestamp must not count", total, err)
	}
}

func TestRevertAndNextTimestamp(t *testing.T) {
	d := newDev(t, DevConfig{})
	id, err := d.Snapshot(ctx)
	must(t, err)
	before := d.chain.ClockMs()
	must(t, d.SetNextBlockTimestamp(ctx, headTs(t, d)+86_400_000))
	mine(t, d)
	must(t, d.SetNextBlockTimestamp(ctx, headTs(t, d)+86_400_000))
	must(t, d.Impersonate(ctx, carol.Address()))
	must(t, d.SetAutomine(ctx, false))
	must(t, d.Revert(ctx, id))
	if d.chain.NextBlockTimestamp() != 0 {
		t.Fatal("pending timestamp survived revert")
	}
	if now := d.chain.ClockMs(); now > before+60_000 {
		t.Fatalf("clock not restored: %d", now-before)
	}
	if on, _ := d.Automine(ctx); on || !d.impersonated[carol.Address()] {
		t.Fatal("revert changed node settings")
	}
}

func TestSetAutomine(t *testing.T) {
	d := newDev(t, DevConfig{})
	must(t, d.SetAutomine(ctx, false))
	tx := sign(t, transfer(t, d, 1_000_000, backend.BuildTxOpts{}), alice)
	mustAccept(t, d, tx)
	id := actuator.TxIDOf(tx)
	if _, err := d.TransactionInfoByID(ctx, id, false); !errors.Is(err, backend.ErrNotFound) || height(head(t, d)) != 0 {
		t.Fatalf("mined while automine off: %v", err)
	}
	mine(t, d)
	receipt(t, d, id)

	// Turning it on mines what is pending.
	held := sign(t, transfer(t, d, 2_000_000, backend.BuildTxOpts{}), alice)
	mustAccept(t, d, held)
	must(t, d.SetAutomine(ctx, true))
	receipt(t, d, actuator.TxIDOf(held))
	if on, err := d.Automine(ctx); err != nil || !on {
		t.Fatal("automine not on", err)
	}
}

func TestSetAutomineReplacesIntervalMining(t *testing.T) {
	d := newDev(t, DevConfig{Strategy: devchain.StrategyInterval, BlockInterval: 5 * time.Millisecond})
	d.Start()
	must(t, d.SetAutomine(ctx, true))
	must(t, d.SetAutomine(ctx, false))
	tx := sign(t, transfer(t, d, 1_000_000, backend.BuildTxOpts{}), alice)
	mustAccept(t, d, tx)
	time.Sleep(50 * time.Millisecond)
	if d.chain.MempoolSize() != 1 {
		t.Fatal("interval mining still active")
	}
}

func TestSetCodeAndStorage(t *testing.T) {
	d := newDev(t, DevConfig{})
	c := testKey(0x44).Address()
	must(t, d.SetCode(ctx, c, returnsSlot0))
	must(t, d.SetStorageAt(ctx, c, tron.Hash{}, word(7)))
	if got := view(t, d, c); got[31] != 7 {
		t.Fatalf("call returned %x", got)
	}
	if v, err := d.GetStorageAt(ctx, c, tron.Hash{}); err != nil || v != word(7) {
		t.Fatal(v, err)
	}
	// Replacing the code updates the code and its hash.
	must(t, d.SetCode(ctx, c, storesCalldata))
	if h := d.db.GetCodeHash(stateAddr(c)); h == (d.db.GetCodeHash(stateAddr(alice.Address()))) {
		t.Fatal("stale code hash")
	}
	w := word(9)
	receipt(t, d, send(t, d, sendFrom(t, d, carol.Address(), &c, 0, w[:])))
	if v, _ := d.GetStorageAt(ctx, c, tron.Hash{}); v != word(9) {
		t.Fatalf("slot = %x", v)
	}

	// Empty code: no longer a contract; storage stays for new code.
	must(t, d.SetCode(ctx, c, nil))
	if _, err := d.GetContract(ctx, c); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("still a contract: %v", err)
	}
	acc, err := d.GetAccount(ctx, c, false)
	if err != nil || acc.Type != core.AccountType_Normal {
		t.Fatal(acc.GetType(), err)
	}
	must(t, d.SetCode(ctx, c, returnsSlot0))
	if got := view(t, d, c); got[31] != 9 {
		t.Fatalf("storage lost: %x", got)
	}
	// Empty code on an absent account creates nothing.
	ghost := testKey(0x55).Address()
	must(t, d.SetCode(ctx, ghost, nil))
	if _, err := d.GetAccount(ctx, ghost, false); !errors.Is(err, backend.ErrNotFound) {
		t.Fatal(err)
	}
}

// sendFrom funds and impersonates from, then describes a request.
func sendFrom(t *testing.T, d *DevBackend, from tron.Address, to *tron.Address, value tron.SUN, data []byte) backend.SendTxRequest {
	t.Helper()
	must(t, d.SetAccountBalance(ctx, from, 100_000_000_000))
	must(t, d.Impersonate(ctx, from))
	return backend.SendTxRequest{From: from, To: to, Value: value, Data: data}
}

func TestSendTransaction(t *testing.T) {
	d := newDev(t, DevConfig{UnlockedAccounts: []tron.Address{alice.Address()}})
	bobAddr := bob.Address()

	// Unlocked.
	receipt(t, d, send(t, d, backend.SendTxRequest{From: alice.Address(), To: &bobAddr, Value: 5_000_000}))
	if got := balance(t, d, bobAddr); got != 5_000_000 {
		t.Fatalf("bob = %d", got)
	}
	if got, err := d.UnlockedAccounts(ctx); err != nil || len(got) != 1 || got[0] != alice.Address() {
		t.Fatal(got, err)
	}

	// Impersonated: deploy, then call.
	info := receipt(t, d, send(t, d, sendFrom(t, d, carol.Address(), nil, 0, creationOf(storesCalldata))))
	contract, err := tron.AddressFromBytes(info.ContractAddress)
	must(t, err)
	w := word(3)
	call := receipt(t, d, send(t, d, backend.SendTxRequest{From: carol.Address(), To: &contract, Data: w[:]}))
	if v, _ := d.GetStorageAt(ctx, contract, tron.Hash{}); v != word(3) {
		t.Fatalf("slot = %x", v)
	}
	tx, err := d.TransactionByID(ctx, tron.TxID(call.Id), false)
	must(t, err)
	if len(tx.Signature) != 0 {
		t.Fatal("signed")
	}

	// Unknown sender, and one no longer impersonated.
	must(t, d.StopImpersonating(ctx, carol.Address()))
	for _, from := range []tron.Address{bobAddr, carol.Address()} {
		to := alice.Address()
		if _, err := d.SendTransaction(ctx, backend.SendTxRequest{From: from, To: &to, Value: 1}); !errors.Is(err, backend.ErrRejected) {
			t.Fatalf("%s: %v", from.Base58(), err)
		}
	}
	// Other checks still apply.
	if _, err := d.SendTransaction(ctx, backend.SendTxRequest{From: alice.Address(), To: &bobAddr, Value: 1 << 60}); !errors.Is(err, backend.ErrContractValidate) {
		t.Fatal(err)
	}
}

// A sent transaction pays the bandwidth its signed equivalent would.
func TestSendTransactionBandwidth(t *testing.T) {
	d := newDev(t, DevConfig{UnlockedAccounts: []tron.Address{alice.Address()}})
	to := bob.Address()
	mustAccept(t, d, sign(t, transfer(t, d, 1_000_000, backend.BuildTxOpts{}), alice))
	signed := sign(t, transfer(t, d, 1_000_000, backend.BuildTxOpts{}), alice)
	mustAccept(t, d, signed)
	want := receipt(t, d, actuator.TxIDOf(signed)).Receipt.NetFee
	got := receipt(t, d, send(t, d, backend.SendTxRequest{From: alice.Address(), To: &to, Value: 1_000_000})).Receipt.NetFee
	// Expirations differ, not their encoded length.
	if got != want {
		t.Fatalf("net fee %d, signed pays %d", got, want)
	}
}

func TestSendTransactionHeld(t *testing.T) {
	d := newDev(t, DevConfig{Strategy: devchain.StrategyManual, UnlockedAccounts: []tron.Address{alice.Address()}})
	to := bob.Address()
	req := backend.SendTxRequest{From: alice.Address(), To: &to, Value: 1_000_000}
	var ids []tron.TxID
	seen := map[tron.TxID]bool{}
	for range 20 {
		id := send(t, d, req)
		if seen[id] {
			t.Fatal("duplicate txID")
		}
		seen[id] = true
		ids = append(ids, id)
	}
	snap, err := d.Snapshot(ctx)
	must(t, err)
	// A time jump within a day must not expire what is held.
	_, err = d.IncreaseTime(ctx, 3_600_000)
	must(t, err)
	mine(t, d)
	for _, id := range ids {
		receipt(t, d, id)
	}
	// Reverting restores the held transactions, still admissible unsigned.
	must(t, d.Revert(ctx, snap))
	mine(t, d)
	for _, id := range ids {
		receipt(t, d, id)
	}
}

func TestSetRewardAndWithdraw(t *testing.T) {
	d := newDev(t, DevConfig{})
	must(t, d.SetReward(ctx, alice.Address(), 12_345_678))
	if r, err := d.GetReward(ctx, alice.Address(), false); err != nil || r != 12_345_678 {
		t.Fatal(r, err)
	}
	_, err := d.IncreaseTime(ctx, 86_400_000)
	must(t, err)
	withdraw := func() (int64, int64) {
		before := balance(t, d, alice.Address())
		tx := sign(t, build(t, d, core.Transaction_Contract_WithdrawBalanceContract,
			&core.WithdrawBalanceContract{OwnerAddress: alice.Address().Bytes()}, backend.BuildTxOpts{}), alice)
		mustAccept(t, d, tx)
		info := receipt(t, d, actuator.TxIDOf(tx))
		return info.WithdrawAmount, balance(t, d, alice.Address()) - before + info.Fee
	}
	if amount, gained := withdraw(); amount != 12_345_678 || gained != amount {
		t.Fatalf("first withdrawal %d, gained %d", amount, gained)
	}
	if amount, gained := withdraw(); amount != 0 || gained != 0 {
		t.Fatalf("second withdrawal %d, gained %d", amount, gained)
	}
	if err := d.SetReward(ctx, alice.Address(), -1); !errors.Is(err, backend.ErrInvalidArgument) {
		t.Fatal(err)
	}
}

func TestControlsWithDisableAdmin(t *testing.T) {
	d := newDev(t, DevConfig{DisableAdmin: true, UnlockedAccounts: []tron.Address{alice.Address()}})
	if _, ok := d.Admin(); ok {
		t.Fatal("admin available")
	}
	to := bob.Address()
	if _, err := d.SendTransaction(ctx, backend.SendTxRequest{From: alice.Address(), To: &to, Value: 1}); !errors.Is(err, backend.ErrAdminDisabled) {
		t.Fatal(err)
	}
}

func TestControlsPersist(t *testing.T) {
	dir := t.TempDir()
	d := newDev(t, DevConfig{DataDir: dir})
	c := testKey(0x44).Address()
	gone := testKey(0x55).Address()
	must(t, d.SetCode(ctx, c, returnsSlot0))
	must(t, d.SetStorageAt(ctx, c, tron.Hash{}, word(7)))
	must(t, d.SetCode(ctx, gone, returnsSlot0))
	must(t, d.SetCode(ctx, gone, nil))
	must(t, d.SetReward(ctx, bob.Address(), 42))
	want := headTs(t, d) + 30*86_400_000
	must(t, d.SetNextBlockTimestamp(ctx, want))
	mine(t, d)
	must(t, d.SetNextBlockTimestamp(ctx, want+86_400_000))
	must(t, d.SetAutomine(ctx, false))
	closeDev(t, d)

	d = newDev(t, DevConfig{DataDir: dir})
	if got := view(t, d, c); got[31] != 7 {
		t.Fatalf("code/storage lost: %x", got)
	}
	if _, err := d.GetContract(ctx, gone); !errors.Is(err, backend.ErrNotFound) {
		t.Fatal("removed code came back", err)
	}
	if r, _ := d.GetReward(ctx, bob.Address(), false); r != 42 {
		t.Fatal("reward", r)
	}
	if on, _ := d.Automine(ctx); !on {
		t.Fatal("automine flag persisted")
	}
	mine(t, d)
	if got := headTs(t, d); got <= want || got > want+60_000 {
		t.Fatalf("time after restart %d, want just after %d", got, want)
	}
}

type forkMock struct {
	genesis, head forkfetch.BlockHeader
	contract      tron.Address
	broken        tron.Address // its contract fetch fails
}

func (m *forkMock) Account(_ context.Context, a forkfetch.Address) (*forkfetch.Account, error) {
	if a == forkfetch.Address(m.contract) {
		return &forkfetch.Account{Address: a, Type: "Contract"}, nil
	}
	return nil, forkfetch.ErrNotFound
}
func (m *forkMock) Contract(_ context.Context, a forkfetch.Address) (*forkfetch.Contract, error) {
	if a == forkfetch.Address(m.broken) {
		return nil, errors.New("upstream down")
	}
	if a == forkfetch.Address(m.contract) {
		return &forkfetch.Contract{Address: a, RuntimeCode: returnsSlot0, ConsumeUserResourcePercent: 100}, nil
	}
	return nil, forkfetch.ErrNotFound
}
func (m *forkMock) AssetIssue(context.Context, string) (*forkfetch.AssetIssue, error) {
	return nil, forkfetch.ErrNotFound
}
func (m *forkMock) ChainParameters(context.Context) (forkfetch.ChainParameters, error) {
	return forkfetch.ChainParameters{"energyFee": 100}, nil
}
func (m *forkMock) NowBlock(context.Context) (*forkfetch.BlockHeader, error) {
	h := m.head
	return &h, nil
}
func (m *forkMock) BlockByNum(_ context.Context, n uint64) (*forkfetch.BlockHeader, error) {
	h := m.head
	if n == 0 {
		h = m.genesis
	}
	return &h, nil
}

// Every remote slot reads 5.
func (m *forkMock) StorageAt(context.Context, forkfetch.Address, forkfetch.Hash) (forkfetch.Hash, error) {
	return forkfetch.Hash(word(5)), nil
}
func (m *forkMock) BlockHash(context.Context, uint64) (forkfetch.Hash, error) {
	return m.genesis.ID, nil
}

func newForkMock() *forkMock {
	now := time.Now().UnixMilli()
	return &forkMock{
		genesis:  forkfetch.BlockHeader{ID: forkfetch.Hash(sha256.Sum256([]byte("g"))), Timestamp: now - 1e9},
		head:     forkfetch.BlockHeader{Number: 100, ID: forkfetch.Hash(tron.NewBlockID(100, sha256.Sum256([]byte("h")))), Timestamp: now},
		contract: testKey(0x66).Address(),
		broken:   testKey(0x77).Address(),
	}
}

// New code on a fork must run without a storage upstream.
func TestSetCodeOnForkWithoutStorageUpstream(t *testing.T) {
	f, err := forkfetch.New(ctx, forkfetch.Config{Native: newForkMock()})
	must(t, err)
	d := newDev(t, DevConfig{Fetcher: f})
	c := testKey(0x44).Address()
	must(t, d.SetCode(ctx, c, returnsSlot0))
	if got := view(t, d, c); got[31] != 0 {
		t.Fatalf("slot = %x", got)
	}
}

func TestSendTransactionUpstreamFailure(t *testing.T) {
	for _, strategy := range []devchain.MiningStrategy{devchain.StrategyAutomine, devchain.StrategyManual} {
		m := newForkMock()
		f, err := forkfetch.New(ctx, forkfetch.Config{Native: m})
		must(t, err)
		d := newDev(t, DevConfig{Fetcher: f, Strategy: strategy})
		req := sendFrom(t, d, carol.Address(), &m.broken, 1_000_000, nil)
		before := height(head(t, d))
		if _, err := d.SendTransaction(ctx, req); !errors.Is(err, backend.ErrUpstream) {
			t.Fatalf("%s: %v", strategy, err)
		}
		if height(head(t, d)) != before || d.chain.MempoolSize() != 0 {
			t.Fatalf("%s: submitted anyway", strategy)
		}
	}
}

func TestControlsOnFork(t *testing.T) {
	m := newForkMock()
	f, err := forkfetch.New(ctx, forkfetch.Config{Native: m, Storage: m})
	must(t, err)
	d := newDev(t, DevConfig{Fetcher: f})

	// Override a slot never fetched, and one already fetched.
	must(t, d.SetStorageAt(ctx, m.contract, word(1), word(8)))
	if got := view(t, d, m.contract); got[31] != 5 {
		t.Fatalf("remote slot = %x", got)
	}
	must(t, d.SetStorageAt(ctx, m.contract, tron.Hash{}, word(7)))
	if got := view(t, d, m.contract); got[31] != 7 {
		t.Fatalf("override = %x", got)
	}
	if v, _ := d.GetStorageAt(ctx, m.contract, word(1)); v != word(8) {
		t.Fatalf("slot 1 = %x", v)
	}
	// Code override keeps the remote storage behind it.
	must(t, d.SetCode(ctx, m.contract, storesCalldata))
	info, err := d.GetContractInfo(ctx, m.contract)
	must(t, err)
	if string(info.Runtimecode) != string(storesCalldata) {
		t.Fatal("code not overridden")
	}
	if v, _ := d.GetStorageAt(ctx, m.contract, word(2)); v != word(5) {
		t.Fatalf("remote storage hidden: %x", v)
	}
	must(t, d.SetCode(ctx, m.contract, nil))
	if _, err := d.GetContractInfo(ctx, m.contract); !errors.Is(err, backend.ErrNotFound) {
		t.Fatal("remote code came back", err)
	}
	// Impersonation on a fork.
	to := bob.Address()
	receipt(t, d, send(t, d, sendFrom(t, d, carol.Address(), &to, 1_000_000, nil)))
}
