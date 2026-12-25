package engine

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/devchain"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

var (
	alice = testKey(0x11)
	bob   = testKey(0x22)
	ctx   = context.Background()
)

func testKey(b byte) *crypto.PrivateKey {
	k, err := crypto.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
	if err != nil {
		panic(err)
	}
	return k
}

func newDev(t *testing.T, cfg DevConfig) *DevBackend {
	t.Helper()
	if cfg.Premine == nil {
		cfg.Premine = map[tron.Address]tron.SUN{alice.Address(): 100_000_000_000}
	}
	d, err := NewDev(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func sign(t *testing.T, tx *core.Transaction, keys ...*crypto.PrivateKey) *core.Transaction {
	t.Helper()
	raw, err := proto.Marshal(tx.RawData)
	if err != nil {
		t.Fatal(err)
	}
	tx.Signature = nil
	for _, k := range keys {
		sig, err := crypto.Sign(crypto.SHA256(raw), k)
		if err != nil {
			t.Fatal(err)
		}
		tx.Signature = append(tx.Signature, sig[:])
	}
	return tx
}

func build(t *testing.T, d *DevBackend, ct core.Transaction_Contract_ContractType, msg proto.Message, opts backend.BuildTxOpts) *core.Transaction {
	t.Helper()
	tx, _, err := d.CreateTransaction(ctx, ct, msg, opts)
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

func transfer(t *testing.T, d *DevBackend, amount int64, opts backend.BuildTxOpts) *core.Transaction {
	t.Helper()
	return build(t, d, core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: alice.Address().Bytes(), ToAddress: bob.Address().Bytes(), Amount: amount,
	}, opts)
}

func broadcast(t *testing.T, d *DevBackend, tx *core.Transaction) *backend.BroadcastResult {
	t.Helper()
	r, err := d.BroadcastTransaction(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func mustAccept(t *testing.T, d *DevBackend, tx *core.Transaction) {
	t.Helper()
	if r := broadcast(t, d, tx); !r.Accepted {
		t.Fatalf("rejected: %s %s", r.Code, r.Message)
	}
}

func TestBroadcastRejectionCodes(t *testing.T) {
	d := newDev(t, DevConfig{})
	ok := sign(t, transfer(t, d, 1_000_000, backend.BuildTxOpts{}), alice)
	mustAccept(t, d, ok)
	if len(ok.Ret) != 0 {
		t.Fatal("caller's transaction was modified")
	}
	wrongRef := transfer(t, d, 1, backend.BuildTxOpts{RefBlockID: tron.BlockID{9, 9, 9, 9, 9, 9, 9, 9, 9}})
	huge := transfer(t, d, 1, backend.BuildTxOpts{Memo: make([]byte, defaultMaxTxSize)})
	for name, c := range map[string]struct {
		tx   *core.Transaction
		code api.ReturnResponseCode
	}{
		"duplicate":  {ok, api.Return_DUP_TRANSACTION_ERROR},
		"tapos":      {sign(t, wrongRef, alice), api.Return_TAPOS_ERROR},
		"signature":  {sign(t, transfer(t, d, 2, backend.BuildTxOpts{}), bob), api.Return_SIGERROR},
		"unsigned":   {transfer(t, d, 3, backend.BuildTxOpts{}), api.Return_SIGERROR},
		"expired":    {sign(t, transfer(t, d, 4, backend.BuildTxOpts{TimestampMs: 1000}), alice), api.Return_TRANSACTION_EXPIRATION_ERROR},
		"overdraft":  {sign(t, transfer(t, d, 1<<60, backend.BuildTxOpts{}), alice), api.Return_CONTRACT_VALIDATE_ERROR},
		"too big":    {sign(t, huge, alice), api.Return_TOO_BIG_TRANSACTION_ERROR},
		"no rawdata": {&core.Transaction{}, api.Return_CONTRACT_VALIDATE_ERROR},
	} {
		if r := broadcast(t, d, c.tx); r.Accepted || r.Code != c.code {
			t.Errorf("%s: accepted=%v code=%s %s", name, r.Accepted, r.Code, r.Message)
		}
	}
}

// Automine advances block time 3s per block, far ahead of the clock.
func TestManyRapidTransfersDoNotExpire(t *testing.T) {
	d := newDev(t, DevConfig{})
	for i := int64(1); i <= 40; i++ {
		mustAccept(t, d, sign(t, transfer(t, d, i*1000, backend.BuildTxOpts{}), alice))
	}
}

func TestIntervalMiningWithConcurrentReads(t *testing.T) {
	d := newDev(t, DevConfig{Strategy: devchain.StrategyInterval, BlockInterval: 5 * time.Millisecond})
	sub, err := d.SubscribePendingTxs(ctx, eventbus.PendingTxFilter{})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			case e := <-sub.C():
				_, _ = proto.Marshal(e.Tx) // must not race with mining
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				_, _ = d.GetAccount(ctx, alice.Address(), false)
				_, _ = d.GetAccountResource(ctx, alice.Address())
				_, _ = d.ListWitnesses(ctx, false)
				_, _ = d.ChainParameters(ctx)
			}
		}
	}()
	d.Start()
	var last *core.Transaction
	for i := int64(1); i <= 20; i++ {
		last = sign(t, transfer(t, d, i*1000, backend.BuildTxOpts{}), alice)
		mustAccept(t, d, last)
	}
	id := tron.TxID(crypto.SHA256(mustMarshal(t, last.RawData)))
	for deadline := time.Now().Add(5 * time.Second); ; {
		if _, err := d.TransactionInfoByID(ctx, id, false); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("not mined")
		}
		time.Sleep(time.Millisecond)
	}
	close(done)
	wg.Wait()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.GetAccount(ctx, alice.Address(), false); !errors.Is(err, backend.ErrRejected) {
		t.Fatalf("after close: %v", err)
	}
	if _, err := d.NowBlock(ctx, false); !errors.Is(err, backend.ErrRejected) {
		t.Fatalf("block read after close: %v", err)
	}
	if _, err := d.BlocksByRange(ctx, 0, 1); !errors.Is(err, backend.ErrRejected) {
		t.Fatalf("range read after close: %v", err)
	}
}

func mustMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Re-mining a reverted mempool must not rewrite an already published block.
func TestPublishedBlocksAreNotMutated(t *testing.T) {
	d := newDev(t, DevConfig{Strategy: devchain.StrategyManual})
	mustAccept(t, d, sign(t, transfer(t, d, 1000, backend.BuildTxOpts{}), alice))
	snap, err := d.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first, err := d.Mine(ctx, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	published, err := d.BlockByNum(ctx, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Revert(ctx, snap); err != nil {
		t.Fatal(err)
	}
	if err := d.SetChainParameter(ctx, "TRANSACTION_FEE", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Mine(ctx, 1, 0); err != nil {
		t.Fatal(err)
	}
	for _, b := range []*core.Block{first, published} {
		if err := follower.ValidateTxTrieRoot(b); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRangeReadsDuringRevert(t *testing.T) {
	d := newDev(t, DevConfig{})
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			snap, err := d.Snapshot(ctx)
			if err == nil {
				_, err = d.Mine(ctx, 3, 0)
			}
			if err == nil {
				err = d.Revert(ctx, snap)
			}
			if err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for range 200 {
		if _, err := d.BlocksByRange(ctx, 0, 10); err != nil {
			t.Error(err)
			break
		}
		if _, err := d.GetLogs(ctx, backend.LogQuery{ToBlock: backend.LatestBlock}); err != nil {
			t.Error(err)
			break
		}
	}
	close(done)
	wg.Wait()
}

func TestSolidLagAndNotFound(t *testing.T) {
	d := newDev(t, DevConfig{SolidLag: 2})
	tx := sign(t, transfer(t, d, 1000, backend.BuildTxOpts{}), alice)
	mustAccept(t, d, tx)
	id := tron.TxID(crypto.SHA256(mustMarshal(t, tx.RawData)))
	check := func(name string, err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", name, err, want)
		}
	}
	_, err := d.BlockByNum(ctx, 1, true)
	check("unsolid block", err, backend.ErrNotFound)
	_, err = d.TransactionByID(ctx, id, true)
	check("unsolid tx", err, backend.ErrNotFound)
	_, err = d.TransactionInfoByID(ctx, id, true)
	check("unsolid info", err, backend.ErrNotFound)
	_, err = d.TransactionInfosByBlockNum(ctx, 1, true)
	check("unsolid block infos", err, backend.ErrNotFound)
	_, err = d.GetAccount(ctx, alice.Address(), true)
	check("unsolid account", err, backend.ErrNotFound)
	_, err = d.ListWitnesses(ctx, true)
	check("unsolid witnesses", err, backend.ErrNotFound)
	_, err = d.ListAssetIssues(ctx, true)
	check("unsolid assets", err, backend.ErrNotFound)
	_, err = d.GetReward(ctx, alice.Address(), true)
	check("unsolid reward", err, backend.ErrNotFound)
	_, err = d.GetBrokerage(ctx, alice.Address(), true)
	check("unsolid brokerage", err, backend.ErrNotFound)
	_, err = d.PriceHistory(ctx, backend.EnergyPrice, true)
	check("unsolid prices", err, backend.ErrNotFound)
	_, err = d.PriceHistory(ctx, backend.EnergyPrice, false)
	check("head prices", err, nil)
	if _, err := d.Mine(ctx, 2, 0); err != nil {
		t.Fatal(err)
	}
	_, err = d.TransactionByID(ctx, id, true)
	check("solid tx", err, nil)

	nobody := testKey(0x66).Address()
	_, err = d.GetAccount(ctx, nobody, false)
	check("account", err, backend.ErrNotFound)
	_, err = d.GetContract(ctx, nobody)
	check("contract", err, backend.ErrNotFound)
	_, err = d.GetStorageAt(ctx, nobody, tron.Hash{})
	check("storage", err, backend.ErrNotFound)
	_, err = d.BlockByNum(ctx, 99, false)
	check("block", err, backend.ErrNotFound)
	_, err = d.BlockByID(ctx, tron.BlockID{1})
	check("block id", err, backend.ErrNotFound)
	_, err = d.TransactionByID(ctx, tron.TxID{1}, false)
	check("tx", err, backend.ErrNotFound)
	_, err = d.GetAssetIssueByID(ctx, "1000001", false)
	check("asset", err, backend.ErrNotFound)
	_, err = d.GetProposalByID(ctx, 1)
	check("proposal", err, backend.ErrNotFound)
	_, err = d.TriggerConstantContract(ctx, &core.TriggerSmartContract{ContractAddress: nobody.Bytes()}, backend.CallOpts{})
	check("call to non-contract", err, backend.ErrContractValidate)
}

func TestListingsAndDelegation(t *testing.T) {
	d := newDev(t, DevConfig{Premine: map[tron.Address]tron.SUN{
		alice.Address(): 100_000_000_000, bob.Address(): 100_000_000_000,
	}})
	a, b := alice.Address(), bob.Address()
	do := func(k *crypto.PrivateKey, ct core.Transaction_Contract_ContractType, msg proto.Message) {
		t.Helper()
		mustAccept(t, d, sign(t, build(t, d, ct, msg, backend.BuildTxOpts{}), k))
	}
	do(alice, core.Transaction_Contract_FreezeBalanceV2Contract, &core.FreezeBalanceV2Contract{
		OwnerAddress: a.Bytes(), FrozenBalance: 10_000_000, Resource: core.ResourceCode_ENERGY,
	})
	do(alice, core.Transaction_Contract_DelegateResourceContract, &core.DelegateResourceContract{
		OwnerAddress: a.Bytes(), ReceiverAddress: b.Bytes(), Balance: 4_000_000, Resource: core.ResourceCode_ENERGY,
	})
	do(alice, core.Transaction_Contract_AssetIssueContract, &core.AssetIssueContract{
		OwnerAddress: a.Bytes(), Name: []byte("Gold"), Abbr: []byte("G"), TotalSupply: 100, TrxNum: 1, Num: 1,
		StartTime: 4_000_000_000_000, EndTime: 4_100_000_000_000, Url: []byte("x"),
	})
	do(bob, core.Transaction_Contract_WitnessCreateContract, &core.WitnessCreateContract{
		OwnerAddress: b.Bytes(), Url: []byte("https://bob"),
	})
	do(bob, core.Transaction_Contract_ProposalCreateContract, &core.ProposalCreateContract{
		OwnerAddress: b.Bytes(), Parameters: map[int64]int64{11: 420},
	})

	list, err := d.GetDelegatedResourceV2(ctx, a, b, false)
	if err != nil || len(list.DelegatedResource) != 1 || list.DelegatedResource[0].FrozenBalanceForEnergy != 4_000_000 {
		t.Fatalf("delegation %v %v", list, err)
	}
	idx, err := d.GetDelegatedResourceAccountIndexV2(ctx, b, false)
	if err != nil || len(idx.FromAccounts) != 1 || len(idx.ToAccounts) != 0 {
		t.Fatalf("index %v %v", idx, err)
	}
	if n, err := d.GetCanDelegatedMaxSize(ctx, a, 1, false); err != nil || n != 6_000_000 {
		t.Fatalf("delegatable %d %v", n, err)
	}
	if n, err := d.GetAvailableUnfreezeCount(ctx, a, false); err != nil || n != 32 {
		t.Fatalf("unfreeze slots %d %v", n, err)
	}
	assets, err := d.ListAssetIssues(ctx, false)
	if err != nil || len(assets) != 1 || string(assets[0].Name) != "Gold" {
		t.Fatalf("assets %v %v", assets, err)
	}
	ws, err := d.ListWitnesses(ctx, false)
	if err != nil || len(ws) != 2 || ws[1].Url != "https://bob" {
		t.Fatalf("witnesses %v %v", ws, err)
	}
	ps, err := d.ListProposals(ctx)
	if err != nil || len(ps) != 1 || ps[0].Parameters[11] != 420 {
		t.Fatalf("proposals %v %v", ps, err)
	}
}

func TestSignWeight(t *testing.T) {
	d := newDev(t, DevConfig{})
	tx := transfer(t, d, 1000, backend.BuildTxOpts{})
	for name, c := range map[string]struct {
		keys []*crypto.PrivateKey
		code api.TransactionSignWeight_ResultResponseCode
		n    int
	}{
		"unsigned": {nil, api.TransactionSignWeight_Result_NOT_ENOUGH_PERMISSION, 0},
		"owner":    {[]*crypto.PrivateKey{alice}, api.TransactionSignWeight_Result_ENOUGH_PERMISSION, 1},
		"stranger": {[]*crypto.PrivateKey{bob}, api.TransactionSignWeight_Result_PERMISSION_ERROR, 0},
		"twice":    {[]*crypto.PrivateKey{alice, alice}, api.TransactionSignWeight_Result_PERMISSION_ERROR, 0},
	} {
		signed := sign(t, proto.Clone(tx).(*core.Transaction), c.keys...)
		w, err := d.GetTransactionSignWeight(ctx, signed)
		if err != nil {
			t.Fatal(err)
		}
		if w.Result.Code != c.code || len(w.ApprovedList) != c.n || int(w.CurrentWeight) != c.n {
			t.Errorf("%s: %s weight=%d", name, w.Result.Code, w.CurrentWeight)
		}
	}
	l, err := d.GetTransactionApprovedList(ctx, sign(t, tx, alice))
	if err != nil || len(l.ApprovedList) != 1 || !bytes.Equal(l.ApprovedList[0], alice.Address().Bytes()) {
		t.Fatalf("approved %v %v", l, err)
	}
}

func TestPebbleDataDirKeepsBalances(t *testing.T) {
	dir := t.TempDir()
	d := newDev(t, DevConfig{DataDir: dir})
	mustAccept(t, d, sign(t, transfer(t, d, 5_000_000, backend.BuildTxOpts{}), alice))
	before, err := d.GetAccount(ctx, alice.Address(), false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Snapshot(ctx); !errors.Is(err, backend.ErrRejected) {
		t.Fatalf("snapshot with data dir: %v", err)
	}
	mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_WitnessCreateContract, &core.WitnessCreateContract{
		OwnerAddress: alice.Address().Bytes(), Url: []byte("https://alice"),
	}, backend.BuildTxOpts{}), alice))
	if before, err = d.GetAccount(ctx, alice.Address(), false); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	again := newDev(t, DevConfig{DataDir: dir}) // premine must not reapply
	after, err := again.GetAccount(ctx, alice.Address(), false)
	if err != nil || after.Balance != before.Balance {
		t.Fatalf("balance %d -> %d, %v", before.GetBalance(), after.GetBalance(), err)
	}
	// The history these are derived from survives.
	if ws, err := again.ListWitnesses(ctx, false); err != nil || len(ws) != 2 || ws[1].Url != "https://alice" {
		t.Fatalf("witnesses after restart: %v %v", ws, err)
	}
	if _, err := again.ListProposals(ctx); err != nil {
		t.Fatalf("proposals after restart: %v", err)
	}
	if _, err := again.GetDelegatedResourceAccountIndexV2(ctx, alice.Address(), false); err != nil {
		t.Fatalf("delegation index after restart: %v", err)
	}
	if _, err := again.ListAssetIssues(ctx, false); err != nil {
		t.Fatalf("assets after restart: %v", err)
	}
}

// A fresh devnet must report the chain parameters the actuator actually
// charges with (java-tron always reports its full dynamic property set).
// Clients pricing transactions (GetBandwidthPrices, fee reads) reject a
// missing entry as bad metadata instead of assuming a zero price.
func TestChainParametersReportChargedDefaults(t *testing.T) {
	d := newDev(t, DevConfig{})
	list, err := d.ChainParameters(ctx)
	if err != nil {
		t.Fatal(err)
	}
	params := map[string]int64{}
	for _, p := range list {
		params[p.GetKey()] = p.GetValue()
	}
	want := map[string]int64{
		"getEnergyFee":                  100,
		"getTransactionFee":             1000,
		"getMemoFee":                    1000,
		"getUpdateAccountPermissionFee": 100_000_000,
		"getMultiSignFee":               1_000_000,
		"getUnfreezeDelayDays":          14,
	}
	for k, v := range want {
		if got, ok := params[k]; !ok || got != v {
			t.Fatalf("param %s = %d (present=%v), want %d; all=%v", k, got, ok, v, params)
		}
	}

	// An explicitly configured parameter wins over the synthesized default.
	d2 := newDev(t, DevConfig{ChainParameters: map[string]int64{"getTransactionFee": 777}})
	list, err = d2.ChainParameters(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range list {
		if p.GetKey() == "getTransactionFee" && p.GetValue() != 777 {
			t.Fatalf("configured getTransactionFee = %d, want 777", p.GetValue())
		}
	}
}
