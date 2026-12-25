package actuator

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pb/core"
	pkgcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

const testTS = 1_700_000_000_000

func testKey(b byte) *pkgcrypto.PrivateKey {
	raw := bytes.Repeat([]byte{b}, 32)
	k, err := pkgcrypto.PrivateKeyFromBytes(raw)
	if err != nil {
		panic(err)
	}
	return k
}

var (
	aliceKey = testKey(0x11)
	bobKey   = testKey(0x22)
	carolKey = testKey(0x33)
	daveKey  = testKey(0x44)
)

func contractTypeOf(msg proto.Message) core.Transaction_Contract_ContractType {
	switch msg.(type) {
	case *core.TransferContract:
		return core.Transaction_Contract_TransferContract
	case *core.TransferAssetContract:
		return core.Transaction_Contract_TransferAssetContract
	case *core.AccountCreateContract:
		return core.Transaction_Contract_AccountCreateContract
	case *core.AccountUpdateContract:
		return core.Transaction_Contract_AccountUpdateContract
	case *core.AccountPermissionUpdateContract:
		return core.Transaction_Contract_AccountPermissionUpdateContract
	case *core.CreateSmartContract:
		return core.Transaction_Contract_CreateSmartContract
	case *core.TriggerSmartContract:
		return core.Transaction_Contract_TriggerSmartContract
	case *core.UpdateSettingContract:
		return core.Transaction_Contract_UpdateSettingContract
	case *core.UpdateEnergyLimitContract:
		return core.Transaction_Contract_UpdateEnergyLimitContract
	case *core.ClearABIContract:
		return core.Transaction_Contract_ClearABIContract
	case *core.FreezeBalanceV2Contract:
		return core.Transaction_Contract_FreezeBalanceV2Contract
	case *core.UnfreezeBalanceV2Contract:
		return core.Transaction_Contract_UnfreezeBalanceV2Contract
	case *core.WithdrawExpireUnfreezeContract:
		return core.Transaction_Contract_WithdrawExpireUnfreezeContract
	case *core.CancelAllUnfreezeV2Contract:
		return core.Transaction_Contract_CancelAllUnfreezeV2Contract
	case *core.DelegateResourceContract:
		return core.Transaction_Contract_DelegateResourceContract
	case *core.UnDelegateResourceContract:
		return core.Transaction_Contract_UnDelegateResourceContract
	case *core.FreezeBalanceContract:
		return core.Transaction_Contract_FreezeBalanceContract
	case *core.UnfreezeBalanceContract:
		return core.Transaction_Contract_UnfreezeBalanceContract
	case *core.VoteWitnessContract:
		return core.Transaction_Contract_VoteWitnessContract
	case *core.WithdrawBalanceContract:
		return core.Transaction_Contract_WithdrawBalanceContract
	case *core.WitnessCreateContract:
		return core.Transaction_Contract_WitnessCreateContract
	case *core.AssetIssueContract:
		return core.Transaction_Contract_AssetIssueContract
	case *core.ProposalCreateContract:
		return core.Transaction_Contract_ProposalCreateContract
	case *core.ProposalApproveContract:
		return core.Transaction_Contract_ProposalApproveContract
	case *core.ProposalDeleteContract:
		return core.Transaction_Contract_ProposalDeleteContract
	case *core.ParticipateAssetIssueContract:
		return core.Transaction_Contract_ParticipateAssetIssueContract
	case *core.UnfreezeAssetContract:
		return core.Transaction_Contract_UnfreezeAssetContract
	case *core.UpdateAssetContract:
		return core.Transaction_Contract_UpdateAssetContract
	case *core.SetAccountIdContract:
		return core.Transaction_Contract_SetAccountIdContract
	case *core.WitnessUpdateContract:
		return core.Transaction_Contract_WitnessUpdateContract
	}
	panic("unknown msg type")
}

var testGenesisID = tron.NewBlockID(1, sha256.Sum256([]byte("test-genesis")))

type testEnv struct {
	proc  *Processor
	db    *state.StateDB
	alice tron.Address
	bob   tron.Address
	carol tron.Address
	dave  tron.Address
}

func newTestEnv(t *testing.T, skipRef bool) *testEnv {
	t.Helper()
	db := state.NewMem(state.Options{
		BlockTimestampMs:   testTS,
		GenesisTimestampMs: testTS - 3000*1000,
		BlockNumber:        1,
		EnergyFee:          100,
	})
	p := NewProcessor(db, Config{SkipRefBlockCheck: skipRef})
	p.RegisterRefBlock(testGenesisID)
	env := &testEnv{proc: p, db: db,
		alice: aliceKey.Address(), bob: bobKey.Address(), carol: carolKey.Address(), dave: daveKey.Address()}
	for _, a := range []tron.Address{env.alice, env.bob, env.carol} {
		db.CreateAccount(toTronAddr(a))
		db.SetBalance(toTronAddr(a), 10_000_000_000) // 10,000 TRX
	}
	return env
}

func (e *testEnv) bal(a tron.Address) int64 { return e.db.GetBalance(toTronAddr(a)) }

// build signs a tx. signers empty => ownerKey signs.
func (e *testEnv) build(t *testing.T, ownerKey *pkgcrypto.PrivateKey, msg proto.Message, permID int32, feeLimit int64, signers ...*pkgcrypto.PrivateKey) *core.Transaction {
	t.Helper()
	return e.buildAt(ownerKey, msg, permID, feeLimit, testTS, signers...)
}

func (e *testEnv) buildAt(ownerKey *pkgcrypto.PrivateKey, msg proto.Message, permID int32, feeLimit, ts int64, signers ...*pkgcrypto.PrivateKey) *core.Transaction {
	any, err := anypb.New(msg)
	if err != nil {
		panic(err)
	}
	raw := &core.TransactionRaw{
		Contract: []*core.Transaction_Contract{{
			Type: contractTypeOf(msg), Parameter: any, PermissionId: permID,
		}},
		FeeLimit:   feeLimit,
		Expiration: ts + 60_000,
		Timestamp:  ts,
	}
	tx := &core.Transaction{RawData: raw}
	SetReference(tx, testGenesisID)
	id := TxIDOf(tx)
	if len(signers) == 0 {
		signers = []*pkgcrypto.PrivateKey{ownerKey}
	}
	for _, sk := range signers {
		if sk == nil {
			continue
		}
		sig, err := pkgcrypto.Sign(tron.Hash(id), sk)
		if err != nil {
			panic(err)
		}
		s := sig[:]
		tx.Signature = append(tx.Signature, s)
	}
	return tx
}

func (e *testEnv) process(t *testing.T, tx *core.Transaction) (*core.TransactionInfo, *core.Transaction_Result) {
	t.Helper()
	info, ret, err := e.proc.Process(tx)
	if err != nil {
		t.Fatalf("process: %v", err)
	}
	if ret.Ret != core.Transaction_Result_SUCESS {
		t.Fatalf("ret=%s res=%q", ret.Ret.String(), info.ResMessage)
	}
	return info, ret
}

func (e *testEnv) processErr(tx *core.Transaction) error {
	_, _, err := e.proc.Process(tx)
	return err
}

func TestSetReferenceOffsets(t *testing.T) {
	id := tron.NewBlockID(0x12345678, sha256.Sum256(nil))
	tx := &core.Transaction{RawData: &core.TransactionRaw{}}
	SetReference(tx, id)
	// height BE bytes [6:8] = 0x56 0x78; hash bytes [8:16] of the block id.
	if tx.RawData.RefBlockBytes[0] != 0x56 || tx.RawData.RefBlockBytes[1] != 0x78 {
		t.Fatalf("ref bytes %x", tx.RawData.RefBlockBytes)
	}
	raw := sha256.Sum256(nil)
	if !bytes.Equal(tx.RawData.RefBlockHash, raw[8:16]) {
		t.Fatalf("ref hash %x want %x", tx.RawData.RefBlockHash, raw[8:16])
	}
}

func TestTransferAndNewAccountFee(t *testing.T) {
	e := newTestEnv(t, false)
	start := e.bal(e.alice)
	tx := e.build(t, aliceKey, &core.TransferContract{
		OwnerAddress: e.alice.Bytes(), ToAddress: e.bob.Bytes(), Amount: 100_000_000,
	}, 0, 0)
	info, _ := e.process(t, tx)
	if e.bal(e.bob) != 10_000_000_000+100_000_000 {
		t.Fatalf("bob balance %d", e.bal(e.bob))
	}
	if info.Fee <= 0 || info.Receipt.NetFee != info.Fee {
		t.Fatalf("fee fields fee=%d netFee=%d", info.Fee, info.Receipt.NetFee)
	}
	if e.bal(e.alice) != start-100_000_000-info.Fee {
		t.Fatalf("alice %d want %d", e.bal(e.alice), start-100_000_000-info.Fee)
	}
	if len(info.Id) != 32 || string(info.Id) != string(TxIDOf(tx).Bytes()) {
		t.Fatalf("info id mismatch")
	}

	// Transfer to a brand-new account: CreateAccountFee (100_000 SUN)
	// is burned for bandwidth instead of the per-byte fee.
	startBob := e.bal(e.bob)
	before := e.bal(e.alice)
	tx2 := e.build(t, aliceKey, &core.TransferContract{
		OwnerAddress: e.alice.Bytes(), ToAddress: e.dave.Bytes(), Amount: 5_000_000,
	}, 0, 0)
	info2, _ := e.process(t, tx2)
	if !e.db.Exist(toTronAddr(e.dave)) {
		t.Fatal("dave account not created")
	}
	if e.bal(e.dave) != 5_000_000 {
		t.Fatalf("dave balance %d", e.bal(e.dave))
	}
	if info2.Fee != 100_000 || info2.Receipt.NetFee != 100_000 {
		t.Fatalf("new-account fee=%d netFee=%d want 100000", info2.Fee, info2.Receipt.NetFee)
	}
	if e.bal(e.alice) != before-5_000_000-100_000 {
		t.Fatalf("alice after new-acct transfer %d", e.bal(e.alice))
	}
	_ = startBob
	acc := e.db.ExportAccountProto(toTronAddr(e.dave))
	if acc.OwnerPermission == nil || acc.ActivePermission == nil {
		t.Fatal("auto-created account lacks default permissions")
	}
}

func TestPrecheckRejects(t *testing.T) {
	e := newTestEnv(t, false)
	good := func() *core.TransferContract {
		return &core.TransferContract{OwnerAddress: e.alice.Bytes(), ToAddress: e.bob.Bytes(), Amount: 1_000_000}
	}
	cases := []struct {
		name string
		tx   *core.Transaction
	}{
		{"expired", func() *core.Transaction {
			tx := e.build(t, aliceKey, good(), 0, 0)
			tx.RawData.Expiration = testTS - 1
			resign(tx, aliceKey)
			return tx
		}()},
		{"bad ref", func() *core.Transaction {
			tx := e.build(t, aliceKey, good(), 0, 0)
			SetReference(tx, tron.NewBlockID(999_999, sha256.Sum256([]byte("x"))))
			resign(tx, aliceKey)
			return tx
		}()},
		{"fee limit too high", e.build(t, aliceKey, good(), 0, 16_000_000_000)},
		{"wrong signer", e.build(t, aliceKey, good(), 0, 0, daveKey)},
		{"no signature", e.build(t, aliceKey, good(), 0, 0, nil)},
		{"amount zero", e.build(t, aliceKey, &core.TransferContract{
			OwnerAddress: e.alice.Bytes(), ToAddress: e.bob.Bytes(), Amount: 0}, 0, 0)},
		{"self transfer", e.build(t, aliceKey, &core.TransferContract{
			OwnerAddress: e.alice.Bytes(), ToAddress: e.alice.Bytes(), Amount: 1}, 0, 0)},
		{"two contracts", func() *core.Transaction {
			tx := e.build(t, aliceKey, good(), 0, 0)
			tx.RawData.Contract = append(tx.RawData.Contract, tx.RawData.Contract[0])
			resign(tx, aliceKey)
			return tx
		}()},
		{"oversize", func() *core.Transaction {
			tx := e.build(t, aliceKey, good(), 0, 0)
			tx.RawData.Data = bytes.Repeat([]byte("x"), 600*1024)
			resign(tx, aliceKey)
			return tx
		}()},
		{"insufficient balance", e.build(t, aliceKey, &core.TransferContract{
			OwnerAddress: e.alice.Bytes(), ToAddress: e.bob.Bytes(), Amount: 20_000_000_000}, 0, 0)},
		{"witness permission id", e.build(t, aliceKey, good(), 1, 0)},
	}
	for _, tc := range cases {
		if err := e.processErr(tc.tx); err == nil {
			t.Errorf("%s: expected rejection", tc.name)
		}
	}
	if err := e.processErr(&core.Transaction{}); err == nil {
		t.Error("empty raw_data accepted")
	}
}

func resign(tx *core.Transaction, keys ...*pkgcrypto.PrivateKey) {
	tx.Signature = nil
	id := TxIDOf(tx)
	for _, k := range keys {
		sig, _ := pkgcrypto.Sign(tron.Hash(id), k)
		s := sig[:]
		tx.Signature = append(tx.Signature, s)
	}
}

func allOps() []byte {
	b := make([]byte, 32)
	for i := range b {
		b[i] = 0xff
	}
	return b
}

func permKeys(addrs ...tron.Address) []*core.Key {
	var out []*core.Key
	for _, a := range addrs {
		out = append(out, &core.Key{Address: a.Bytes(), Weight: 1})
	}
	return out
}

func TestMultiSigActivePermission(t *testing.T) {
	e := newTestEnv(t, false)
	upd := &core.AccountPermissionUpdateContract{
		OwnerAddress: e.alice.Bytes(),
		Actives: []*core.Permission{{
			Type: core.Permission_Active, Id: 2, PermissionName: "active",
			Threshold: 2, Operations: allOps(),
			Keys: permKeys(e.alice, e.bob, e.carol),
		}},
	}
	before := e.bal(e.alice)
	info, _ := e.process(t, e.build(t, aliceKey, upd, 0, 0))
	if info.Fee < 100_000_000 {
		t.Fatalf("permission update fee %d, want >=100 TRX fee component", info.Fee)
	}
	if e.bal(e.alice) >= before {
		t.Fatal("permission update did not charge")
	}
	perms, ok := e.db.GetPermissions(toTronAddr(e.alice))
	if !ok || len(perms.Active) != 1 || perms.Active[0].Threshold != 2 {
		t.Fatalf("active perms %+v ok=%v", perms.Active, ok)
	}

	tr := func() *core.TransferContract {
		return &core.TransferContract{OwnerAddress: e.alice.Bytes(), ToAddress: e.bob.Bytes(), Amount: 1_000_000}
	}
	// 1 of 2 signatures fails.
	if err := e.processErr(e.build(t, aliceKey, tr(), 2, 0, aliceKey)); !errors.Is(err, ErrPermission) {
		t.Fatalf("1-of-2 err=%v", err)
	}
	// Duplicate signer fails (signature weight / duplicate).
	if err := e.processErr(e.build(t, aliceKey, tr(), 2, 0, aliceKey, aliceKey)); err == nil {
		t.Fatal("duplicate signer accepted")
	}
	// 2 of 3 succeeds and pays the multi-sign fee.
	info2, _ := e.process(t, e.build(t, aliceKey, tr(), 2, 0, aliceKey, bobKey))
	if info2.Fee < 1_000_000 {
		t.Fatalf("multi-sign fee missing in fee=%d", info2.Fee)
	}
	// Narrow operations to AccountPermissionUpdateContract only
	// (type 46 -> byte 5 bit 6), still 2-of-3.
	ops := make([]byte, 32)
	ops[46/8] = 1 << (46 % 8)
	upd2 := &core.AccountPermissionUpdateContract{
		OwnerAddress: e.alice.Bytes(),
		Actives: []*core.Permission{{
			Type: core.Permission_Active, Id: 2, PermissionName: "active",
			Threshold: 2, Operations: ops,
			Keys: permKeys(e.alice, e.bob, e.carol),
		}},
	}
	e.process(t, e.build(t, aliceKey, upd2, 2, 0, aliceKey, carolKey))
	// Transfer is now denied by the operations mask.
	if err := e.processErr(e.build(t, aliceKey, tr(), 2, 0, aliceKey, bobKey)); !errors.Is(err, ErrPermission) {
		t.Fatalf("ops-denied transfer err=%v", err)
	}
	// Threshold > sum of weights is rejected at update time.
	bad := &core.AccountPermissionUpdateContract{
		OwnerAddress: e.alice.Bytes(),
		Actives: []*core.Permission{{
			Type: core.Permission_Active, Threshold: 5, Operations: allOps(),
			Keys: permKeys(e.alice, e.bob),
		}},
	}
	// Owner permission still works for the (rejected) update attempt.
	if err := e.processErr(e.build(t, aliceKey, bad, 0, 0)); err == nil {
		t.Fatal("threshold>weights accepted")
	}
}

func TestStakeLifecycleWithTimeTravel(t *testing.T) {
	e := newTestEnv(t, false)
	db := e.db
	// Freeze 500 TRX energy.
	e.process(t, e.build(t, aliceKey, &core.FreezeBalanceV2Contract{
		OwnerAddress: e.alice.Bytes(), FrozenBalance: 500_000_000, Resource: core.ResourceCode_ENERGY}, 0, 0))
	if got := db.UnfreezableBalanceV2(toTronAddr(e.alice), 1); got != 500_000_000 {
		t.Fatalf("frozenV2 energy=%d", got)
	}
	// Delegate 200 TRX energy to bob, then undelegate.
	e.process(t, e.build(t, aliceKey, &core.DelegateResourceContract{
		OwnerAddress: e.alice.Bytes(), Resource: core.ResourceCode_ENERGY,
		Balance: 200_000_000, ReceiverAddress: e.bob.Bytes()}, 0, 0))
	if got := db.ResourceV2(toTronAddr(e.alice), toTronAddr(e.bob), 1); got != 200_000_000 {
		t.Fatalf("ResourceV2=%d", got)
	}
	e.process(t, e.build(t, aliceKey, &core.UnDelegateResourceContract{
		OwnerAddress: e.alice.Bytes(), Resource: core.ResourceCode_ENERGY,
		Balance: 200_000_000, ReceiverAddress: e.bob.Bytes()}, 0, 0))
	if got := db.ResourceV2(toTronAddr(e.alice), toTronAddr(e.bob), 1); got != 0 {
		t.Fatalf("ResourceV2 after undelegate=%d", got)
	}
	// Unfreeze all 500 TRX: matures in 14 days.
	e.process(t, e.build(t, aliceKey, &core.UnfreezeBalanceV2Contract{
		OwnerAddress: e.alice.Bytes(), UnfreezeBalance: 500_000_000, Resource: core.ResourceCode_ENERGY}, 0, 0))
	if got := db.ExpireUnfreezeBalanceV2(toTronAddr(e.alice), testTS); got != 0 {
		t.Fatalf("expiring now=%d want 0", got)
	}
	before := e.bal(e.alice)
	info, _ := e.process(t, e.build(t, aliceKey, &core.WithdrawExpireUnfreezeContract{
		OwnerAddress: e.alice.Bytes()}, 0, 0))
	if info.WithdrawExpireAmount != 0 {
		t.Fatalf("early withdraw amount=%d", info.WithdrawExpireAmount)
	}
	if after := e.bal(e.alice); after >= before {
		t.Fatalf("balance should only drop by fees: %d -> %d", before, after)
	}
	// Jump 14 days: withdraw returns the full 500 TRX (minus tx fee).
	t2 := int64(testTS + 14*86_400_000)
	tx := e.buildAt(aliceKey, &core.WithdrawExpireUnfreezeContract{OwnerAddress: e.alice.Bytes()}, 0, 0, t2)
	before = e.bal(e.alice)
	info3, ret3, err := e.proc.ProcessAt(tx, t2, 42)
	if err != nil {
		t.Fatalf("withdraw after 14d: %v", err)
	}
	if ret3.Ret != core.Transaction_Result_SUCESS || info3.WithdrawExpireAmount != 500_000_000 {
		t.Fatalf("withdraw amt=%d ret=%s", info3.WithdrawExpireAmount, ret3.Ret)
	}
	if got := e.bal(e.alice) - before; got != 500_000_000-info3.Fee {
		t.Fatalf("delta=%d want %d (fee %d)", got, 500_000_000-info3.Fee, info3.Fee)
	}
}

func TestAccountLifecycleVoteWithdrawProposal(t *testing.T) {
	e := newTestEnv(t, false)
	db := e.db
	// AccountCreate + AccountUpdate.
	e.process(t, e.build(t, aliceKey, &core.AccountCreateContract{
		OwnerAddress: e.alice.Bytes(), AccountAddress: e.dave.Bytes(), Type: core.AccountType_Normal}, 0, 0))
	if !db.Exist(toTronAddr(e.dave)) {
		t.Fatal("dave not created")
	}
	// Fund dave so he can pay his own tx fees.
	e.process(t, e.build(t, aliceKey, &core.TransferContract{
		OwnerAddress: e.alice.Bytes(), ToAddress: e.dave.Bytes(), Amount: 10_000_000}, 0, 0))
	e.process(t, e.build(t, daveKey, &core.AccountUpdateContract{
		OwnerAddress: e.dave.Bytes(), AccountName: []byte("Dave")}, 0, 0))
	if acc := db.ExportAccountProto(toTronAddr(e.dave)); string(acc.AccountName) != "Dave" {
		t.Fatalf("name=%q", acc.AccountName)
	}
	// Freeze TRON_POWER and vote for bob (registered witness).
	db.RegisterWitness(toTronAddr(e.bob), 0)
	e.process(t, e.build(t, aliceKey, &core.FreezeBalanceV2Contract{
		OwnerAddress: e.alice.Bytes(), FrozenBalance: 10_000_000, Resource: core.ResourceCode_TRON_POWER}, 0, 0))
	e.process(t, e.build(t, aliceKey, &core.VoteWitnessContract{
		OwnerAddress: e.alice.Bytes(),
		Votes:        []*core.VoteWitnessContract_Vote{{VoteAddress: e.bob.Bytes(), VoteCount: 10}}}, 0, 0))
	if got := db.ReceivedVoteCount(toTronAddr(e.bob)); got != 10 {
		t.Fatalf("received votes=%d", got)
	}
	// WithdrawBalance pays the stored allowance.
	db.SetRewardBalance(toTronAddr(e.alice), 5_000_000)
	before := e.bal(e.alice)
	info, _ := e.process(t, e.build(t, aliceKey, &core.WithdrawBalanceContract{
		OwnerAddress: e.alice.Bytes()}, 0, 0))
	if info.WithdrawAmount != 5_000_000 {
		t.Fatalf("withdraw amount=%d", info.WithdrawAmount)
	}
	if e.bal(e.alice) != before+5_000_000-info.Fee {
		t.Fatalf("balance after withdraw")
	}
	// WitnessCreate by dave.
	e.process(t, e.build(t, daveKey, &core.WitnessCreateContract{
		OwnerAddress: e.dave.Bytes(), Url: []byte("https://example.com")}, 0, 0))
	if !db.IsSRCandidate(toTronAddr(e.dave)) {
		t.Fatal("dave witness not registered")
	}
	// Proposal: alice is a witness candidate; create + approve applies
	// ENERGY_FEE (code 11) instantly in devchain mode.
	db.RegisterWitness(toTronAddr(e.alice), 0)
	e.process(t, e.build(t, aliceKey, &core.ProposalCreateContract{
		OwnerAddress: e.alice.Bytes(), Parameters: map[int64]int64{11: 250}}, 0, 0))
	e.process(t, e.build(t, aliceKey, &core.ProposalApproveContract{
		OwnerAddress: e.alice.Bytes(), ProposalId: 1, IsAddApproval: true}, 0, 0))
	if got := db.ChainParameters()["ENERGY_FEE"]; got != 250 {
		t.Fatalf("ENERGY_FEE param=%d", got)
	}
	// Delete of an applied proposal is rejected.
	if err := e.processErr(e.build(t, aliceKey, &core.ProposalDeleteContract{
		OwnerAddress: e.alice.Bytes(), ProposalId: 1}, 0, 0)); err == nil {
		t.Fatal("delete applied proposal accepted")
	}
}

func TestTRC10Lifecycle(t *testing.T) {
	e := newTestEnv(t, false)
	db := e.db
	issue := &core.AssetIssueContract{
		OwnerAddress: e.alice.Bytes(), Name: []byte("Coin"), Abbr: []byte("COIN"),
		TotalSupply: 1_000_000_000, TrxNum: 1, Num: 1, Precision: 6, StartTime: testTS,
	}
	info, _ := e.process(t, e.build(t, aliceKey, issue, 0, 0))
	if info.AssetIssueID != "1000001" {
		t.Fatalf("assetIssueID=%q", info.AssetIssueID)
	}
	if !db.TokenExists(1000001) {
		t.Fatal("token 1000001 missing")
	}
	if got := db.GetTokenBalance(toTronAddr(e.alice), 1000001); got != 1_000_000_000 {
		t.Fatalf("issuer token balance=%d", got)
	}
	// Second issue gets the next sequential id.
	info2, _ := e.process(t, e.build(t, bobKey, &core.AssetIssueContract{
		OwnerAddress: e.bob.Bytes(), Name: []byte("Gem"), Abbr: []byte("GEM"),
		TotalSupply: 5, TrxNum: 1, Num: 1}, 0, 0))
	if info2.AssetIssueID != "1000002" {
		t.Fatalf("second id=%q", info2.AssetIssueID)
	}
	// TransferAsset to a new account (dave), by numeric id.
	e.process(t, e.build(t, aliceKey, &core.TransferAssetContract{
		OwnerAddress: e.alice.Bytes(), ToAddress: e.dave.Bytes(),
		AssetName: []byte("1000001"), Amount: 123_456}, 0, 0))
	if got := db.GetTokenBalance(toTronAddr(e.dave), 1000001); got != 123_456 {
		t.Fatalf("dave token=%d", got)
	}
	if got := db.GetTokenBalance(toTronAddr(e.alice), 1000001); got != 1_000_000_000-123_456 {
		t.Fatalf("alice token=%d", got)
	}
	// Overspend is a hard validation rejection.
	if err := e.processErr(e.build(t, aliceKey, &core.TransferAssetContract{
		OwnerAddress: e.alice.Bytes(), ToAddress: e.bob.Bytes(),
		AssetName: []byte("1000001"), Amount: 2_000_000_000}, 0, 0)); err == nil {
		t.Fatal("overspend accepted")
	}
	if err := e.processErr(e.build(t, aliceKey, &core.TransferAssetContract{
		OwnerAddress: e.alice.Bytes(), ToAddress: e.bob.Bytes(),
		AssetName: []byte("9999999"), Amount: 1}, 0, 0)); !errors.Is(err, ErrAssetNotFound) {
		t.Fatalf("unknown asset err=%v", err)
	}
}

func TestStakedBandwidthConsumption(t *testing.T) {
	e := newTestEnv(t, false)
	e.process(t, e.build(t, aliceKey, &core.FreezeBalanceV2Contract{
		OwnerAddress: e.alice.Bytes(), FrozenBalance: 100_000_000, Resource: core.ResourceCode_BANDWIDTH}, 0, 0))
	before := e.db.ExportAccountProto(toTronAddr(e.alice)).NetUsage
	info, _ := e.process(t, e.build(t, aliceKey, &core.TransferContract{
		OwnerAddress: e.alice.Bytes(), ToAddress: e.bob.Bytes(), Amount: 1_000_000}, 0, 0))
	if info.Receipt.NetFee != 0 || info.Receipt.NetUsage == 0 {
		t.Fatalf("staked bw: netFee=%d netUsage=%d", info.Receipt.NetFee, info.Receipt.NetUsage)
	}
	after := e.db.ExportAccountProto(toTronAddr(e.alice)).NetUsage
	if after-before != info.Receipt.NetUsage {
		t.Fatalf("NetUsage delta %d != receipt %d", after-before, info.Receipt.NetUsage)
	}
}

// P2-1 (actuator floor): even if a negative fee parameter is seeded
// directly into state, fee reads floor at 0 and no SUN is minted.
func TestNegativeFeeParamsCannotMint(t *testing.T) {
	e := newTestEnv(t, false)
	e.db.SetChainParameter("TRANSACTION_FEE", -1000)
	e.db.SetChainParameter("energyFee", -100)
	if got := e.proc.transactionFeePerByte(); got != 0 {
		t.Fatalf("transactionFeePerByte=%d, want floored 0", got)
	}
	if got := e.proc.energyFee(); got != 100 {
		t.Fatalf("energyFee=%d, want fallback 100", got)
	}
	before := e.bal(e.alice)
	info, _ := e.process(t, e.build(t, aliceKey, &core.TransferContract{
		OwnerAddress: e.alice.Bytes(), ToAddress: e.bob.Bytes(), Amount: 1_000_000}, 0, 0))
	if info.Fee != 0 {
		t.Fatalf("fee=%d, want 0 with floored TRANSACTION_FEE", info.Fee)
	}
	if got := e.bal(e.alice); got != before-1_000_000 {
		t.Fatalf("alice balance=%d, want %d (amount only, no mint)", got, before-1_000_000)
	}
}

func TestUnsupportedAndV1Freeze(t *testing.T) {
	e := newTestEnv(t, false)
	// V1 freeze -> unfreeze after duration matures (duration 0 days =
	// expires immediately at block ts).
	e.process(t, e.build(t, aliceKey, &core.FreezeBalanceContract{
		OwnerAddress: e.alice.Bytes(), FrozenBalance: 50_000_000, FrozenDuration: 0,
		Resource: core.ResourceCode_BANDWIDTH}, 0, 0))
	before := e.bal(e.alice)
	e.process(t, e.build(t, aliceKey, &core.UnfreezeBalanceContract{
		OwnerAddress: e.alice.Bytes(), Resource: core.ResourceCode_BANDWIDTH}, 0, 0))
	// Earned back the 50 TRX minus the second tx fee.
	if got := e.bal(e.alice) - before; got <= 50_000_000-1_000_000 || got > 50_000_000 {
		t.Fatalf("v1 unfreeze delta=%d", got)
	}
}
