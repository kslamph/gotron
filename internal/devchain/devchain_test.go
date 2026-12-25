package devchain

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/pb/core"
	pkgcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

var (
	aliceKey = testKey(0x11)
	bobKey   = testKey(0x22)
	carolKey = testKey(0x33)
	daveKey  = testKey(0x44)
)

const testTS = 1_700_000_000_000

func testKey(b byte) *pkgcrypto.PrivateKey {
	k, err := pkgcrypto.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
	if err != nil {
		panic(err)
	}
	return k
}

func premine(addrs ...tron.Address) map[tron.Address]tron.SUN {
	m := map[tron.Address]tron.SUN{}
	for _, a := range addrs {
		m[a] = 10_000_000_000
	}
	return m
}

func sign(t *testing.T, tx *core.Transaction, keys ...*pkgcrypto.PrivateKey) *core.Transaction {
	t.Helper()
	id := actuator.TxIDOf(tx)
	tx.Signature = nil
	for _, k := range keys {
		sig, err := pkgcrypto.Sign(tron.Hash(id), k)
		if err != nil {
			t.Fatal(err)
		}
		s := sig[:]
		tx.Signature = append(tx.Signature, s)
	}
	return tx
}

func broadcastMsg(t *testing.T, c *Chain, key *pkgcrypto.PrivateKey, ct core.Transaction_Contract_ContractType, msg proto.Message, feeLimit int64) (tron.TxID, *core.TransactionInfo) {
	t.Helper()
	tx, _, err := c.BuildUnsignedTx(ct, msg, TxBuildOpts{FeeLimit: feeLimit})
	if err != nil {
		t.Fatal(err)
	}
	sign(t, tx, key)
	id, err := c.Broadcast(context.Background(), tx)
	if err != nil {
		t.Fatalf("broadcast %T: %v", msg, err)
	}
	info, ok := c.TransactionInfoByID(id)
	if !ok {
		t.Fatalf("no info for %s", id.Hex())
	}
	return id, info
}

func transfer(t *testing.T, c *Chain, fromKey *pkgcrypto.PrivateKey, to tron.Address, amt int64) (tron.TxID, *core.TransactionInfo) {
	t.Helper()
	return broadcastMsg(t, c, fromKey, core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: fromKey.Address().Bytes(), ToAddress: to.Bytes(), Amount: amt,
	}, 0)
}

func balanceOf(t *testing.T, c *Chain, token, who tron.Address) uint64 {
	t.Helper()
	data, _, _, revertReason, res, err := c.SimulateCall(actuator.CallRequest{
		From: aliceKey.Address(), To: token,
		Input: selector("balanceOf(address)", wordAddr(who)),
	})
	if err != nil || revertReason != nil || res != core.Transaction_Result_SUCCESS {
		t.Fatalf("balanceOf err=%v revert=%v res=%s", err, revertReason, res)
	}
	if len(data) != 32 {
		t.Fatalf("balanceOf data len=%d", len(data))
	}
	return binary.BigEndian.Uint64(data[24:])
}

func wordAddr(a tron.Address) []byte {
	out := make([]byte, 32)
	evm := a.EVM()
	copy(out[12:], evm[:])
	return out
}

func wordUint(n uint64) []byte {
	out := make([]byte, 32)
	binary.BigEndian.PutUint64(out[24:], n)
	return out
}

func selector(sig string, args ...[]byte) []byte {
	h := tvm.Keccak256([]byte(sig))
	out := append([]byte{}, h[:4]...)
	for _, a := range args {
		out = append(out, a...)
	}
	return out
}

// Genesis block 0 has no transactions, so java-tron's calcMerkleRoot
// yields the zero hash (not SHA256("")) and ValidateTxTrieRoot passes.
func TestGenesisBlockTxTrieRootZero(t *testing.T) {
	c, err := NewDevnet(Config{GenesisTimestampMs: testTS})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	blk, err := c.BlockByNum(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := follower.ValidateTxTrieRoot(blk); err != nil {
		t.Fatalf("block 0: %v", err)
	}
	root := blk.GetBlockHeader().GetRawData().GetTxTrieRoot()
	if len(root) != 32 || !bytes.Equal(root, make([]byte, 32)) {
		t.Fatalf("block 0 txTrieRoot = %x, want 32 zero bytes", root)
	}
}

func TestAutomineTransferLifecycleAndEvents(t *testing.T) {
	alice, bob := aliceKey.Address(), bobKey.Address()
	c, err := NewDevnet(Config{
		Premine: premine(alice, bob), GenesisTimestampMs: testTS,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if h, _ := c.Head(); h != 0 {
		t.Fatalf("genesis head=%d", h)
	}
	if !c.State().IsSRCandidate(toTronAddr(c.WitnessAddress())) {
		t.Fatal("dev witness not a candidate")
	}
	ctx := context.Background()
	blockSub, err := c.Bus().SubscribeBlocks(ctx, eventbus.BlockFilter{IncludeTransactions: true})
	if err != nil {
		t.Fatal(err)
	}
	defer blockSub.Close()
	logSub, err := c.Bus().SubscribeLogs(ctx, eventbus.LogFilter{})
	if err != nil {
		t.Fatal(err)
	}
	defer logSub.Close()

	aliceBefore := c.State().GetBalance(toTronAddr(alice))
	tx, txID, err := c.BuildUnsignedTx(core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: alice.Bytes(), ToAddress: bob.Bytes(), Amount: 100_000_000,
	}, TxBuildOpts{})
	if err != nil {
		t.Fatal(err)
	}
	sign(t, tx, aliceKey)
	gotID, err := c.Broadcast(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	if gotID != txID {
		t.Fatalf("txid %s != %s", gotID.Hex(), txID.Hex())
	}
	head, headID := c.Head()
	if head != 1 || c.SolidHeight() != 1 {
		t.Fatalf("head=%d solid=%d", head, c.SolidHeight())
	}
	if err := c.WaitForSolid(ctx); err != nil {
		t.Fatalf("WaitForSolid lag0: %v", err)
	}
	info, ok := c.TransactionInfoByID(txID)
	if !ok || info.Result != core.TransactionInfo_SUCESS {
		t.Fatal("info missing")
	}
	if _, ok := c.TransactionByID(txID); !ok {
		t.Fatal("tx missing")
	}
	blk, err := c.BlockByNum(1)
	if err != nil {
		t.Fatal(err)
	}
	if blk.BlockHeader.RawData.Number != 1 || len(blk.Transactions) != 1 {
		t.Fatalf("block1 %+v", blk.BlockHeader.RawData)
	}
	// Witness signature verifies over sha256(header raw); block ID is
	// height||hash; tx trie root is java-tron's (full transaction hashes).
	rawBytes, _ := proto.Marshal(blk.BlockHeader.RawData)
	h := sha256.Sum256(rawBytes)
	if err := follower.ValidateTxTrieRoot(blk); err != nil {
		t.Fatal(err)
	}
	var sigArr [65]byte
	copy(sigArr[:], blk.BlockHeader.WitnessSignature)
	if !pkgcrypto.Verify(tron.Hash(h), sigArr, c.witnessKey.PublicKey()) {
		t.Fatal("witness signature does not verify")
	}
	if tron.NewBlockID(1, h) != headID {
		t.Fatal("block id mismatch")
	}
	if _, err := c.BlockByID(headID); err != nil {
		t.Fatal(err)
	}
	bobBal := c.State().GetBalance(toTronAddr(bob))
	if bobBal != 10_000_000_000+100_000_000 {
		t.Fatalf("bob=%d", bobBal)
	}
	if got := c.State().GetBalance(toTronAddr(alice)); got != aliceBefore-100_000_000-info.Fee {
		t.Fatalf("alice=%d want %d (fee %d)", got, aliceBefore-100_000_000-info.Fee, info.Fee)
	}
	// Events: BlockNew then BlockSolid for height 1.
	ev1 := recvBlock(t, blockSub)
	if ev1.Type != eventbus.BlockNew || ev1.Height != 1 {
		t.Fatalf("ev1 type=%v h=%d", ev1.Type, ev1.Height)
	}
	ev2 := recvBlock(t, blockSub)
	if ev2.Type != eventbus.BlockSolid || ev2.Height != 1 {
		t.Fatalf("ev2 type=%v h=%d", ev2.Type, ev2.Height)
	}
	// Duplicate broadcast rejected.
	if _, err := c.Broadcast(ctx, tx); !errors.Is(err, ErrDuplicateTransaction) {
		t.Fatalf("dup err=%v", err)
	}
	// Expired tx rejected (build, expire, re-sign).
	tx2, _, _ := c.BuildUnsignedTx(core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: alice.Bytes(), ToAddress: bob.Bytes(), Amount: 1,
	}, TxBuildOpts{})
	tx2.RawData.Expiration = c.ClockMs() - 1000
	sign(t, tx2, aliceKey)
	if _, err := c.Broadcast(ctx, tx2); !errors.Is(err, actuator.ErrExpiredTx) {
		t.Fatalf("expired err=%v", err)
	}
	// Bad signature rejected.
	tx3, _, _ := c.BuildUnsignedTx(core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: alice.Bytes(), ToAddress: bob.Bytes(), Amount: 1,
	}, TxBuildOpts{})
	sign(t, tx3, daveKey)
	if _, err := c.Broadcast(ctx, tx3); err == nil {
		t.Fatal("bad-sig tx accepted")
	}
}

func recvBlock(t *testing.T, sub *eventbus.BlockSubscription) eventbus.BlockEvent {
	t.Helper()
	select {
	case ev := <-sub.C():
		return ev
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for block event")
		return eventbus.BlockEvent{}
	}
}

func TestManualAndIntervalMining(t *testing.T) {
	alice, bob := aliceKey.Address(), bobKey.Address()
	c, err := NewDevnet(Config{
		MiningStrategy: StrategyManual, Premine: premine(alice, bob), GenesisTimestampMs: testTS,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	pendSub, err := c.Bus().SubscribePendingTxs(ctx, eventbus.PendingTxFilter{})
	if err != nil {
		t.Fatal(err)
	}
	defer pendSub.Close()
	tx, _, err := c.BuildUnsignedTx(core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: alice.Bytes(), ToAddress: bob.Bytes(), Amount: 7_000_000,
	}, TxBuildOpts{})
	if err != nil {
		t.Fatal(err)
	}
	sign(t, tx, aliceKey)
	id, err := c.Broadcast(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case pev := <-pendSub.C():
		if pev.TxID != id {
			t.Fatalf("pending id %s != %s", pev.TxID.Hex(), id.Hex())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no PendingTxEvent")
	}
	if h, _ := c.Head(); h != 0 {
		t.Fatalf("manual mined early head=%d", h)
	}
	blk, err := c.Mine(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if blk.BlockHeader.RawData.Number != 1 || len(blk.Transactions) != 1 {
		t.Fatalf("manual block num=%d txs=%d", blk.BlockHeader.RawData.Number, len(blk.Transactions))
	}
	if _, ok := c.TransactionByID(id); !ok {
		t.Fatal("manual tx not mined")
	}

	// Interval strategy mines pending txs on the ticker.
	c2, err := NewDevnet(Config{
		MiningStrategy: StrategyInterval, BlockInterval: 30 * time.Millisecond,
		Premine: premine(alice, bob), GenesisTimestampMs: testTS,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	txI, _, err := c2.BuildUnsignedTx(core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: alice.Bytes(), ToAddress: bob.Bytes(), Amount: 3_000_000,
	}, TxBuildOpts{})
	if err != nil {
		t.Fatal(err)
	}
	sign(t, txI, aliceKey)
	id2, err := c2.Broadcast(context.Background(), txI)
	if err != nil {
		t.Fatal(err)
	}
	// Interval strategy: the tx sits in the mempool until the ticker
	// fires; poll for inclusion.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := c2.TransactionByID(id2); ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, ok := c2.TransactionByID(id2); !ok {
		t.Fatal("interval tx never mined")
	}
}

// P2-1: negative chain parameters are rejected at the admin setter so a
// negative fee can never mint SUN on later transactions.
func TestSetChainParameterRejectsNegative(t *testing.T) {
	alice := aliceKey.Address()
	c, err := NewDevnet(Config{Premine: premine(alice), GenesisTimestampMs: testTS})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.SetChainParameter("TRANSACTION_FEE", -1000); err == nil {
		t.Fatal("negative TRANSACTION_FEE accepted")
	}
	if err := c.SetChainParameter("energyFee", -1); err == nil {
		t.Fatal("negative energyFee accepted")
	}
	if err := c.SetChainParameter("TRANSACTION_FEE", 1000); err != nil {
		t.Fatalf("positive TRANSACTION_FEE: %v", err)
	}
	if got := c.State().ChainParameters()["TRANSACTION_FEE"]; got != 1000 {
		t.Fatalf("stored TRANSACTION_FEE=%d, want 1000", got)
	}
}

func TestStakeLifecycleIncreaseTime(t *testing.T) {
	alice, bob := aliceKey.Address(), bobKey.Address()
	c, err := NewDevnet(Config{Premine: premine(alice, bob), GenesisTimestampMs: testTS})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	broadcastMsg(t, c, aliceKey, core.Transaction_Contract_FreezeBalanceV2Contract, &core.FreezeBalanceV2Contract{
		OwnerAddress: alice.Bytes(), FrozenBalance: 500_000_000, Resource: core.ResourceCode_ENERGY}, 0)
	broadcastMsg(t, c, aliceKey, core.Transaction_Contract_DelegateResourceContract, &core.DelegateResourceContract{
		OwnerAddress: alice.Bytes(), Resource: core.ResourceCode_ENERGY,
		Balance: 200_000_000, ReceiverAddress: bob.Bytes()}, 0)
	broadcastMsg(t, c, aliceKey, core.Transaction_Contract_UnDelegateResourceContract, &core.UnDelegateResourceContract{
		OwnerAddress: alice.Bytes(), Resource: core.ResourceCode_ENERGY,
		Balance: 200_000_000, ReceiverAddress: bob.Bytes()}, 0)
	broadcastMsg(t, c, aliceKey, core.Transaction_Contract_UnfreezeBalanceV2Contract, &core.UnfreezeBalanceV2Contract{
		OwnerAddress: alice.Bytes(), UnfreezeBalance: 500_000_000, Resource: core.ResourceCode_ENERGY}, 0)

	_, info := broadcastMsg(t, c, aliceKey, core.Transaction_Contract_WithdrawExpireUnfreezeContract,
		&core.WithdrawExpireUnfreezeContract{OwnerAddress: alice.Bytes()}, 0)
	if info.WithdrawExpireAmount != 0 {
		t.Fatalf("early withdraw=%d", info.WithdrawExpireAmount)
	}
	before := c.ClockMs()
	now := c.IncreaseTime(14*86_400_000 + 3_600_000) // 14d unfreeze delay + 1h margin over block steps
	if now <= before {
		t.Fatalf("clock did not advance %d -> %d", before, now)
	}
	beforeBal := c.State().GetBalance(toTronAddr(alice))
	_, info2 := broadcastMsg(t, c, aliceKey, core.Transaction_Contract_WithdrawExpireUnfreezeContract,
		&core.WithdrawExpireUnfreezeContract{OwnerAddress: alice.Bytes()}, 0)
	if info2.WithdrawExpireAmount != 500_000_000 {
		t.Fatalf("matured withdraw=%d", info2.WithdrawExpireAmount)
	}
	if delta := c.State().GetBalance(toTronAddr(alice)) - beforeBal; delta != 500_000_000-info2.Fee {
		t.Fatalf("delta=%d want %d", delta, 500_000_000-info2.Fee)
	}
}

func TestTRC20LifecycleDevchain(t *testing.T) {
	alice, bob := aliceKey.Address(), bobKey.Address()
	c, err := NewDevnet(Config{Premine: premine(alice, bob), GenesisTimestampMs: testTS})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	raw, err := os.ReadFile("../tvm/testdata/token.hex")
	if err != nil {
		t.Fatal(err)
	}
	code, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	creation := append(append([]byte{}, code...), wordUint(1000)...)
	_, deployInfo := broadcastMsg(t, c, aliceKey, core.Transaction_Contract_CreateSmartContract, &core.CreateSmartContract{
		OwnerAddress: alice.Bytes(),
		NewContract: &core.SmartContract{
			OriginAddress: alice.Bytes(), Bytecode: creation,
			ConsumeUserResourcePercent: 100, OriginEnergyLimit: 10_000_000, Name: "Token",
		},
	}, 10_000_000_000)
	token, err := tron.AddressFromBytes(deployInfo.ContractAddress)
	if err != nil {
		t.Fatal(err)
	}
	if got := balanceOf(t, c, token, alice); got != 1000 {
		t.Fatalf("supply=%d", got)
	}
	est, err := c.EstimateEnergy(actuator.CallRequest{
		From: alice, To: token,
		Input: selector("transfer(address,uint256)", wordAddr(bob), wordUint(300)),
	})
	if err != nil || est == 0 {
		t.Fatalf("estimate=%d err=%v", est, err)
	}
	logSub, err := c.Bus().SubscribeLogs(context.Background(), eventbus.LogFilter{})
	if err != nil {
		t.Fatal(err)
	}
	defer logSub.Close()
	_, info := broadcastMsg(t, c, aliceKey, core.Transaction_Contract_TriggerSmartContract, &core.TriggerSmartContract{
		OwnerAddress: alice.Bytes(), ContractAddress: token.Bytes(),
		Data: selector("transfer(address,uint256)", wordAddr(bob), wordUint(300)),
	}, est*100)
	if info.Receipt.EnergyUsageTotal != est {
		t.Fatalf("usage=%d want est %d", info.Receipt.EnergyUsageTotal, est)
	}
	if got := balanceOf(t, c, token, bob); got != 300 {
		t.Fatalf("bob token=%d", got)
	}
	select {
	case lev := <-logSub.C():
		if lev.ContractAddress != token {
			t.Fatalf("log addr %s want %s", lev.ContractAddress.Base58(), token.Base58())
		}
		if lev.RawLog == nil || len(lev.RawLog.Address) != 20 {
			t.Fatalf("raw log addr len=%d want 20", len(lev.RawLog.Address))
		}
		if len(lev.Topics) != 3 {
			t.Fatalf("topics=%d", len(lev.Topics))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no ContractLogEvent")
	}
	// REVERT receipt (require fails), mined with FAILED result.
	_, infoR := broadcastMsg(t, c, aliceKey, core.Transaction_Contract_TriggerSmartContract, &core.TriggerSmartContract{
		OwnerAddress: alice.Bytes(), ContractAddress: token.Bytes(),
		Data: selector("transfer(address,uint256)", wordAddr(bob), wordUint(99999)),
	}, 100_000_000)
	if infoR.Receipt.Result != core.Transaction_Result_REVERT || infoR.Result != core.TransactionInfo_FAILED {
		t.Fatalf("revert receipt result=%s info=%s", infoR.Receipt.Result, infoR.Result)
	}
	// OUT_OF_ENERGY at est-1.
	est2, err := c.EstimateEnergy(actuator.CallRequest{
		From: alice, To: token,
		Input: selector("transfer(address,uint256)", wordAddr(bob), wordUint(1)),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, infoO := broadcastMsg(t, c, aliceKey, core.Transaction_Contract_TriggerSmartContract, &core.TriggerSmartContract{
		OwnerAddress: alice.Bytes(), ContractAddress: token.Bytes(),
		Data: selector("transfer(address,uint256)", wordAddr(bob), wordUint(1)),
	}, (est2-1)*100)
	if infoO.Receipt.Result != core.Transaction_Result_OUT_OF_ENERGY {
		t.Fatalf("oog result=%s", infoO.Receipt.Result)
	}
	if got := balanceOf(t, c, token, bob); got != 300 {
		t.Fatalf("bob after failures=%d want 300", got)
	}
}

func TestSnapshotRevert(t *testing.T) {
	alice, bob := aliceKey.Address(), bobKey.Address()
	c, err := NewDevnet(Config{Premine: premine(alice, bob), GenesisTimestampMs: testTS})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	transfer(t, c, aliceKey, bob, 10_000_000)
	snapBalAlice := c.State().GetBalance(toTronAddr(alice))
	snapBalBob := c.State().GetBalance(toTronAddr(bob))
	headAtSnap, _ := c.Head()
	snap := c.Snapshot()

	// Three blocks of activity, incl. a contract deployment.
	postID, _ := transfer(t, c, aliceKey, bob, 20_000_000)
	raw, _ := os.ReadFile("../tvm/testdata/token.hex")
	code, _ := hex.DecodeString(strings.TrimSpace(string(raw)))
	creation := append(append([]byte{}, code...), wordUint(777)...)
	_, depInfo := broadcastMsg(t, c, aliceKey, core.Transaction_Contract_CreateSmartContract, &core.CreateSmartContract{
		OwnerAddress: alice.Bytes(),
		NewContract:  &core.SmartContract{OriginAddress: alice.Bytes(), Bytecode: creation, ConsumeUserResourcePercent: 100, OriginEnergyLimit: 10_000_000},
	}, 10_000_000_000)
	token, _ := tron.AddressFromBytes(depInfo.ContractAddress)
	transfer(t, c, aliceKey, bob, 30_000_000)
	if h, _ := c.Head(); h != headAtSnap+3 {
		t.Fatalf("head=%d want +%d", h, 3)
	}
	if got := balanceOf(t, c, token, alice); got != 777 {
		t.Fatalf("pre-revert supply=%d", got)
	}
	if err := c.Revert(snap); err != nil {
		t.Fatal(err)
	}
	if h, _ := c.Head(); h != headAtSnap {
		t.Fatalf("head after revert=%d want %d", h, headAtSnap)
	}
	if c.State().GetBalance(toTronAddr(alice)) != snapBalAlice || c.State().GetBalance(toTronAddr(bob)) != snapBalBob {
		t.Fatal("balances not reverted")
	}
	if _, ok := c.TransactionByID(postID); ok {
		t.Fatal("post-snapshot tx still visible after revert")
	}
	if _, err := c.BlockByNum(headAtSnap + 1); !errors.Is(err, ErrBlockNotFound) {
		t.Fatalf("post-snapshot block visible: %v", err)
	}
	if c.State().IsContract(toTronAddr(token)) {
		t.Fatal("contract still deployed after revert")
	}
	// Chain remains usable; heights continue from the reverted head.
	transfer(t, c, aliceKey, bob, 1_000_000)
	if h, _ := c.Head(); h != headAtSnap+1 {
		t.Fatalf("head after post-revert tx=%d", h)
	}
	if err := c.Revert(snap); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("double revert err=%v want consumed snapshot", err)
	}
}

func TestAdminControlsAndSolidLag(t *testing.T) {
	alice, bob := aliceKey.Address(), bobKey.Address()
	c, err := NewDevnet(Config{
		Premine: premine(alice, bob), GenesisTimestampMs: testTS, SolidLag: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	transfer(t, c, aliceKey, bob, 1_000_000)
	if h, s := headSolid(c); h != 1 || s != 0 {
		t.Fatalf("head=%d solid=%d want 1/0", h, s)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	if err := c.WaitForSolid(ctx); err == nil {
		t.Fatal("WaitForSolid resolved early with lag")
	}
	cancel()
	if _, err := c.Mine(2, 0); err != nil {
		t.Fatal(err)
	}
	if h, s := headSolid(c); h != 3 || s != 1 {
		t.Fatalf("head=%d solid=%d want 3/1", h, s)
	}
	// SetAccountBalance creates and funds a fresh account.
	carol := carolKey.Address()
	if err := c.SetAccountBalance(carol, tron.SUN(7_000_000)); err != nil {
		t.Fatal(err)
	}
	if got := c.State().GetBalance(toTronAddr(carol)); got != 7_000_000 {
		t.Fatalf("carol=%d", got)
	}
	// SetChainParameter affects subsequent bandwidth pricing.
	if err := c.SetChainParameter("TRANSACTION_FEE", 5); err != nil {
		t.Fatal(err)
	}
	_, info := transfer(t, c, aliceKey, bob, 1_000_000)
	if info.Receipt.NetFee == 0 || info.Receipt.NetFee%5 != 0 {
		t.Fatalf("netFee=%d not priced at 5 SUN/byte", info.Receipt.NetFee)
	}
	if err := c.SetChainParameter("", 1); err == nil {
		t.Fatal("empty param key accepted")
	}
}

func headSolid(c *Chain) (uint64, uint64) {
	h, _ := c.Head()
	return h, c.SolidHeight()
}

// --- fork mode mock ---

type mockNative struct {
	alice   tron.Address
	account *forkfetch.Account
	genesis forkfetch.BlockHeader
	head    forkfetch.BlockHeader
}

func (m *mockNative) Account(_ context.Context, addr forkfetch.Address) (*forkfetch.Account, error) {
	if addr == forkfetch.Address(m.alice) {
		return m.account, nil
	}
	return nil, forkfetch.ErrNotFound
}
func (m *mockNative) Contract(_ context.Context, _ forkfetch.Address) (*forkfetch.Contract, error) {
	return nil, forkfetch.ErrNotFound
}
func (m *mockNative) AssetIssue(_ context.Context, _ string) (*forkfetch.AssetIssue, error) {
	return nil, forkfetch.ErrNotFound
}
func (m *mockNative) ChainParameters(_ context.Context) (forkfetch.ChainParameters, error) {
	return forkfetch.ChainParameters{"energyFee": 100}, nil
}
func (m *mockNative) NowBlock(_ context.Context) (*forkfetch.BlockHeader, error) {
	h := m.head
	return &h, nil
}
func (m *mockNative) BlockByNum(_ context.Context, num uint64) (*forkfetch.BlockHeader, error) {
	switch num {
	case 0:
		g := m.genesis
		return &g, nil
	case m.head.Number:
		h := m.head
		return &h, nil
	}
	return nil, forkfetch.ErrNotFound
}

func TestForkMode(t *testing.T) {
	alice, bob := aliceKey.Address(), bobKey.Address()
	forkWitness := daveKey.Address()
	ops := make([]byte, 32)
	for i := range ops {
		ops[i] = 0xff
	}
	genesisID := forkfetch.Hash(sha256.Sum256([]byte("fork-genesis")))
	headID := forkfetch.Hash(sha256.Sum256([]byte("fork-head")))
	// Embed height in the head ID like a real TRON BlockID.
	hid := tron.NewBlockID(100, sha256.Sum256([]byte("fork-head")))
	headID = forkfetch.Hash(hid)
	mock := &mockNative{
		alice: alice,
		account: &forkfetch.Account{
			Address: forkfetch.Address(alice), Balance: 5_000_000_000,
			OwnerPermission: &forkfetch.Permission{
				Type: "", ID: 0, Threshold: 1,
				Keys: []forkfetch.PermissionKey{{Address: forkfetch.Address(alice), Weight: 1}},
			},
			ActivePermissions: []forkfetch.Permission{{
				Type: "Active", ID: 2, Threshold: 1, Operations: forkfetch.HexBytes(ops),
				Keys: []forkfetch.PermissionKey{{Address: forkfetch.Address(alice), Weight: 1}},
			}},
		},
		genesis: forkfetch.BlockHeader{
			Number: 0, ID: genesisID, Timestamp: testTS - 300_000_000,
			WitnessAddress: forkfetch.Address(forkWitness),
		},
		head: forkfetch.BlockHeader{
			Number: 100, ID: headID, ParentID: genesisID, Timestamp: testTS,
			WitnessAddress: forkfetch.Address(forkWitness), Version: 1,
		},
	}
	fetcher, err := forkfetch.New(context.Background(), forkfetch.Config{Native: mock})
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewFork(Config{Fetcher: fetcher})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	head, id := c.Head()
	if head != 100 || id != tron.BlockID(headID) {
		t.Fatalf("fork head=%d id=%s", head, id.Hex())
	}
	if _, err := c.BlockByNum(100); err != nil {
		t.Fatalf("anchor block: %v", err)
	}
	if _, err := c.BlockByNum(99); !errors.Is(err, ErrBlockNotFound) {
		t.Fatalf("pre-anchor block visible: %v", err)
	}
	// Remote balance is visible through the fork overlay.
	if got := c.State().GetBalance(toTronAddr(alice)); got != 5_000_000_000 {
		t.Fatalf("fork alice balance=%d", got)
	}
	// A tx built against the fork anchor (ref_block from head) mines at 101.
	_, info := transfer(t, c, aliceKey, bob, 50_000_000)
	if info.Fee == 0 {
		t.Fatal("fork tx fee not charged")
	}
	head, _ = c.Head()
	if head != 101 {
		t.Fatalf("head after fork tx=%d want 101", head)
	}
	blk, _ := c.BlockByNum(101)
	if !bytes.Equal(blk.BlockHeader.RawData.ParentHash, hid.Bytes()) {
		t.Fatal("fork block parent != anchor id")
	}
	if got := c.State().GetBalance(toTronAddr(alice)); got != 5_000_000_000-50_000_000-info.Fee {
		t.Fatalf("fork alice after=%d", got)
	}
	if got := c.State().GetBalance(toTronAddr(bob)); got != 50_000_000 {
		t.Fatalf("fork bob=%d (auto-created on fork overlay)", got)
	}
	if err := c.WaitForSolid(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Fork mode without a fetcher is a config error.
	if _, err := NewFork(Config{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("fork without fetcher err=%v", err)
	}
}
