package actuator

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"os"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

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

type deployedToken struct {
	addr tron.Address
}

func (e *testEnv) deployToken(t *testing.T) deployedToken {
	t.Helper()
	raw, err := os.ReadFile("../tvm/testdata/token.hex")
	if err != nil {
		t.Fatal(err)
	}
	code, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	creation := append(append([]byte{}, code...), wordUint(1000)...)
	msg := &core.CreateSmartContract{
		OwnerAddress: e.alice.Bytes(),
		NewContract: &core.SmartContract{
			OriginAddress:              e.alice.Bytes(),
			Bytecode:                   creation,
			ConsumeUserResourcePercent: 100,
			OriginEnergyLimit:          10_000_000,
			Name:                       "Token",
		},
	}
	tx := e.build(t, aliceKey, msg, 0, 10_000_000_000)
	info, ret := e.process(t, tx)
	if ret.ContractRet != core.Transaction_Result_SUCCESS {
		t.Fatalf("deploy ret=%s res=%q", ret.ContractRet.String(), info.ResMessage)
	}
	addrBytes := info.ContractAddress
	if len(addrBytes) != 21 {
		t.Fatalf("contract address len=%d", len(addrBytes))
	}
	addr, err := tron.AddressFromBytes(addrBytes)
	if err != nil {
		t.Fatal(err)
	}
	want := toPubAddr(tvm.DeployAddress(state.Hash(TxIDOf(tx)), toTronAddr(e.alice)))
	if addr != want {
		t.Fatalf("deploy addr %s want %s (keccak(txID||owner))", addr.Base58(), want.Base58())
	}
	rec, ok := e.db.ContractRecordOf(toTronAddr(addr))
	if !ok || rec.Origin != toTronAddr(e.alice) || rec.ConsumeUserResourcePercent != 100 {
		t.Fatalf("contract record %+v ok=%v", rec, ok)
	}
	if len(e.db.GetCode(toTronAddr(addr))) == 0 {
		t.Fatal("runtime code not stored")
	}
	if info.Receipt.EnergyUsageTotal == 0 || info.Receipt.EnergyFee == 0 {
		t.Fatalf("deploy energy not billed: %+v", info.Receipt)
	}
	return deployedToken{addr: addr}
}

func tokenCreationCode(t *testing.T, supply uint64) []byte {
	t.Helper()
	raw, err := os.ReadFile("../tvm/testdata/token.hex")
	if err != nil {
		t.Fatal(err)
	}
	code, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	return append(append([]byte{}, code...), wordUint(supply)...)
}

// deployTokenPercent deploys the test token with explicit energy-sharing
// parameters and returns its address.
func (e *testEnv) deployTokenPercent(t *testing.T, percent, originLimit int64) tron.Address {
	t.Helper()
	msg := &core.CreateSmartContract{
		OwnerAddress: e.alice.Bytes(),
		NewContract: &core.SmartContract{
			OriginAddress:              e.alice.Bytes(),
			Bytecode:                   tokenCreationCode(t, 1000),
			ConsumeUserResourcePercent: percent,
			OriginEnergyLimit:          originLimit,
			Name:                       "Token",
		},
	}
	tx := e.build(t, aliceKey, msg, 0, 10_000_000_000)
	info, ret := e.process(t, tx)
	if ret.ContractRet != core.Transaction_Result_SUCCESS {
		t.Fatalf("deploy ret=%s res=%q", ret.ContractRet.String(), info.ResMessage)
	}
	addr, err := tron.AddressFromBytes(info.ContractAddress)
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

func (e *testEnv) tokenBalanceOf(t *testing.T, token, who tron.Address) uint64 {
	t.Helper()
	data, used, _, revertReason, vmRes, err := e.proc.SimulateCall(CallRequest{
		From: e.alice, To: token,
		Input: selector("balanceOf(address)", wordAddr(who)),
	})
	if err != nil || revertReason != nil || vmRes != core.Transaction_Result_SUCCESS {
		t.Fatalf("balanceOf simulate err=%v revert=%v res=%s", err, revertReason, vmRes)
	}
	_ = used
	if len(data) != 32 {
		t.Fatalf("balanceOf len=%d", len(data))
	}
	return binary.BigEndian.Uint64(data[24:])
}

func (e *testEnv) triggerToken(t *testing.T, token tron.Address, data []byte, feeLimit int64) (*core.TransactionInfo, *core.Transaction_Result, *core.Transaction) {
	t.Helper()
	msg := &core.TriggerSmartContract{
		OwnerAddress: e.alice.Bytes(), ContractAddress: token.Bytes(), Data: data,
	}
	tx := e.build(t, aliceKey, msg, 0, feeLimit)
	info, ret, err := e.proc.Process(tx)
	if err != nil {
		t.Fatalf("trigger process (hard): %v", err)
	}
	return info, ret, tx
}

func TestSmartContractLifecycle(t *testing.T) {
	e := newTestEnv(t, false)
	tok := e.deployToken(t)
	if got := e.tokenBalanceOf(t, tok.addr, e.alice); got != 1000 {
		t.Fatalf("supply=%d", got)
	}
	// SimulateCall: transfer inside the snapshot only; no persistence.
	simData, simEnergy, simLogs, simRevert, simRes, err := e.proc.SimulateCall(CallRequest{
		From: e.alice, To: tok.addr,
		Input: selector("transfer(address,uint256)", wordAddr(e.bob), wordUint(300)),
	})
	if err != nil || simRevert != nil || simRes != core.Transaction_Result_SUCCESS {
		t.Fatalf("simulate transfer err=%v revert=%v res=%s", err, simRevert, simRes)
	}
	if len(simData) != 32 || simData[31] != 1 {
		t.Fatalf("simulate return=%x", simData)
	}
	if simEnergy == 0 || len(simLogs) != 1 {
		t.Fatalf("simulate energy=%d logs=%d", simEnergy, len(simLogs))
	}
	if got := e.tokenBalanceOf(t, tok.addr, e.bob); got != 0 {
		t.Fatalf("simulate leaked state: bob=%d", got)
	}
	// EstimateEnergy matches the simulation.
	est, err := e.proc.EstimateEnergy(CallRequest{
		From: e.alice, To: tok.addr,
		Input: selector("transfer(address,uint256)", wordAddr(e.bob), wordUint(300)),
	})
	if err != nil || est != simEnergy {
		t.Fatalf("estimate=%d err=%v simulate=%d", est, err, simEnergy)
	}
	// Real broadcast transfer.
	before := e.bal(e.alice)
	info, ret, _ := e.triggerToken(t, tok.addr,
		selector("transfer(address,uint256)", wordAddr(e.bob), wordUint(300)), 10_000_000_000)
	if ret.ContractRet != core.Transaction_Result_SUCCESS || ret.Ret != core.Transaction_Result_SUCESS {
		t.Fatalf("transfer ret=%s contractRet=%s", ret.Ret, ret.ContractRet)
	}
	if got := e.tokenBalanceOf(t, tok.addr, e.bob); got != 300 {
		t.Fatalf("bob token=%d want 300", got)
	}
	if got := e.tokenBalanceOf(t, tok.addr, e.alice); got != 700 {
		t.Fatalf("alice token=%d want 700", got)
	}
	r := info.Receipt
	if r.EnergyUsageTotal != simEnergy || r.EnergyFee != simEnergy*100 {
		t.Fatalf("receipt energy used=%d fee=%d want %d/%d", r.EnergyUsageTotal, r.EnergyFee, simEnergy, simEnergy*100)
	}
	// Log address: java-tron LogInfo uses getLast20Bytes() — 20 bytes,
	// no 0x41 prefix.
	if len(info.Log) != 1 || len(info.Log[0].Address) != 20 {
		t.Fatalf("logs=%+v", info.Log)
	}
	evm := tok.addr.EVM()
	if !bytes.Equal(info.Log[0].Address, evm[:]) {
		t.Fatalf("log addr %x want EVM %x", info.Log[0].Address, evm[:])
	}
	if len(info.Log[0].Topics) != 3 {
		t.Fatalf("topics=%d", len(info.Log[0].Topics))
	}
	if e.bal(e.alice) != before-info.Fee {
		t.Fatalf("alice charge: bal=%d before=%d fee=%d", e.bal(e.alice), before, info.Fee)
	}
}

func TestSmartContractRevertAndOutOfEnergy(t *testing.T) {
	e := newTestEnv(t, false)
	tok := e.deployToken(t)
	const feeLimit = 100_000_000 // budget 1,000,000 energy at 100 SUN

	// REVERT: transfer more than balance (Token.sol require).
	info, ret, _ := e.triggerToken(t, tok.addr,
		selector("transfer(address,uint256)", wordAddr(e.bob), wordUint(5000)), feeLimit)
	if ret.ContractRet != core.Transaction_Result_REVERT {
		t.Fatalf("contractRet=%s", ret.ContractRet.String())
	}
	if ret.Ret != core.Transaction_Result_FAILED {
		t.Fatalf("ret=%s", ret.Ret.String())
	}
	if len(info.ContractResult) == 0 || !bytes.Contains(info.ContractResult[0], []byte("insufficient balance")) {
		t.Fatalf("revert data=%x", info.ContractResult)
	}
	usedRevert := info.Receipt.EnergyUsageTotal
	if usedRevert == 0 || usedRevert >= feeLimit/100 {
		t.Fatalf("revert energy=%d, want 0<used<%d (unused refunded)", usedRevert, feeLimit/100)
	}
	if info.Receipt.EnergyFee != usedRevert*100 {
		t.Fatalf("revert energyFee=%d want %d", info.Receipt.EnergyFee, usedRevert*100)
	}
	if got := e.tokenBalanceOf(t, tok.addr, e.bob); got != 0 {
		t.Fatalf("revert leaked: bob=%d", got)
	}
	if len(info.Log) != 0 {
		t.Fatalf("revert logs=%d", len(info.Log))
	}

	// OUT_OF_ENERGY: exact energy succeeds, one less burns everything.
	est, err := e.proc.EstimateEnergy(CallRequest{
		From: e.alice, To: tok.addr,
		Input: selector("transfer(address,uint256)", wordAddr(e.bob), wordUint(1)),
	})
	if err != nil {
		t.Fatalf("estimate: %v", err)
	}
	info2, ret2, _ := e.triggerToken(t, tok.addr,
		selector("transfer(address,uint256)", wordAddr(e.bob), wordUint(1)), (est-1)*100)
	if ret2.ContractRet != core.Transaction_Result_OUT_OF_ENERGY {
		t.Fatalf("contractRet=%s", ret2.ContractRet.String())
	}
	if info2.Receipt.EnergyUsageTotal != est-1 {
		t.Fatalf("oog energy used=%d want %d", info2.Receipt.EnergyUsageTotal, est-1)
	}
	if got := e.tokenBalanceOf(t, tok.addr, e.bob); got != 0 {
		t.Fatalf("oog leaked: bob=%d", got)
	}
	// Exact budget succeeds.
	_, ret3, _ := e.triggerToken(t, tok.addr,
		selector("transfer(address,uint256)", wordAddr(e.bob), wordUint(1)), est*100)
	if ret3.ContractRet != core.Transaction_Result_SUCCESS {
		t.Fatalf("exact budget ret=%s", ret3.ContractRet.String())
	}
}

func TestTriggerNonContractAndUpdateSettings(t *testing.T) {
	e := newTestEnv(t, false)
	// Trigger to an EOA (not a deployed contract) is a hard reject.
	tx := e.build(t, aliceKey, &core.TriggerSmartContract{
		OwnerAddress: e.alice.Bytes(), ContractAddress: e.bob.Bytes(), Data: []byte{0x1}}, 0, 1_000_000)
	if err := e.processErr(tx); err == nil {
		t.Fatal("trigger to EOA accepted")
	}
	tok := e.deployToken(t)
	// UpdateSetting by non-origin rejected; by origin works.
	tx2 := e.build(t, bobKey, &core.UpdateSettingContract{
		OwnerAddress: e.bob.Bytes(), ContractAddress: tok.addr.Bytes(),
		ConsumeUserResourcePercent: 50}, 0, 1_000_000)
	if err := e.processErr(tx2); err == nil {
		t.Fatal("non-origin UpdateSetting accepted")
	}
	e.process(t, e.build(t, aliceKey, &core.UpdateSettingContract{
		OwnerAddress: e.alice.Bytes(), ContractAddress: tok.addr.Bytes(),
		ConsumeUserResourcePercent: 50}, 0, 1_000_000))
	rec, _ := e.db.ContractRecordOf(toTronAddr(tok.addr))
	if rec.ConsumeUserResourcePercent != 50 {
		t.Fatalf("percent=%d", rec.ConsumeUserResourcePercent)
	}
	e.process(t, e.build(t, aliceKey, &core.UpdateEnergyLimitContract{
		OwnerAddress: e.alice.Bytes(), ContractAddress: tok.addr.Bytes(),
		OriginEnergyLimit: 12345}, 0, 1_000_000))
	rec, _ = e.db.ContractRecordOf(toTronAddr(tok.addr))
	if rec.OriginEnergyLimit != 12345 || rec.ConsumeUserResourcePercent != 50 {
		t.Fatalf("limit=%d percent=%d", rec.OriginEnergyLimit, rec.ConsumeUserResourcePercent)
	}
	// Invalid percent rejected.
	if err := e.processErr(e.build(t, aliceKey, &core.UpdateSettingContract{
		OwnerAddress: e.alice.Bytes(), ContractAddress: tok.addr.Bytes(),
		ConsumeUserResourcePercent: 101}, 0, 1_000_000)); err == nil {
		t.Fatal("percent 101 accepted")
	}
}

func TestOriginEnergySplit(t *testing.T) {
	e := newTestEnv(t, false)
	raw, err := os.ReadFile("../tvm/testdata/token.hex")
	if err != nil {
		t.Fatal(err)
	}
	code, _ := hex.DecodeString(strings.TrimSpace(string(raw)))
	creation := append(append([]byte{}, code...), wordUint(1000)...)
	// Deploy at 100 then UpdateSetting to 50 with an origin limit
	// (the P1-4 percent=0 creation path is covered separately below).
	tok := e.deployToken(t)
	e.process(t, e.build(t, aliceKey, &core.UpdateSettingContract{
		OwnerAddress: e.alice.Bytes(), ContractAddress: tok.addr.Bytes(),
		ConsumeUserResourcePercent: 50}, 0, 1_000_000))
	e.process(t, e.build(t, aliceKey, &core.UpdateEnergyLimitContract{
		OwnerAddress: e.alice.Bytes(), ContractAddress: tok.addr.Bytes(),
		OriginEnergyLimit: 1_000_000}, 0, 1_000_000))
	// Origin == caller here, so the split consolidates onto the caller
	// (documented): total energy equals the simulated amount.
	est, err := e.proc.EstimateEnergy(CallRequest{
		From: e.alice, To: tok.addr,
		Input: selector("transfer(address,uint256)", wordAddr(e.bob), wordUint(7)),
	})
	if err != nil {
		t.Fatal(err)
	}
	info, ret, _ := e.triggerToken(t, tok.addr,
		selector("transfer(address,uint256)", wordAddr(e.bob), wordUint(7)), 10_000_000_000)
	if ret.ContractRet != core.Transaction_Result_SUCCESS {
		t.Fatalf("ret=%s", ret.ContractRet.String())
	}
	if info.Receipt.EnergyUsageTotal != est || info.Receipt.OriginEnergyUsage != 0 {
		t.Fatalf("usage total=%d origin=%d want %d/0", info.Receipt.EnergyUsageTotal, info.Receipt.OriginEnergyUsage, est)
	}
	_ = creation
}

// P1-4: percent=0 at creation is stored as 0 ("developer pays all"), and
// origin_energy_limit <= 0 is rejected at creation.
func TestP14PercentZeroStoredAndOriginLimitValidated(t *testing.T) {
	e := newTestEnv(t, false)
	addr := e.deployTokenPercent(t, 0, 50_000)
	rec, ok := e.db.ContractRecordOf(toTronAddr(addr))
	if !ok || rec.ConsumeUserResourcePercent != 0 || rec.OriginEnergyLimit != 50_000 {
		t.Fatalf("stored record %+v ok=%v, want percent=0 limit=50000", rec, ok)
	}
	mk := func(percent, limit int64) *core.CreateSmartContract {
		return &core.CreateSmartContract{
			OwnerAddress: e.alice.Bytes(),
			NewContract: &core.SmartContract{
				OriginAddress:              e.alice.Bytes(),
				Bytecode:                   tokenCreationCode(t, 1000),
				ConsumeUserResourcePercent: percent,
				OriginEnergyLimit:          limit,
			},
		}
	}
	for _, tc := range []struct {
		name          string
		percent, edit int64
	}{
		{"origin limit 0", 100, 0},
		{"origin limit -1", 100, -1},
		{"percent -1", -1, 10_000},
		{"percent 101", 101, 10_000},
	} {
		limit := tc.edit
		if tc.name == "origin limit 0" || tc.name == "origin limit -1" {
			limit = tc.edit
		} else {
			limit = 10_000
		}
		tx := e.build(t, aliceKey, mk(tc.percent, limit), 0, 10_000_000_000)
		if err := e.processErr(tx); err == nil {
			t.Errorf("%s: deploy accepted, want CONTRACT_VALIDATE rejection", tc.name)
		}
	}
}

// P1-2: the caller's TRX-backed energy is capped by the liquid balance:
// 1 TRX with a 15,000-TRX fee_limit runs out of energy at 1 TRX/fee.
func TestP12CallerBalanceCapsEnergy(t *testing.T) {
	e := newTestEnv(t, false)
	// Stake bandwidth so the deploy's byte fee is not the binding limit.
	e.process(t, e.build(t, aliceKey, &core.FreezeBalanceV2Contract{
		OwnerAddress: e.alice.Bytes(), FrozenBalance: 100_000_000, Resource: core.ResourceCode_BANDWIDTH}, 0, 0))
	e.db.SetBalance(toTronAddr(e.alice), 1_000_000) // 1 TRX liquid
	if got := e.proc.stakedEnergyAvailable(e.alice); got != 0 {
		t.Fatalf("staked energy=%d, want 0 (bandwidth stake only)", got)
	}
	msg := &core.CreateSmartContract{
		OwnerAddress: e.alice.Bytes(),
		NewContract: &core.SmartContract{
			OriginAddress:              e.alice.Bytes(),
			Bytecode:                   tokenCreationCode(t, 1000),
			ConsumeUserResourcePercent: 100,
			OriginEnergyLimit:          10_000_000,
		},
	}
	tx := e.build(t, aliceKey, msg, 0, 15_000_000_000)
	info, ret, err := e.proc.Process(tx)
	if err != nil {
		t.Fatalf("process: %v", err)
	}
	if ret.ContractRet != core.Transaction_Result_OUT_OF_ENERGY {
		t.Fatalf("contractRet=%s, want OUT_OF_ENERGY (res=%q)", ret.ContractRet.String(), info.ResMessage)
	}
	if got := info.Receipt.EnergyUsageTotal; got != 10_000 {
		t.Fatalf("energy used=%d, want 10000 (1 TRX / 100 SUN)", got)
	}
}

// triggerAsBob runs balanceOf(alice) against token as a third-party call.
func (e *testEnv) triggerAsBob(t *testing.T, token tron.Address) (*core.TransactionInfo, *core.Transaction_Result) {
	t.Helper()
	msg := &core.TriggerSmartContract{
		OwnerAddress: e.bob.Bytes(), ContractAddress: token.Bytes(),
		Data: selector("balanceOf(address)", wordAddr(e.alice)),
	}
	tx := e.build(t, bobKey, msg, 0, 10_000_000_000)
	return e.process(t, tx)
}

// P1-3a: with consume=30 and an unstaked origin holding 100 TRX liquid, a
// third-party trigger leaves the origin's TRX untouched; caller pays all.
func TestP13OriginNeverBurnsLiquidTRX(t *testing.T) {
	e := newTestEnv(t, false)
	token := e.deployTokenPercent(t, 30, 1_000_000)
	e.db.SetBalance(toTronAddr(e.alice), 100_000_000) // 100 TRX, no stake
	if got := e.proc.stakedEnergyAvailable(e.alice); got != 0 {
		t.Fatalf("origin staked=%d, want 0", got)
	}
	info, ret := e.triggerAsBob(t, token)
	if ret.ContractRet != core.Transaction_Result_SUCCESS {
		t.Fatalf("ret=%s res=%q", ret.ContractRet.String(), info.ResMessage)
	}
	used := info.Receipt.EnergyUsageTotal
	if used <= 0 {
		t.Fatalf("used=%d", used)
	}
	if info.Receipt.OriginEnergyUsage != 0 || info.Receipt.EnergyUsage != used {
		t.Fatalf("origin=%d caller=%d total=%d, want origin 0 caller all", info.Receipt.OriginEnergyUsage, info.Receipt.EnergyUsage, used)
	}
	if info.Receipt.EnergyFee != used*100 {
		t.Fatalf("energyFee=%d, want caller burn %d", info.Receipt.EnergyFee, used*100)
	}
	if got := e.bal(e.alice); got != 100_000_000 {
		t.Fatalf("origin liquid balance=%d, want untouched 100 TRX", got)
	}
}

// P1-3b: with staked origin energy, the origin pays its capped share from
// stake only: min(70% of used, origin_energy_limit, staked available).
func TestP13OriginStakedPaysCappedShare(t *testing.T) {
	e := newTestEnv(t, false)
	token := e.deployTokenPercent(t, 30, 1_000_000)
	e.process(t, e.build(t, aliceKey, &core.FreezeBalanceV2Contract{
		OwnerAddress: e.alice.Bytes(), FrozenBalance: 5_000_000_000, Resource: core.ResourceCode_ENERGY}, 0, 0))
	availBefore := e.proc.stakedEnergyAvailable(e.alice)
	balBefore := e.bal(e.alice)
	if availBefore <= 0 {
		t.Fatalf("origin staked=%d, want >0", availBefore)
	}
	info, ret := e.triggerAsBob(t, token)
	if ret.ContractRet != core.Transaction_Result_SUCCESS {
		t.Fatalf("ret=%s res=%q", ret.ContractRet.String(), info.ResMessage)
	}
	used := info.Receipt.EnergyUsageTotal
	wantOrigin := used - used*30/100
	if wantOrigin > 1_000_000 {
		wantOrigin = 1_000_000
	}
	if wantOrigin > availBefore {
		wantOrigin = availBefore
	}
	if wantOrigin <= 0 {
		t.Fatalf("wantOrigin=%d used=%d avail=%d", wantOrigin, used, availBefore)
	}
	if info.Receipt.OriginEnergyUsage != wantOrigin {
		t.Fatalf("origin=%d, want capped share %d (used=%d)", info.Receipt.OriginEnergyUsage, wantOrigin, used)
	}
	if info.Receipt.EnergyUsage != used-wantOrigin {
		t.Fatalf("caller=%d, want %d", info.Receipt.EnergyUsage, used-wantOrigin)
	}
	if info.Receipt.EnergyFee != (used-wantOrigin)*100 {
		t.Fatalf("energyFee=%d, want %d", info.Receipt.EnergyFee, (used-wantOrigin)*100)
	}
	if got := e.bal(e.alice); got != balBefore {
		t.Fatalf("origin liquid %d -> %d, want unchanged (staked only)", balBefore, got)
	}
	if got := e.proc.stakedEnergyAvailable(e.alice); got != availBefore-wantOrigin {
		t.Fatalf("origin staked after=%d, want %d", got, availBefore-wantOrigin)
	}
}

// P1-4 (settlement side): a contract deployed with percent=0 and a staked
// origin bills 100% of a third-party trigger to the origin's stake
// (capped by origin_energy_limit), 0 to the caller.
func TestP14PercentZeroOriginPaysAll(t *testing.T) {
	e := newTestEnv(t, false)
	token := e.deployTokenPercent(t, 0, 50_000)
	e.process(t, e.build(t, aliceKey, &core.FreezeBalanceV2Contract{
		OwnerAddress: e.alice.Bytes(), FrozenBalance: 5_000_000_000, Resource: core.ResourceCode_ENERGY}, 0, 0))
	availBefore := e.proc.stakedEnergyAvailable(e.alice)
	balBefore := e.bal(e.alice)
	bobBefore := e.bal(e.bob)
	info, ret := e.triggerAsBob(t, token)
	if ret.ContractRet != core.Transaction_Result_SUCCESS {
		t.Fatalf("ret=%s res=%q", ret.ContractRet.String(), info.ResMessage)
	}
	used := info.Receipt.EnergyUsageTotal
	wantOrigin := min(used, min(int64(50_000), availBefore))
	if wantOrigin <= 0 {
		t.Fatalf("wantOrigin=%d used=%d avail=%d", wantOrigin, used, availBefore)
	}
	if info.Receipt.OriginEnergyUsage != wantOrigin || info.Receipt.EnergyUsage != used-wantOrigin {
		t.Fatalf("origin=%d caller=%d used=%d, want origin %d", info.Receipt.OriginEnergyUsage, info.Receipt.EnergyUsage, used, wantOrigin)
	}
	if got := e.bal(e.alice); got != balBefore {
		t.Fatalf("origin liquid %d -> %d, want unchanged", balBefore, got)
	}
	// Caller paid only fees: total drop equals info.Fee (energy burn share
	// is (used-wantOrigin)*fee, zero when the origin covers everything).
	if got := bobBefore - e.bal(e.bob); got != info.Fee {
		t.Fatalf("bob paid %d, want info.Fee %d", got, info.Fee)
	}
	if info.Receipt.EnergyFee != (used-wantOrigin)*100 {
		t.Fatalf("energyFee=%d, want %d", info.Receipt.EnergyFee, (used-wantOrigin)*100)
	}
}
