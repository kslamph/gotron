package state

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/internal/tvm"
)

func word64(v uint64) Hash {
	var h Hash
	binary.BigEndian.PutUint64(h[24:], v)
	return h
}

func addrWordHash(a TronAddr) Hash {
	var h Hash
	copy(h[12:], a[1:])
	return h
}

// balanceSlot is the Solidity mapping slot for balanceOf[a] (slot 0).
func balanceSlot(a TronAddr) Hash {
	var buf [64]byte
	copy(buf[12:32], a[1:])
	// word 2 (slot number 0) is all zero
	return tvm.Keccak256(buf[:])
}

func selectorOf(sig string, args ...Hash) []byte {
	h := tvm.Keccak256([]byte(sig))
	out := append([]byte(nil), h[:4]...)
	for _, a := range args {
		out = append(out, a[:]...)
	}
	return out
}

var testTxID = Hash{0x42}

// deployRuntime deploys the TRC-20 fixture on a throwaway Mem state and
// returns its runtime bytecode (what a fork upstream would serve).
func deployRuntime(t *testing.T, owner TronAddr) []byte {
	t.Helper()
	raw, err := os.ReadFile("../tvm/testdata/token.hex")
	if err != nil {
		t.Fatal(err)
	}
	code, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	mem := NewMem(Options{BlockTimestampMs: ts0})
	mem.BeginTx(testTxID, ts0)
	evm := tvm.New(mem, mem, tvm.DefaultConfig(), tvm.TxContext{TxID: testTxID})
	supply := word64(1000)
	res := evm.Create(tvm.Message{Caller: owner, Input: append(code, supply[:]...), EnergyLimit: 10_000_000})
	if res.Err != nil {
		t.Fatalf("fixture deploy: %v", res.Err)
	}
	runtime := mem.GetCode(res.ContractAddress)
	if len(runtime) == 0 {
		t.Fatal("fixture runtime code empty")
	}
	return runtime
}

// TestTVMForkTRC20Integration is the end-to-end fork check: a real
// tvm.StateDB over a ForkBackend (mocked forkfetch upstreams serving TRC-20
// runtime bytecode from internal/tvm/testdata) executing balanceOf/transfer,
// with overlay updates, LOG3, snapshot revert to clean remote state, and a
// sticky forkfetch failure aborting execution.
func TestTVMForkTRC20Integration(t *testing.T) {
	owner, other, token := addr(0xaa), addr(0xbb), addr(0xcc)
	runtime := deployRuntime(t, owner)

	native, storage := baseMock()
	native.accounts[faAddr(owner)] = &forkfetch.Account{Address: faAddr(owner), Balance: 100_000_000}
	native.accounts[faAddr(other)] = &forkfetch.Account{Address: faAddr(other), Balance: 1_000_000}
	native.accounts[faAddr(token)] = &forkfetch.Account{Address: faAddr(token), Type: "Contract", Balance: 555}
	native.contracts[faAddr(token)] = &forkfetch.Contract{
		Address: faAddr(token), OriginAddress: faAddr(owner),
		RuntimeCode: runtime, ConsumeUserResourcePercent: 100,
	}
	storage.slots[slotKeyOf(token, balanceSlot(owner))] = forkfetch.Hash(word64(1000))
	storage.slots[slotKeyOf(token, Hash{31: 1})] = forkfetch.Hash(word64(1000)) // totalSupply

	fetcher := newMockFetcher(t, native, storage)
	s := NewFork(fetcher, Options{})
	if s.Error() != nil {
		t.Fatalf("sticky after setup: %v", s.Error())
	}

	call := func(caller TronAddr, input []byte) tvm.Result {
		s.BeginTx(testTxID, mockHeadTS())
		evm := tvm.New(s, s, tvm.DefaultConfig(), tvm.TxContext{TxID: testTxID})
		res := evm.Call(tvm.Message{Caller: caller, To: token, Input: input, EnergyLimit: 10_000_000})
		s.EndTx()
		return res
	}
	balanceOf := func(who TronAddr) Hash {
		t.Helper()
		res := call(owner, selectorOf("balanceOf(address)", addrWordHash(who)))
		if res.Err != nil {
			t.Fatalf("balanceOf(%x): %v (sticky=%v)", who[:4], res.Err, s.Error())
		}
		return Hash(res.ReturnData)
	}

	if got := balanceOf(owner); got != word64(1000) {
		t.Fatalf("remote balanceOf(owner) = %v want 1000", got)
	}
	if got := balanceOf(other); got != (Hash{}) {
		t.Fatalf("remote balanceOf(other) = %v want 0", got)
	}

	// Snapshot -> transfer -> verify -> revert to clean remote state.
	// The snapshot predates BeginTx (kept across EndTx by design), and the
	// checkpoint API covers the cross-transaction admin case explicitly.
	snap := s.Snapshot()
	s.BeginTx(testTxID, mockHeadTS())
	evm := tvm.New(s, s, tvm.DefaultConfig(), tvm.TxContext{TxID: testTxID})
	res := evm.Call(tvm.Message{Caller: owner, To: token, Input: selectorOf("transfer(address,uint256)", addrWordHash(other), word64(300)), EnergyLimit: 10_000_000})
	if res.Err != nil {
		t.Fatalf("transfer: %v", res.Err)
	}
	if got := Hash(res.ReturnData); got != word64(1) {
		t.Fatalf("transfer return %v want 1", got)
	}
	logs := s.Logs()
	if len(logs) != 1 {
		t.Fatalf("logs = %d want 1 (LOG3)", len(logs))
	}
	log := logs[0]
	if log.Address != token || len(log.Topics) != 3 {
		t.Fatalf("log addr=%x topics=%d", log.Address[:4], len(log.Topics))
	}
	if got := Hash(log.Data); got != word64(300) {
		t.Fatalf("log data %v want 300", got)
	}
	s.EndTx()
	if got := balanceOf(owner); got != word64(700) {
		t.Fatalf("balanceOf(owner) after transfer = %v want 700", got)
	}
	if got := balanceOf(other); got != word64(300) {
		t.Fatalf("balanceOf(other) after transfer = %v want 300", got)
	}
	// overlay storage reflects the transfer; upstream slot is unchanged
	if v, exists := s.GetState(token, balanceSlot(owner)); !exists || v != word64(700) {
		t.Fatalf("overlay owner slot %v exists=%v", v, exists)
	}
	storage.mu.Lock()
	up := storage.slots[slotKeyOf(token, balanceSlot(owner))]
	storage.mu.Unlock()
	if up != forkfetch.Hash(word64(1000)) {
		t.Fatalf("upstream slot mutated %v", up)
	}
	// revert the whole transfer
	s.RevertToSnapshot(snap)
	if got := balanceOf(owner); got != word64(1000) {
		t.Fatalf("balanceOf(owner) after revert = %v want 1000", got)
	}
	if got := balanceOf(other); got != (Hash{}) {
		t.Fatalf("balanceOf(other) after revert = %v want 0", got)
	}

	// Admin checkpoint across transactions (evm_snapshot/evm_revert shape).
	cp := s.AdminSnapshot()
	s.BeginTx(testTxID, mockHeadTS())
	evm2 := tvm.New(s, s, tvm.DefaultConfig(), tvm.TxContext{TxID: testTxID})
	if res := evm2.Call(tvm.Message{Caller: owner, To: token, Input: selectorOf("transfer(address,uint256)", addrWordHash(other), word64(100)), EnergyLimit: 10_000_000}); res.Err != nil {
		t.Fatalf("checkpoint transfer: %v", res.Err)
	}
	s.EndTx()
	if got := balanceOf(owner); got != word64(900) {
		t.Fatalf("balanceOf after checkpoint transfer = %v want 900", got)
	}
	s.AdminRevert(cp)
	if got := balanceOf(owner); got != word64(1000) {
		t.Fatalf("balanceOf after AdminRevert = %v want 1000", got)
	}

	// Sticky forkfetch failure aborts TVM execution (never a silent zero).
	storage.setErr(errors.New("mock storage down"))
	s2 := NewFork(newMockFetcher(t, native, storage), Options{})
	s2.BeginTx(testTxID, mockHeadTS())
	evm3 := tvm.New(s2, s2, tvm.DefaultConfig(), tvm.TxContext{TxID: testTxID})
	res3 := evm3.Call(tvm.Message{Caller: owner, To: token, Input: selectorOf("balanceOf(address)", addrWordHash(owner)), EnergyLimit: 10_000_000})
	if res3.Err == nil {
		t.Fatal("TVM must fail when fork storage fetch fails")
	}
	if s2.Error() == nil || !strings.Contains(s2.Error().Error(), "mock storage down") {
		t.Fatalf("sticky error = %v", s2.Error())
	}
	s2.EndTx()
}
