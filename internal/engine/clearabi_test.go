package engine

import (
	"testing"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// deployWithABI deploys a one-byte contract carrying a one-entry ABI.
func deployWithABI(t *testing.T, d *DevBackend) tron.Address {
	t.Helper()
	tx := sign(t, build(t, d, core.Transaction_Contract_CreateSmartContract, &core.CreateSmartContract{
		OwnerAddress: alice.Address().Bytes(),
		NewContract: &core.SmartContract{
			OriginAddress: alice.Address().Bytes(),
			// return one zero byte as the runtime code
			Bytecode:          []byte{0x60, 0x00, 0x60, 0x00, 0x53, 0x60, 0x01, 0x60, 0x00, 0xf3},
			Abi:               &core.SmartContract_ABI{Entrys: []*core.SmartContract_ABI_Entry{{Name: "f"}}},
			OriginEnergyLimit: 10_000_000,
		},
	}, backend.BuildTxOpts{FeeLimit: 1_000_000_000}), alice)
	mustAccept(t, d, tx)
	info, err := d.TransactionInfoByID(ctx, actuator.TxIDOf(tx), false)
	if err != nil {
		t.Fatal(err)
	}
	addr, err := tron.AddressFromBytes(info.ContractAddress)
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

func abiEntries(t *testing.T, d *DevBackend, addr tron.Address) int {
	t.Helper()
	sc, err := d.GetContract(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	info, err := d.GetContractInfo(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	n := len(sc.GetAbi().GetEntrys())
	if m := len(info.SmartContract.GetAbi().GetEntrys()); m != n {
		t.Fatalf("GetContractInfo ABI %d, GetContract %d", m, n)
	}
	return n
}

func clearABI(t *testing.T, d *DevBackend, addr tron.Address) {
	t.Helper()
	mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_ClearABIContract, &core.ClearABIContract{
		OwnerAddress: alice.Address().Bytes(), ContractAddress: addr.Bytes(),
	}, backend.BuildTxOpts{}), alice))
}

func TestClearABI(t *testing.T) {
	d := newDev(t, DevConfig{})
	c := deployWithABI(t, d)
	snap, err := d.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n := abiEntries(t, d, c); n != 1 {
		t.Fatalf("deployed ABI %d", n)
	}
	clearABI(t, d, c)
	if n := abiEntries(t, d, c); n != 0 {
		t.Fatalf("cleared ABI %d", n)
	}
	// Settings updates rewrite the contract record; the ABI stays cleared.
	mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_UpdateSettingContract, &core.UpdateSettingContract{
		OwnerAddress: alice.Address().Bytes(), ContractAddress: c.Bytes(), ConsumeUserResourcePercent: 30,
	}, backend.BuildTxOpts{}), alice))
	if n := abiEntries(t, d, c); n != 0 {
		t.Fatalf("ABI after update %d", n)
	}
	if err := d.Revert(ctx, snap); err != nil {
		t.Fatal(err)
	}
	if n := abiEntries(t, d, c); n != 1 {
		t.Fatalf("reverted ABI %d", n)
	}
}

func TestClearABIPebbleReopen(t *testing.T) {
	dir := t.TempDir()
	d := newDev(t, DevConfig{DataDir: dir})
	c := deployWithABI(t, d)
	clearABI(t, d, c)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	again := newDev(t, DevConfig{DataDir: dir})
	// The deployment transaction survives the restart, so only the persisted
	// mark makes the ABI read empty.
	if !again.db.ABICleared(stateAddr(c)) {
		t.Fatal("ABI mark not persisted")
	}
	if n := abiEntries(t, again, c); n != 0 {
		t.Fatalf("ABI after reopen %d", n)
	}
}
