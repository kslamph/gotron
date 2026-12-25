package tvm

import (
	"encoding/hex"
	"testing"
)

func hexAddr(a TronAddr) string { return hex.EncodeToString(a[:]) }

// Expected values were computed with js-sha3 from the rules in java-tron's
// WalletUtil and TransactionUtil, not with this package.
func TestAddressVectors(t *testing.T) {
	eq(t, "deploy", hexAddr(DeployAddress(txID, owner)), "41ccf74a038cff6e6c6bb741a1ddb556034352ca5c")
	for i, want := range []string{
		"41619eb63aabf593807d5ccdda04d6345b51cb92bb",
		"41591af7e274e40e63f6c7db67f443efa2f6765fc2",
		"41353ab59366de32237da8ccf0dd8a47d74790fdd9",
		"417add92c6fc9a0248a103bf3b40328c7e402d006d",
	} {
		eq(t, "create", hexAddr(CreateAddress(txID, uint64(i))), want)
	}
	eq(t, "create2", hexAddr(Create2Address(contract, num(100), []byte{0})),
		"41294956cc38ebdd2e64a71fb8f8645f7bea1481a4")
}

// create0 runs CREATE on empty init code and leaves the address word.
var create0 = asm(n(0), n(0), n(0), CREATE)

func TestCreateNonce(t *testing.T) {
	e := newEnv(t)
	// The pushed word keeps the 0x41 byte.
	eq(t, "first", e.word(create0), fullHashWord(CreateAddress(txID, 0)))
	e = newEnv(t)
	eq(t, "second in one tx", e.word(create0, POP, create0), fullHashWord(CreateAddress(txID, 1)))

	// The nonce survives a reverted child frame that created a contract.
	e = newEnv(t)
	e.state.deploy(callee, append(append([]byte{}, create0...), asm(POP, n(0), n(0), REVERT)...))
	got := e.word(
		create0, POP, // nonce 0
		n(0), n(0), n(0), n(0), n(0), callee, GAS, CALL, POP, // call 1, create 2, reverted
		create0,
	)
	eq(t, "after revert", got, fullHashWord(CreateAddress(txID, 3)))
	eq(t, "reverted contract", e.state.Exist(CreateAddress(txID, 2)), false)

	// Precompile calls consume no nonce.
	e = newEnv(t)
	eq(t, "after precompile", e.word(n(0), n(0), n(0), n(0), n(0), n(4), GAS, CALL, POP, create0),
		fullHashWord(CreateAddress(txID, 0)))
}

func TestCreate2AndRuntimeCode(t *testing.T) {
	e := newEnv(t)
	// Init code returning the one-byte runtime STOP.
	init := asm(n(1), n(0), RETURN) // returns memory[0:1] == 0x00
	store := asm(Hash(padRight(init)), n(0), MSTORE)
	got := e.word(store, n(100), n(len(init)), n(0), n(0), CREATE2)
	want := Create2Address(contract, num(100), init)
	eq(t, "address", got, fullHashWord(want))
	eq(t, "code", string(e.state.GetCode(want)), "\x00")
	eq(t, "trx hash", *e.state.accounts[want].meta.TrxHash, txID)
	eq(t, "origin", e.state.accounts[want].meta.Origin, contract)

	// A second CREATE2 to the same address fails and burns the forwarded
	// energy, which is all of it: there is no 63/64 rule.
	res := e.run(asm(store, n(100), n(len(init)), n(0), n(0), CREATE2, returnTop))
	wantErr(t, res.Err, ErrOutOfEnergy)
	eq(t, "collision energy", res.EnergyUsed, testEnergy)
}

func padRight(b []byte) (h Hash) {
	copy(h[:], b)
	return h
}

func TestCreateEnergy(t *testing.T) {
	e := newEnv(t)
	res := e.run(asm(create0, STOP))
	// 2 + 2 + 2 pushes, 32000 CREATE; empty init code costs nothing more.
	eq(t, "energy", res.EnergyUsed, 32006)

	// Child revert refunds; child exception does not.
	for _, tc := range []struct {
		init    []byte
		refunds bool
	}{{asm(n(0), n(0), REVERT), true}, {asm(0xfe), false}} {
		store := asm(Hash(padRight(tc.init)), n(0), MSTORE)
		res = newEnv(t).run(asm(store, n(len(tc.init)), n(0), n(0), CREATE, STOP))
		eq(t, "outer error", res.Err, nil)
		if refunded := res.EnergyUsed < 40_000; refunded != tc.refunds {
			t.Errorf("init %x used %d", tc.init, res.EnergyUsed)
		}
	}
}
