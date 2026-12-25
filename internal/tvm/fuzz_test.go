package tvm

import (
	"encoding/binary"
	"testing"

	"github.com/holiman/uint256"
)

// FuzzExecute runs arbitrary bytecode: it must never panic or report more
// energy than it was given.
func FuzzExecute(f *testing.F) {
	f.Add(asm(create0, POP, callOp(0)), []byte{1})
	f.Add(asm(n(32), n(0), n(32), n(0), n(0), contract, GAS, CALL), []byte{})
	f.Add(asm(n(1), n(memoryLimit-1), MSTORE8, n(0), n(1<<40), MCOPY), []byte{})
	for op := range 256 {
		// Every opcode over small and huge operands.
		f.Add(asm(n(1), n(0), n(32), n(2), n(0), n(1), n(9), n(5000), op, STOP), []byte{2})
		f.Add(asm(n(1<<63), n(0), n(1<<22), n(1<<63), n(0), n(1<<40), n(1<<20), n(3), op), []byte{})
	}
	f.Fuzz(func(t *testing.T, code, input []byte) {
		e := newEnv(t)
		e.state.deploy(contract, code)
		e.state.edit(contract, func(a *mockAccount) { a.balance = 100 })
		const limit = 200_000
		res := e.call(Message{Input: input, EnergyLimit: limit})
		if res.EnergyUsed > limit {
			t.Fatalf("energy used %d > %d", res.EnergyUsed, limit)
		}
	})
}

// FuzzPrecompile feeds arbitrary calldata to every precompile that would be
// affordable, under both rule sets.
func FuzzPrecompile(f *testing.F) {
	for addr := range precompiles {
		f.Add(addr, []byte{}, true)
		f.Add(addr, make([]byte, 213), false)
		huge := make([]byte, 320)
		for i := 0; i < len(huge); i += 32 {
			binary.BigEndian.PutUint64(huge[i+24:], 1<<31)
		}
		f.Add(addr, huge, false)
		f.Add(addr, cat(word32(1), word32(64), word32(64), word32(1<<20), word32(0)), false)
	}
	f.Fuzz(func(t *testing.T, addr uint64, input []byte, osaka bool) {
		e := newEnv(t)
		e.cfg.Osaka, e.cfg.SelfDestructRestriction = osaka, osaka
		evm := e.evm()
		p := evm.precompile(uint256.NewInt(addr))
		if p == nil || p.energy(evm, input) > 1_000_000 {
			return
		}
		p.run(evm, contract, input)
	})
}
